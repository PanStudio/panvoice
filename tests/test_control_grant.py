"""PanCode admits one input holder at a time. The phone says so when it is not the holder, and acts with the grant when it is."""

import asyncio
import json
from pathlib import Path

import pytest
from pipecat.frames.frames import LLMContextUserTurnFrame, OutputTransportMessageUrgentFrame, TTSSpeakFrame
from pipecat.processors.frame_processor import FrameDirection

from panvoice.line import Approval, LineError, ManifestChanged, Target
from panvoice.pancode import AttachLine
from panvoice.push import PushService
from panvoice.server import WatchHub
from panvoice.voice.bridge import LineBridge, format_approval_speech

FAKE_PANCODE = str(Path(__file__).parent / "fake_pancode.py")


class _Terminal:
    """The session's own terminal: the owner link, which holds control until it hands it over."""

    def __init__(self, path: Path) -> None:
        self.path = path
        path.write_text(json.dumps({"holder": "lnk-owner", "grant": "g-0", "links": ["lnk-owner"]}))

    @property
    def state(self) -> dict:
        return json.loads(self.path.read_text())

    def hand_over(self, link: str | None) -> None:
        tmp = self.path.with_suffix(".owner")
        tmp.write_text(json.dumps({**self.state, "holder": link, "grant": "g-1"}))
        tmp.replace(self.path)

    async def sees_holder(self, link: str | None) -> None:
        await _until(lambda: self.state["holder"] == link)


@pytest.fixture
def terminal(monkeypatch, tmp_path):
    for k, v in (
        ("FAKE_PANCODE_CEILING", "pair"), ("FAKE_PANCODE_REPLY", "1"), ("FAKE_PANCODE_TALK", "1"),
        ("FAKE_PANCODE_CONTROL_FILE", str(tmp_path / "control.json")),
        ("PANVOICE_PANCODE", FAKE_PANCODE), ("PANVOICE_STATE_DIR", str(tmp_path / "state")),
    ):
        monkeypatch.setenv(k, v)
    return _Terminal(tmp_path / "control.json")


def _line() -> AttachLine:
    return AttachLine(Target("s1"), pancode=FAKE_PANCODE)


async def _until(condition) -> None:
    async with asyncio.timeout(3):
        while not condition():
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_without_the_grant_the_line_offers_only_what_pancode_will_take(terminal):
    line = _line()
    try:
        manifest = await line.open()
        assert manifest.commands == {"ask", "brief", "talk"}
        assert manifest.notice == (
            "The terminal has control of this session, so from here you can only ask. "
            f"To give it work or answer it from your phone, type /attach handover {line.link_id} in that terminal."
        )
        for refused in (line.say("run tests"), line.interrupt(), line.decide("r1", True), line.reply("q1", ())):
            with pytest.raises(LineError, match="The terminal has control of this session"):
                await refused
        assert (await (await line.talk("hi", "voice")).done).text == "All quiet. Tests pass."
    finally:
        await line.close()


@pytest.mark.asyncio
async def test_the_grant_goes_with_every_command_and_back_to_the_terminal(terminal):
    line = _line()
    try:
        await line.open()
        terminal.hand_over(line.link_id)
        async with asyncio.timeout(3):
            async for event in line.events():
                if isinstance(event, ManifestChanged):
                    break
        assert {"say", "interrupt", "decide", "reply"} <= event.manifest.commands and event.manifest.notice == ""
        assert await line.say("hello") == "turn"
        assert await line.interrupt() == "cancelled"
        assert await line.decide("r1", True) == "answered"
        assert await line.reply("q1", ()) == "answered"
    finally:
        await line.close()
    # The terminal cannot take control back while the phone holds it, so leaving hands it back.
    await terminal.sees_holder("lnk-owner")


@pytest.mark.asyncio
async def test_a_call_borrows_the_watched_lines_control_and_returns_it(terminal, tmp_path):
    hub = WatchHub(PushService(tmp_path / "state"))
    call = _line()
    try:
        watch = (await hub.watch("s1")).line
        await call.open()
        terminal.hand_over(watch.link_id)
        await _until(lambda: "decide" in watch.manifest.commands)
        async with hub.calling((None, "s1"), call):
            await _until(lambda: "decide" in call.manifest.commands)
            assert terminal.state["holder"] == call.link_id
            # A tap in the inbox still works: it goes out on the line that holds control.
            await _until(lambda: "r1" in hub._approvals)
            assert await hub.decide("r1", True) == "answered"
        await terminal.sees_holder(watch.link_id)
        await call.close()
        await _until(lambda: "decide" in watch.manifest.commands)
        await hub.unwatch("s1")
        await terminal.sees_holder("lnk-owner")
    finally:
        await call.close()
        await hub.close()


@pytest.mark.asyncio
async def test_a_call_says_who_has_control_and_never_asks_for_a_yes_it_cannot_give(terminal):
    line = _line()
    bridge = LineBridge(line, await line.open())
    said: list[str] = []
    screens: list[dict] = []

    async def push(frame, direction=FrameDirection.DOWNSTREAM):
        if isinstance(frame, TTSSpeakFrame):
            said.append(frame.text)
        elif isinstance(frame, OutputTransportMessageUrgentFrame):
            screens.append(frame.message)

    bridge.push_frame = push  # type: ignore[method-assign]
    try:
        bridge.start()
        await _until(lambda: said)
        await asyncio.sleep(0.2)
        assert "yes" not in said[0].lower() and "tap" not in said[0].lower() and "terminal" in said[0]
        for words in ("yes", "stop"):
            said.clear()
            await bridge.process_frame(LLMContextUserTurnFrame(text=words, timestamp=""), FrameDirection.DOWNSTREAM)
            await _until(lambda: said)
            assert said == ["The terminal has control of this session, so I can't do that from here. How to hand it over is on your screen."]
        assert f"/attach handover {line.link_id}" in screens[-1]["notice"] and "/attach" not in " ".join(said)
    finally:
        await bridge.cleanup()
        await line.close()


def test_what_a_pancode_card_would_do_is_its_own_sentence():
    card = Approval("r", "bash", "execute", "bash", ("Publishes to origin",), True)
    assert format_approval_speech(card).endswith("Publishes to origin. Please tap Approve or Deny on your screen.")


@pytest.mark.asyncio
async def test_unclaimed_control_names_the_way_back(terminal):
    terminal.hand_over(None)
    line = _line()
    try:
        notice = (await line.open()).notice
        assert "/attach reclaim" in notice and f"/attach handover {line.link_id}" in notice
    finally:
        await line.close()
