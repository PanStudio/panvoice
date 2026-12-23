import asyncio
from pathlib import Path

import pytest
from pipecat.frames.frames import (
    BotStoppedSpeakingFrame,
    Frame,
    InterruptionFrame,
    LLMContextUserTurnFrame,
    OutputTransportMessageUrgentFrame,
    TTSSpeakFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.processors.frame_processor import FrameDirection
from pipecat.tests.utils import SleepFrame, run_test

from panvoice.line import (
    Answer,
    Approval,
    ApprovalClosed,
    ApprovalOpened,
    Closed,
    LineError,
    Manifest,
    ManifestChanged,
    Option,
    Question,
    QuestionClosed,
    QuestionOpened,
    RunEvent,
    Talk,
    TalkDone,
    Target,
    voice_approvable,
)
from panvoice.pancode import AttachLine
from panvoice.voice.bridge import CardPlayed, LineBridge, match_option, spoken_gist, yes_or_no

FAKE_PANCODE = str(Path(__file__).parent / "fake_pancode.py")


async def _take(aiter, count: int) -> list:
    items = []
    async for item in aiter:
        items.append(item)
        if len(items) == count:
            break
    return items


@pytest.mark.asyncio
async def test_role_downgrade_capabilities_and_v1_fallback(monkeypatch):
    pair_line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    try:
        manifest = await pair_line.open()
        assert pair_line.role == "approver"
        assert manifest == Manifest(commands=frozenset({"brief", "ask", "decide"}))
        with pytest.raises(LineError, match="cannot say"):
            await pair_line.say("status update")
        with pytest.raises(LineError, match="cannot interrupt"):
            await pair_line.interrupt()
        with pytest.raises(LineError, match="cannot reply"):
            await pair_line.reply("q1", (Answer(text="main"),))
    finally:
        await pair_line.close()

    # Older remote install rejects --protocol and falls back once to v1.
    monkeypatch.setenv("FAKE_PANCODE_V1_ONLY", "1")
    v1_line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    try:
        manifest = await v1_line.open()
        assert v1_line.role == "approver" and manifest == Manifest(commands=frozenset({"decide"}))
        with pytest.raises(LineError, match="cannot brief"):
            await v1_line.brief()
    finally:
        await v1_line.close()


@pytest.mark.asyncio
async def test_v2_commands_tiering_manifest_changed_and_reply_gate(monkeypatch):
    for action_class in ("read", "write", "execute", "dispatch"):
        assert voice_approvable(Approval("id", "tool", action_class, "reason"))
    for action_class in ("git_destructive", "system_modify", "destructive", "unknown"):
        assert not voice_approvable(Approval("id", "tool", action_class, "reason"))

    monkeypatch.setenv("FAKE_PANCODE_CEILING", "pair")
    monkeypatch.setenv("FAKE_PANCODE_REPLY", "1")
    line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    try:
        manifest = await line.open()
        assert manifest.commands == frozenset({"brief", "ask", "say", "interrupt", "decide", "reply"})
        events = line.events()
        startup = await _take(events, 4)
        assert isinstance(startup[2], ApprovalOpened) and not voice_approvable(startup[2].approval)
        assert isinstance(startup[3], QuestionOpened) and startup[3].request_id == "q1"
        assert startup[3].questions[0].options == (Option("main", "Default branch"), Option("dev", "Integration branch"))

        assert await line.brief() == "I'm running tests."
        assert await line.ask("what failed?") == "Answer: what failed?"
        with pytest.raises(LineError, match="side question failed"):
            await line.ask("fail")
        assert await line.interrupt() == "cancelled"
        assert await line.decide("r1", False) == "answered"
        assert await anext(events) == ApprovalClosed(request_id="r1", status="denied")
        assert await line.reply("q1", (Answer(options=("main",)),)) == "answered"
        assert await anext(events) == QuestionClosed("q1", "answered")

        assert await line.say("downgrade") == "turn"
        assert await anext(events) == ManifestChanged(Manifest(commands=frozenset({"brief"})))
        with pytest.raises(LineError, match="cannot say"):
            await line.say("too late")
    finally:
        await line.close()
    assert [ev async for ev in events] == [Closed("client left")] and line._proc.returncode == 0


async def _call(line: AttachLine, *turns: str | Frame | dict, pages: tuple[tuple[str, str], ...] = (), heard: list | None = None, screens: list | None = None) -> list[str]:
    """Speak turns (a dict is a call-screen tap) into a running bridge after the call's opening; returns everything it spoke."""
    manifest = await line.open()
    bridge = LineBridge(line, manifest, pages, (heard if heard is not None else []).append)
    loop = asyncio.get_running_loop()
    loop.call_later(0.2, bridge.start)
    frames: list[Frame] = [SleepFrame(0.6)]
    for i, turn in enumerate(turns):
        if isinstance(turn, dict):
            loop.call_later(0.7 + 0.4 * i, lambda tap=turn: asyncio.ensure_future(bridge.tap(tap)))
        elif not isinstance(turn, Frame):
            turn = LLMContextUserTurnFrame(text=turn, timestamp="")
        frames += [turn, SleepFrame(0.4)] if isinstance(turn, Frame) else [SleepFrame(0.4)]
    try:
        down, _ = await run_test(Pipeline([bridge, CardPlayed()]), frames_to_send=frames)
    finally:
        await line.close()
    if screens is not None:
        screens.extend(f.message for f in down if isinstance(f, OutputTransportMessageUrgentFrame))
    return [f.text for f in down if isinstance(f, TTSSpeakFrame)]


@pytest.mark.asyncio
async def test_router_talk_cards_options_and_barge_in(monkeypatch):
    for key, value in (("FAKE_PANCODE_CEILING", "pair"), ("FAKE_PANCODE_REPLY", "1"), ("FAKE_PANCODE_TALK", "1")):
        monkeypatch.setenv(key, value)
    spoken = await _call(
        AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE),
        "Stop.", "Yes.", "Let's go with dev.", "how is it going", "card", "yes go ahead", "yes go ahead", "hold", InterruptionFrame(), "never mind",
    )
    assert spoken == [
        # The open cards, once each; the replayed response and a delta for an unknown talk stay silent.
        "Approval needed for bash, git destructive. Discards local changes. Please tap Approve or Deny on your screen.",
        "Which branch should I target? Options: main, dev.",
        # A stop word interrupts the running turn.
        "Stopped.",
        # A yes never decides a card that needs a tap.
        "That one needs a tap on your screen. Please tap Approve or Deny.",
        "Sent.",
        "All quiet.", "Tests pass.",
        "Approval needed for dispatch, dispatch. Run the tests. Say yes to approve or no to deny.",
        "All quiet.", "Tests pass.",
        # The agent spoke after the card, so the first yes may be an answer to that; the card is read again.
        "Let me read that one out first. Approval needed for dispatch, dispatch. Run the tests. Say yes to approve or no to deny.",
        "Approved: the dispatch request.",
        # Barge-in cancels the talk; its steer stands, so the steered turn's answer is still spoken.
        "Let me check.",
        "The steered turn is done.",
        # Idle, a stop word is only words for the agent.
        "All quiet.", "Tests pass.",
    ]


@pytest.mark.parametrize(
    ("utterance", "verdict"),
    [
        ("Yes.", True), ("yeah do it please", True), ("Yes, go ahead and do it.", True), ("okay sounds good", True), ("Yes, sir.", True), ("Yes, correct.", True),
        ("No.", False), ("no leave it", False), ("Do not do it.", False), ("nope, not now", False),
        ("yes but run the linter first", None), ("yes what does it change?", None), ("ok?", None),
        ("no wait I want to change the test", None), ("tell me more", None), ("", None),
    ],
)
def test_yes_or_no(utterance, verdict):
    assert yes_or_no(utterance) is verdict


@pytest.mark.asyncio
async def test_router_say_fallback_pages_and_talk_errors(monkeypatch, tmp_path):
    monkeypatch.setenv("FAKE_PANCODE_CEILING", "pair")
    screens: list[dict] = []
    tap_r1 = {"type": "tap", "id": "r1", "allow": False}
    spoken = await _call(AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE), "run tests", "card", "what does it run", "yes", tap_r1, screens=screens)
    assert spoken[1:] == [
        # Acks rotate, so two requests in a row do not sound the same.
        "On it.", "All 8 tests passed.", "Sure thing.",
        "Approval needed for dispatch, dispatch. Run the tests. Say yes to approve or no to deny.",
        # Without talk, words that are not a verdict meet the open voice-approvable card, not a say.
        "Let me read that one out first. Approval needed for dispatch, dispatch. Run the tests. Say yes to approve or no to deny.",
        "Approved: the dispatch request.",
        # A tap on the call screen decides the card that needs one.
        "Denied: discards local changes.",
    ]
    r1 = {"id": "r1", "kind": "approval", "title": "bash · git destructive", "text": "git reset --hard", "voice": False, "tap": True}
    assert r1 in [sc["card"] for sc in screens] and screens[0]["hints"] == "Ask or tell me anything · Yes or no to approve · Stop · Help"
    assert {sc["state"] for sc in screens} == {"listening", "thinking"} and screens[-1]["card"] is None

    # With no page and no card waiting, a call opens with the greeting; help lists only what this line allows.
    monkeypatch.setenv("FAKE_PANCODE_QUIET", "1")
    spoken = await _call(AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE), "Um, what can I say?")
    assert spoken == ["Panos here. What do you need?", "Ask me anything or tell me what to do. Say yes or no to an approval. Say stop to stop a run."]

    # A call opens with the page the hub delivered, then speaks pages replayed to it, each once and never an expired one.
    monkeypatch.setenv("FAKE_PANCODE_ACK_FILE", str(tmp_path / "acks"))
    heard: list[str] = []
    spoken = await _call(AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE), BotStoppedSpeakingFrame(), pages=(("pg-normal", "Tests broke."),), heard=heard)
    assert spoken[:3] == ["Tests broke.", "I need you on pg-low.", "I need you on pg-high."] and "pg-old" not in " ".join(spoken)
    # A page is heard once its speech played out.
    assert heard == ["pg-normal", "pg-low", "pg-high"]
    assert [RunEvent("run.completed", {"agentId": a}).summary() for a in ("verifier", "worker-1", "Claude Code", "")] == [
        "The verifier finished.", "Worker 1 finished.", "Claude Code finished.", "A worker finished."
    ]
    assert spoken_gist("Fixed it in `calc.py`:\n```diff\n-a\n+b\n```") == "Fixed it in."
    assert match_option("the second one", Question("Pick?", options=(Option("Add"), Option("Subtract")))) == "Subtract"
    assert match_option("subtrack", Question("Pick?", options=(Option("Add"), Option("Subtract")))) == "Subtract"

    monkeypatch.setenv("FAKE_PANCODE_TALK", "1")
    line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    try:
        await line.open()
        with pytest.raises(LineError, match="talk failed"):
            [clause async for clause in await line.talk("fail", "text")]
        talk = await line.talk("hi", "text")
        assert [clause async for clause in talk] == ["All quiet.", "Tests pass."]
        assert await talk.done == TalkDone("All quiet. Tests pass.", "answered")
        assert not line._talks
    finally:
        await line.close()


@pytest.mark.asyncio
async def test_router_talk_slow_ack_and_dedup():
    held: list[Talk] = []

    class _SlowLine:
        target = Target("s1")
        async def talk(self, text: str, channel: str) -> Talk:
            held.append(Talk("t1", lambda: asyncio.sleep(0)))
            return held[-1]

    bridge, spoken, acked = LineBridge(_SlowLine(), Manifest(frozenset({"talk", "say"}))), [], asyncio.Event()
    async def _capture(frame, direction=FrameDirection.DOWNSTREAM):
        if isinstance(frame, TTSSpeakFrame):
            spoken.append(frame.text)
            acked.set()

    bridge.push_frame = _capture  # type: ignore[method-assign]
    try:
        await bridge.process_frame(LLMContextUserTurnFrame(text="what failed?", timestamp=""), FrameDirection.DOWNSTREAM)
        await asyncio.wait_for(acked.wait(), timeout=0.2)
        assert spoken == ["Let me check."]
        for clause in ("On it.", "All clear."):
            held[0].feed(clause)
        held[0].finish(TalkDone("On it. All clear.", "answered"))
        await asyncio.gather(*list(bridge._tasks))
        assert spoken == ["Let me check.", "All clear."]
    finally:
        await bridge.cleanup()
