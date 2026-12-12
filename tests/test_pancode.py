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
from pipecat.processors.frame_processor import FrameDirection
from pipecat.tests.utils import SleepFrame, run_test
from pipecat.utils.asyncio.task_manager import TaskManager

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
    Phase,
    Question,
    QuestionClosed,
    QuestionOpened,
    RunEvent,
    Said,
    Talk,
    TalkDone,
    Target,
    voice_approvable,
)
from panvoice.pancode import AttachLine
from panvoice.voice.bridge import LineBridge, match_option, spoken_gist, yes_or_no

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
        down, _ = await run_test(bridge, frames_to_send=frames)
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
        "Stop.", "Yes.", "Let's go with dev.", "how is it going", "card", "yes go ahead", "hold", InterruptionFrame(), "never mind",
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
        "Approval needed for bash, execute. Run the tests. Say yes to approve or no to deny.",
        "All quiet.", "Tests pass.",
        "Approved.",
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
        "Approval needed for bash, execute. Run the tests. Say yes to approve or no to deny.",
        # Without talk, words that are not a verdict meet the open voice-approvable card, not a say.
        "Say yes or no to the open approval, or tap it on your screen.",
        "Approved.",
        # A tap on the call screen decides the card that needs one.
        "Denied.",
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
async def test_router_talk_immediate_slow_ack_dedup_barge_in_and_errors():
    class _StubLine:
        def __init__(self) -> None:
            self.target = Target("s1")
            self._events: asyncio.Queue = asyncio.Queue()
            self.cancelled: list[str] = []
            self.handler = None

        async def talk(self, text: str, channel: str) -> Talk:
            talk = Talk(f"t-{text}", lambda: self._on_cancel(talk))
            self.handler(text, talk)
            return talk

        async def _on_cancel(self, talk: Talk) -> None:
            self.cancelled.append(talk.id)

        async def events(self):
            while True:
                ev = await self._events.get()
                yield ev
                if isinstance(ev, Closed):
                    return

    async def _run_bridge(line: _StubLine):
        bridge = LineBridge(line, Manifest(frozenset({"talk", "say"})))
        bridge._task_manager = TaskManager(loop=asyncio.get_running_loop())
        spoken: list[str] = []
        spoke_event = asyncio.Event()

        async def _capture(frame, direction=FrameDirection.DOWNSTREAM):
            if isinstance(frame, TTSSpeakFrame):
                spoken.append(frame.text)
                spoke_event.set()

        bridge.push_frame = _capture  # type: ignore[method-assign]
        return bridge, spoken, spoke_event

    async def _wait_count(spoken: list[str], spoke_event: asyncio.Event, count: int) -> None:
        while len(spoken) < count:
            spoke_event.clear()
            await asyncio.wait_for(spoke_event.wait(), timeout=2.0)

    # 1. Immediate reply speaks directly with no ack.
    line = _StubLine()

    def _immediate(text: str, talk: Talk) -> None:
        talk.feed("Direct reply.")
        talk.finish(TalkDone("Direct reply.", "answered"))

    line.handler = _immediate
    bridge, spoken, spoke_event = await _run_bridge(line)
    try:
        await bridge.process_frame(LLMContextUserTurnFrame(text="status?", timestamp=""), FrameDirection.DOWNSTREAM)
        await _wait_count(spoken, spoke_event, 1)
        await asyncio.gather(*list(bridge._tasks))
        assert spoken == ["Direct reply."]
    finally:
        await bridge.cleanup()

    # 2. Slow stream speaks cached ack before first clause, drops a leading bare ack, and preserves all real clauses.
    line = _StubLine()
    held_talk: list[Talk] = []
    line.handler = lambda _text, talk: held_talk.append(talk)
    bridge, spoken, spoke_event = await _run_bridge(line)
    try:
        await bridge.process_frame(LLMContextUserTurnFrame(text="what failed?", timestamp=""), FrameDirection.DOWNSTREAM)
        await _wait_count(spoken, spoke_event, 1)
        assert spoken == ["Let me check."]
        held_talk[0].feed("On it.")
        held_talk[0].feed("First clause.")
        held_talk[0].feed("Second clause.")
        held_talk[0].finish(TalkDone("On it. First clause. Second clause.", "answered"))
        await _wait_count(spoken, spoke_event, 3)
        await asyncio.gather(*list(bridge._tasks))
        assert spoken == ["Let me check.", "First clause.", "Second clause."]
    finally:
        await bridge.cleanup()

    # 3. Slow stream whose first clause is real content preserves it after the ack.
    line = _StubLine()
    held_talk = []
    line.handler = lambda _text, talk: held_talk.append(talk)
    bridge, spoken, spoke_event = await _run_bridge(line)
    try:
        await bridge.process_frame(LLMContextUserTurnFrame(text="run build", timestamp=""), FrameDirection.DOWNSTREAM)
        await _wait_count(spoken, spoke_event, 1)
        assert spoken == ["On it."]
        held_talk[0].feed("The build is green.")
        held_talk[0].finish(TalkDone("The build is green.", "answered"))
        await _wait_count(spoken, spoke_event, 2)
        await asyncio.gather(*list(bridge._tasks))
        assert spoken == ["On it.", "The build is green."]
    finally:
        await bridge.cleanup()

    # 4. Barge-in during slow stream cancels talk while preserving the steered turn's answer.
    line = _StubLine()
    held_talk = []
    line.handler = lambda _text, talk: held_talk.append(talk)
    bridge, spoken, spoke_event = await _run_bridge(line)
    consumer = asyncio.create_task(bridge._consume_events())
    try:
        await bridge.process_frame(LLMContextUserTurnFrame(text="deploy it", timestamp=""), FrameDirection.DOWNSTREAM)
        await _wait_count(spoken, spoke_event, 1)
        assert spoken == ["On it."]
        await bridge.process_frame(InterruptionFrame(), FrameDirection.DOWNSTREAM)
        assert line.cancelled == [held_talk[0].id]
        held_talk[0].finish(TalkDone("", "steered", "turn-1"))
        await asyncio.gather(*list(bridge._tasks))
        line._events.put_nowait(Phase("streaming"))
        line._events.put_nowait(Said("Steered result ready.", "response"))
        line._events.put_nowait(Phase("idle"))
        await _wait_count(spoken, spoke_event, 2)
        assert spoken == ["On it.", "Steered result ready."]
    finally:
        consumer.cancel()
        await asyncio.gather(consumer, return_exceptions=True)
        await bridge.cleanup()

    # 5. Immediate and delayed talk errors both surface cleanly.
    line = _StubLine()
    line.handler = lambda _text, talk: talk.finish(LineError("immediate fail"))
    bridge, spoken, spoke_event = await _run_bridge(line)
    try:
        await bridge.process_frame(LLMContextUserTurnFrame(text="bad", timestamp=""), FrameDirection.DOWNSTREAM)
        await _wait_count(spoken, spoke_event, 1)
        await asyncio.gather(*list(bridge._tasks))
        assert spoken == ["immediate fail"]
    finally:
        await bridge.cleanup()

    line = _StubLine()
    held_talk = []
    line.handler = lambda _text, talk: held_talk.append(talk)
    bridge, spoken, spoke_event = await _run_bridge(line)
    try:
        await bridge.process_frame(LLMContextUserTurnFrame(text="slow bad", timestamp=""), FrameDirection.DOWNSTREAM)
        await _wait_count(spoken, spoke_event, 1)
        assert spoken == ["On it."]
        held_talk[0].finish(LineError("slow fail"))
        await _wait_count(spoken, spoke_event, 2)
        await asyncio.gather(*list(bridge._tasks))
        assert spoken == ["On it.", "slow fail"]
    finally:
        await bridge.cleanup()
