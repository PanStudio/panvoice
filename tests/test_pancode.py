import asyncio
from pathlib import Path

import pytest
from pipecat.frames.frames import LLMSetToolsFrame, TTSSpeakFrame
from pipecat.services.llm_service import FunctionCallParams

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
    Target,
    voice_approvable,
)
from panvoice.pancode import AttachLine
from panvoice.voice.bridge import LineBridge, build_system_prompt, format_approval_speech

FAKE_PANCODE = str(Path(__file__).parent / "fake_pancode.py")
EXPECTED_INSTRUCTION = "You are the voice of Panos. Relay, do not answer for it."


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
        assert manifest == Manifest(
            commands=frozenset({"brief", "ask", "decide"}),
            instruction=EXPECTED_INSTRUCTION,
        )
        # Missing commands fail locally without touching the wire.
        with pytest.raises(LineError, match="cannot say"):
            await pair_line.say("status update")
        with pytest.raises(LineError, match="cannot interrupt"):
            await pair_line.interrupt()
        with pytest.raises(LineError, match="cannot reply"):
            await pair_line.reply("q1", (Answer(text="main"),))
    finally:
        await pair_line.close()

    observer_line = AttachLine(Target("s1"), role="observer", pancode=FAKE_PANCODE)
    try:
        manifest = await observer_line.open()
        assert observer_line.role == "observer"
        assert manifest == Manifest(commands=frozenset({"brief"}), instruction=EXPECTED_INSTRUCTION)
    finally:
        await observer_line.close()

    # Older remote install rejects --protocol and falls back once to v1.
    monkeypatch.setenv("FAKE_PANCODE_V1_ONLY", "1")
    v1_line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    try:
        manifest = await v1_line.open()
        assert v1_line.role == "approver"
        assert manifest == Manifest(commands=frozenset({"decide"}))
        with pytest.raises(LineError, match="cannot brief"):
            await v1_line.brief()
    finally:
        await v1_line.close()


@pytest.mark.asyncio
async def test_events_and_voice_tiering(monkeypatch):
    monkeypatch.setenv("FAKE_PANCODE_EMIT_EVENTS", "1")
    line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    try:
        await line.open()
        events = await _take(line.events(), 6)
        assert events[:3] == [
            Phase("streaming"),
            Said(text="Tests are running.", kind="response"),
            ApprovalOpened(
                Approval(
                    request_id="r1",
                    tool="bash",
                    action_class="git_destructive",
                    reason="git reset --hard",
                    consequence=("Discards local changes.",),
                )
            ),
        ]
        assert events[3] == RunEvent("run.completed", {"runId": "run-1", "agentId": "worker-1", "outcome": "succeeded"})
        assert events[4] == RunEvent("run.failed", {"runId": "run-2", "agentId": "worker-2", "reason": "timeout"})
        assert events[5] == RunEvent("job.changed", {"jobId": "job-1", "state": "running"})
        assert not voice_approvable(events[2].approval)
    finally:
        await line.close()

    for action_class in ("read", "write", "execute", "dispatch"):
        assert voice_approvable(Approval("id", "tool", action_class, "reason"))
    for action_class in ("git_destructive", "system_modify", "destructive", "unknown"):
        assert not voice_approvable(Approval("id", "tool", action_class, "reason"))


@pytest.mark.asyncio
@pytest.mark.parametrize(("allow", "expected_status"), [(True, "granted"), (False, "denied")])
async def test_decide_round_trip(allow: bool, expected_status: str):
    line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    try:
        await line.open()
        events = line.events()
        await _take(events, 3)

        detail = await line.decide("r1", allow)
        assert detail == "answered"

        closed = await anext(events)
        assert closed == ApprovalClosed(request_id="r1", status=expected_status)
    finally:
        await line.close()


@pytest.mark.asyncio
async def test_v2_commands_manifest_changed_and_reply_gate(monkeypatch):
    monkeypatch.setenv("FAKE_PANCODE_CEILING", "pair")
    monkeypatch.setenv("FAKE_PANCODE_REPLY", "1")
    line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    try:
        manifest = await line.open()
        assert manifest.commands == frozenset({"brief", "ask", "say", "interrupt", "decide", "reply"})
        events = line.events()
        startup = await _take(events, 4)
        assert isinstance(startup[3], QuestionOpened)
        assert startup[3].request_id == "q1"
        assert startup[3].questions[0].options == (
            Option("main", "Default branch"),
            Option("dev", "Integration branch"),
        )

        assert await line.brief() == "I'm running tests."
        assert await line.ask("what failed?") == "Answer: what failed?"
        with pytest.raises(LineError, match="side question failed"):
            await line.ask("fail")
        assert await line.interrupt() == "cancelled"

        assert await line.reply("q1", (Answer(options=("main",)),)) == "answered"
        assert await anext(events) == QuestionClosed("q1", "answered")

        # Role downgrade yields ManifestChanged and immediately restricts subsequent commands.
        assert await line.say("downgrade") == "turn"
        changed = await anext(events)
        assert changed == ManifestChanged(Manifest(commands=frozenset({"brief"}), instruction=EXPECTED_INSTRUCTION))
        with pytest.raises(LineError, match="cannot say"):
            await line.say("too late")
    finally:
        await line.close()


@pytest.mark.asyncio
async def test_close_ends_event_stream():
    line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    await line.open()
    events = line.events()
    await _take(events, 3)

    await line.close()
    remaining = [event async for event in events]
    assert remaining == [Closed("client left")]
    assert line._proc.returncode == 0


@pytest.mark.asyncio
async def test_bridge_router_behavior():
    class FakeWorker:
        def __init__(self) -> None:
            self.frames: list = []

        async def queue_frame(self, frame) -> None:
            self.frames.append(frame)

    class FakeLine:
        target = Target("s1")

        def __init__(self) -> None:
            self.queue: asyncio.Queue = asyncio.Queue()
            self.asked: list[str] = []
            self.said: list[str] = []
            self.interrupted = 0
            self.replied: list[tuple[str, tuple[Answer, ...]]] = []

        async def open(self) -> Manifest:
            return Manifest(commands=frozenset({"brief", "ask", "say", "interrupt", "decide", "reply"}))

        async def brief(self) -> str:
            return "I'm idle."

        async def ask(self, question: str) -> str:
            self.asked.append(question)
            return "Calc has add and subtract."

        async def say(self, text: str) -> str:
            self.said.append(text)
            return "turn"

        async def interrupt(self) -> str:
            self.interrupted += 1
            return "cancelled"

        async def decide(self, request_id: str, allow: bool) -> str:
            return "approved" if allow else "denied"

        async def reply(self, request_id: str, answers: tuple[Answer, ...]) -> str:
            self.replied.append((request_id, answers))
            return "answered"

        async def events(self):
            while True:
                ev = await self.queue.get()
                yield ev
                if isinstance(ev, Closed):
                    return

        async def close(self) -> None:
            pass

    line = FakeLine()
    manifest = Manifest(
        commands=frozenset({"brief", "ask", "say", "interrupt", "decide", "reply"}),
        instruction=EXPECTED_INSTRUCTION,
    )
    assert EXPECTED_INSTRUCTION in build_system_prompt(manifest)
    assert "git destructive" in format_approval_speech(
        Approval("r1", "bash", "git_destructive", "git reset --hard")
    )

    bridge = LineBridge(line, manifest)
    initial_tools = bridge.build_tools()
    assert [t.name for t in initial_tools.standard_tools] == ["brief", "ask", "say", "interrupt"]

    worker = FakeWorker()
    bridge.start(worker)
    await asyncio.sleep(0.05)

    # Opening brief is spoken verbatim with no LLM pass.
    assert any(isinstance(f, TTSSpeakFrame) and f.text == "I'm idle." for f in worker.frames)
    worker.frames.clear()

    # Unsolicited operator response block is never spoken aloud verbatim.
    await line.queue.put(Said(text="Long screen markdown output", kind="response"))
    await asyncio.sleep(0.05)
    assert not any(isinstance(f, TTSSpeakFrame) for f in worker.frames)

    # ask speaks verbatim and returns run_llm=False.
    results = []

    async def cb(result, *, properties=None):
        results.append((result, properties))

    def _params(name: str, cid: str, args: dict) -> FunctionCallParams:
        return FunctionCallParams(name, cid, args, None, worker, None, cb)

    await bridge._handle_ask(_params("ask", "tc1", {"question": "what is in calc?"}))
    assert any(isinstance(f, TTSSpeakFrame) and f.text == "Calc has add and subtract." for f in worker.frames)
    assert results[-1][1].run_llm is False
    worker.frames.clear()

    # say speaks instant ack, survives transient preparing->idle and empty blocks, then speaks response verbatim.
    await bridge._handle_say(_params("say", "tc2", {"text": "run pytest"}))
    assert any(isinstance(f, TTSSpeakFrame) and f.append_to_context is False for f in worker.frames)
    worker.frames.clear()
    await line.queue.put(Phase("preparing"))
    await line.queue.put(Phase("idle"))
    await line.queue.put(Phase("streaming"))
    await line.queue.put(Said(text="", kind="response"))
    await line.queue.put(Said(text="All 8 tests passed.", kind="response"))
    await line.queue.put(Phase("idle"))
    await asyncio.sleep(0.05)
    assert [f.text for f in worker.frames if isinstance(f, TTSSpeakFrame)] == ["All 8 tests passed."]

    # Non-voice-approvable approval never exposes approve; voice-approvable appends approve last.
    await line.queue.put(ApprovalOpened(Approval("r1", "bash", "git_destructive", "reset")))
    await asyncio.sleep(0.05)
    assert not any(isinstance(f, LLMSetToolsFrame) for f in worker.frames)

    await line.queue.put(QuestionOpened("q1", (Question("Branch?", options=(Option("main"),)),)))
    await line.queue.put(ApprovalOpened(Approval("r2", "bash", "execute", "run tests")))
    await asyncio.sleep(0.05)
    tool_frames = [f for f in worker.frames if isinstance(f, LLMSetToolsFrame)]
    assert [t.name for t in tool_frames[-1].tools.standard_tools] == [
        "brief",
        "ask",
        "say",
        "interrupt",
        "answer_question",
        "approve",
    ]
    # While a question is open, say refuses usefully without touching the wire.
    worker.frames.clear()
    await bridge._handle_say(_params("say", "tc3", {"text": "do something"}))
    assert any(isinstance(f, TTSSpeakFrame) and "question" in f.text.lower() for f in worker.frames)
    assert len(line.said) == 1
    await bridge.stop()
