import asyncio
from pathlib import Path

import pytest
from pipecat.frames.frames import LLMMessagesAppendFrame, LLMSetToolsFrame, TTSSpeakFrame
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
        assert manifest == Manifest(commands=frozenset({"brief", "ask", "decide"}), instruction=EXPECTED_INSTRUCTION)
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
        assert await anext(events) == ManifestChanged(Manifest(commands=frozenset({"brief"}), instruction=EXPECTED_INSTRUCTION))
        with pytest.raises(LineError, match="cannot say"):
            await line.say("too late")
    finally:
        await line.close()
    assert [ev async for ev in events] == [Closed("client left")] and line._proc.returncode == 0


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
            self.said: list[str] = []

        async def open(self) -> Manifest:
            return Manifest(commands=frozenset({"brief", "ask", "say", "interrupt", "decide", "reply"}))

        async def brief(self) -> str:
            return "I'm idle."

        async def ask(self, question: str) -> str:
            return "Calc has add and subtract."

        async def say(self, text: str) -> str:
            self.said.append(text)
            return "turn"

        async def interrupt(self) -> str:
            return "cancelled"

        async def decide(self, request_id: str, allow: bool) -> str:
            return "approved" if allow else "denied"

        async def reply(self, request_id: str, answers: tuple[Answer, ...]) -> str:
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
    assert "git destructive" in format_approval_speech(Approval("r1", "bash", "git_destructive", "git reset --hard"))

    bridge = LineBridge(line, manifest)
    assert [t.name for t in bridge.build_tools().standard_tools] == ["brief", "ask", "say", "interrupt"]
    worker = FakeWorker()
    bridge.start(worker)
    await asyncio.sleep(0.05)

    # Opening brief is spoken verbatim; unsolicited response is ignored.
    assert any(isinstance(f, TTSSpeakFrame) and f.text == "I'm idle." for f in worker.frames)
    worker.frames.clear()
    await line.queue.put(Said(text="Long screen markdown output", kind="response"))
    await asyncio.sleep(0.05)
    assert not any(isinstance(f, TTSSpeakFrame) for f in worker.frames)

    results = []

    async def cb(result, *, properties=None):
        results.append((result, properties))

    def _params(name: str, cid: str, args: dict) -> FunctionCallParams:
        return FunctionCallParams(name, cid, args, None, worker, None, cb)

    # ask speaks verbatim with run_llm=False.
    await bridge._handle_ask(_params("ask", "tc1", {"question": "what is in calc?"}))
    assert any(isinstance(f, TTSSpeakFrame) and f.text == "Calc has add and subtract." for f in worker.frames)
    assert results[-1][1].run_llm is False

    # say speaks response verbatim, while screen-register Said is summarized (run_llm=True) and never spoken verbatim.
    worker.frames.clear()
    await bridge._handle_say(_params("say", "tc2", {"text": "run pytest"}))
    assert any(isinstance(f, TTSSpeakFrame) and f.append_to_context is False for f in worker.frames)
    worker.frames.clear()
    for ev in (Phase("preparing"), Phase("idle"), Phase("streaming"), Said("", "response"), Said("All 8 tests passed.", "response"), Phase("idle")):
        await line.queue.put(ev)
    await asyncio.sleep(0.05)
    assert [f.text for f in worker.frames if isinstance(f, TTSSpeakFrame)] == ["All 8 tests passed."]

    worker.frames.clear()
    await bridge._handle_say(_params("say", "tc2b", {"text": "inspect diff"}))
    worker.frames.clear()
    await line.queue.put(Said("```diff\n-a\n+b\n```", "screen"))
    await line.queue.put(Phase("idle"))
    await asyncio.sleep(0.05)
    assert not any(isinstance(f, TTSSpeakFrame) for f in worker.frames)
    assert any(isinstance(f, LLMMessagesAppendFrame) and f.run_llm for f in worker.frames)

    # Non-voice-approvable approval never exposes approve and handler rejects it; voice-approvable appends approve last.
    worker.frames.clear()
    await line.queue.put(ApprovalOpened(Approval("r1", "bash", "git_destructive", "reset")))
    await asyncio.sleep(0.05)
    assert not any(isinstance(f, LLMSetToolsFrame) for f in worker.frames)
    await bridge._handle_approve(_params("approve", "tc_deny", {"request_id": "r1", "allow": True}))
    assert results[-1][0].get("allowed_by_voice") is False

    await line.queue.put(QuestionOpened("q1", (Question("Branch?", options=(Option("main"),)),)))
    await line.queue.put(ApprovalOpened(Approval("r2", "bash", "execute", "run tests")))
    await asyncio.sleep(0.05)
    tool_frames = [f for f in worker.frames if isinstance(f, LLMSetToolsFrame)]
    assert [t.name for t in tool_frames[-1].tools.standard_tools] == ["brief", "ask", "say", "interrupt", "answer_question", "approve"]

    # While a question is open, say refuses usefully without touching the wire.
    worker.frames.clear()
    await bridge._handle_say(_params("say", "tc3", {"text": "do something"}))
    assert any(isinstance(f, TTSSpeakFrame) and "question" in f.text.lower() for f in worker.frames)
    assert len(line.said) == 2
    await bridge.stop()
