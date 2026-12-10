"""Line-to-pipeline bridge: manifest tools, system prompt, and live event relay."""

import asyncio
from typing import Any

from loguru import logger

from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import ToolsSchema
from pipecat.frames.frames import (
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    InterruptionFrame,
    LLMFullResponseStartFrame,
    LLMMessagesAppendFrame,
    LLMSetToolsFrame,
    TTSSpeakFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
    VADUserStartedSpeakingFrame,
)
from pipecat.observers.base_observer import BaseObserver, FramePushed
from pipecat.pipeline.worker import PipelineWorker
from pipecat.processors.aggregators.llm_context import NOT_GIVEN, NotGiven
from pipecat.services.llm_service import FunctionCallParams

from panvoice.line import (
    Approval,
    ApprovalClosed,
    ApprovalOpened,
    Closed,
    Line,
    LineError,
    Manifest,
    Phase,
    Said,
)
from panvoice.pancode import voice_approvable

_EMPTY_TURN_GRACE_SECS = 1.5


def build_system_prompt(manifest: Manifest | None) -> str:
    parts = [
        "You are Panos, speaking with the user over a live phone call in first person.",
        "Use short, natural spoken sentences. Never use markdown, bullet points, or code blocks. Lead with the answer.",
    ]
    if manifest is None:
        parts.append("No coding session is attached to this call. Have a concise voice conversation.")
    else:
        parts.append(
            "You are a thin voice relay for your PanCode coding session. "
            "Report only what PanCode actually says or asks; never invent status, tool results, or file contents."
        )
        caps = manifest.capabilities
        if "say" in caps:
            parts.append(
                "Use tell_panos to pass the user's instructions, questions, or steering to the coding session."
            )
        if "decide" in caps:
            parts.append(
                "Use answer_approval with the exact request_id and allow=true/false when the user answers an open approval "
                "that allows voice approval. If an approval requires tapping Approve on the screen, tell the user to tap it "
                "on their screen and never call answer_approval for it."
            )
        if not caps:
            parts.append("This call is listen-only; you cannot steer the session or answer approvals.")
        if manifest.instructions.strip():
            parts.append(manifest.instructions.strip())
    return " ".join(parts)


def format_approval_speech(approval: Approval) -> str:
    parts = [f"Approval needed for {approval.tool}: {approval.reason}."]
    if approval.consequence:
        parts.append(" ".join(approval.consequence))
    if voice_approvable(approval):
        parts.append("Say yes to approve or no to deny.")
    else:
        parts.append("Please tap Approve or Deny on your screen.")
    return " ".join(parts)


def format_approval_context(approval: Approval) -> str:
    if voice_approvable(approval):
        tier = "voice approval allowed via answer_approval"
    else:
        tier = "screen tap required; voice approval NOT allowed; ask the user to tap Approve or Deny on their screen"
    consequence = f" Consequence: {' '.join(approval.consequence)}." if approval.consequence else ""
    return (
        f"[Approval opened] request_id={approval.request_id}, tool={approval.tool}, "
        f"action_class={approval.action_class} ({tier}), reason={approval.reason}.{consequence}"
    )


class _SpeechStateObserver(BaseObserver):
    """Notifies LineBridge when user or bot speech starts and stops."""

    def __init__(self, bridge: "LineBridge") -> None:
        super().__init__(observe_every_push=False)
        self._bridge = bridge

    async def on_push_frame(self, data: FramePushed) -> None:
        frame = data.frame
        if isinstance(frame, (VADUserStartedSpeakingFrame, UserStartedSpeakingFrame)):
            self._bridge.on_user_started_speaking()
        elif isinstance(frame, UserStoppedSpeakingFrame):
            self._bridge.on_user_stopped_speaking()
        elif isinstance(frame, LLMFullResponseStartFrame):
            self._bridge.on_llm_started()
        elif isinstance(frame, BotStartedSpeakingFrame):
            self._bridge.on_bot_started_speaking()
        elif isinstance(frame, (BotStoppedSpeakingFrame, InterruptionFrame)):
            self._bridge.on_bot_stopped_speaking()


class LineBridge:
    """Connects a PanVoice Line to a running Pipecat PipelineWorker."""

    def __init__(self, line: Line, manifest: Manifest) -> None:
        self._line = line
        self._manifest = manifest
        self._worker: PipelineWorker | None = None
        self._event_task: asyncio.Task[None] | None = None
        self._flush_task: asyncio.Task[None] | None = None
        self._empty_turn_task: asyncio.Task[None] | None = None
        self._closed = False

        self.pending_approvals: dict[str, Approval] = {}
        self.phase: str | None = None
        self._said_queue: list[Said] = []

        self._user_speaking = False
        self._user_turn_pending = False
        self._bot_speaking = False
        self._flush_in_flight = False
        self._tools_state: tuple[bool, bool] = (False, False)

        self._say_tool = FunctionSchema(
            name="tell_panos",
            description="Send an instruction or message to the active PanCode coding session.",
            properties={
                "text": {
                    "type": "string",
                    "description": "Instruction or message for PanCode.",
                }
            },
            required=["text"],
            handler=self._handle_tell_panos,
        )
        self._decide_tool = FunctionSchema(
            name="answer_approval",
            description="Approve or deny an open PanCode approval request when voice approval is allowed.",
            properties={
                "request_id": {
                    "type": "string",
                    "description": "Exact request_id of the open approval.",
                },
                "allow": {
                    "type": "boolean",
                    "description": "True to approve, false to deny.",
                },
            },
            required=["request_id", "allow"],
            handler=self._handle_answer_approval,
        )

        self.observer: BaseObserver = _SpeechStateObserver(self)

    def _desired_tools_state(self) -> tuple[bool, bool]:
        if self._closed:
            return (False, False)
        say_exposed = "say" in self._manifest.capabilities
        # Expose answer_approval only while a voice-approvable approval is open.
        decide_exposed = "decide" in self._manifest.capabilities and any(
            voice_approvable(a) for a in self.pending_approvals.values()
        )
        return (say_exposed, decide_exposed)

    def _tools_for_state(self, state: tuple[bool, bool]) -> ToolsSchema | NotGiven:
        say_exposed, decide_exposed = state
        tools: list[FunctionSchema] = []
        if say_exposed:
            tools.append(self._say_tool)
        if decide_exposed:
            tools.append(self._decide_tool)
        if not tools:
            return NOT_GIVEN
        return ToolsSchema(standard_tools=tools)

    def build_tools(self) -> ToolsSchema | NotGiven:
        self._tools_state = self._desired_tools_state()
        return self._tools_for_state(self._tools_state)

    async def _sync_tools(self) -> None:
        if self._worker is None:
            return
        desired = self._desired_tools_state()
        if desired == self._tools_state:
            return
        self._tools_state = desired
        await self._worker.queue_frame(LLMSetToolsFrame(tools=self._tools_for_state(desired)))

    async def _handle_tell_panos(self, params: FunctionCallParams) -> None:
        if self._closed:
            await params.result_callback({"error": "The PanCode session has closed."})
            return
        text = str(params.arguments.get("text", "")).strip()
        if not text:
            await params.result_callback({"error": "Nothing to send."})
            return
        try:
            detail = await self._line.say(text)
        except LineError as exc:
            await params.result_callback({"error": str(exc)})
            return
        await params.result_callback({"status": "sent", "detail": detail})

    async def _handle_answer_approval(self, params: FunctionCallParams) -> None:
        if self._closed:
            await params.result_callback({"error": "The PanCode session has closed."})
            return
        request_id = str(params.arguments.get("request_id", "")).strip()
        allow = bool(params.arguments.get("allow", False))
        approval = self.pending_approvals.get(request_id)
        if approval is None:
            await params.result_callback(
                {
                    "error": f"No open approval with request_id {request_id!r}.",
                    "open_request_ids": list(self.pending_approvals),
                }
            )
            return
        if not voice_approvable(approval):
            await params.result_callback(
                {
                    "allowed_by_voice": False,
                    "error": (
                        f"{approval.tool} ({approval.action_class}) cannot be answered by voice. "
                        "Tell the user to tap Approve or Deny on their screen."
                    ),
                }
            )
            return
        try:
            detail = await self._line.decide(request_id, allow)
        except LineError as exc:
            await params.result_callback({"error": str(exc)})
            return
        self.pending_approvals.pop(request_id, None)
        await self._sync_tools()
        await params.result_callback({"status": "answered", "detail": detail})

    def start(self, worker: PipelineWorker) -> None:
        if self._event_task is not None:
            return
        self._worker = worker
        self._event_task = asyncio.create_task(self._consume_events(), name="panvoice-line-events")

    async def stop(self) -> None:
        for task in (self._event_task, self._flush_task, self._empty_turn_task):
            if task is not None and not task.done():
                task.cancel()
        if self._event_task is not None:
            try:
                await self._event_task
            except asyncio.CancelledError:
                pass
        self._event_task = None
        self._flush_task = None
        self._empty_turn_task = None

    def on_user_started_speaking(self) -> None:
        self._user_speaking = True
        self._user_turn_pending = True
        self._cancel_empty_turn_timer()

    def on_user_stopped_speaking(self) -> None:
        self._user_speaking = False
        self._cancel_empty_turn_timer()
        # If VAD fired on noise and no LLM turn starts, release queued Said blocks after a brief grace window.
        self._empty_turn_task = asyncio.create_task(self._release_empty_user_turn())

    def on_llm_started(self) -> None:
        self._cancel_empty_turn_timer()

    def on_bot_started_speaking(self) -> None:
        self._bot_speaking = True
        self._cancel_empty_turn_timer()

    def on_bot_stopped_speaking(self) -> None:
        self._bot_speaking = False
        self._user_turn_pending = False
        self._flush_in_flight = False
        self._maybe_schedule_flush()

    def _cancel_empty_turn_timer(self) -> None:
        if self._empty_turn_task is not None and not self._empty_turn_task.done():
            self._empty_turn_task.cancel()
        self._empty_turn_task = None

    async def _release_empty_user_turn(self) -> None:
        try:
            await asyncio.sleep(_EMPTY_TURN_GRACE_SECS)
        except asyncio.CancelledError:
            return
        if not self._user_speaking and not self._bot_speaking:
            self._user_turn_pending = False
            self._maybe_schedule_flush()

    def _can_flush_said(self) -> bool:
        return (
            bool(self._said_queue)
            and self._worker is not None
            and not self._closed
            and not self._user_speaking
            and not self._user_turn_pending
            and not self._bot_speaking
            and not self._flush_in_flight
        )

    def _maybe_schedule_flush(self) -> None:
        if not self._can_flush_said():
            return
        if self._flush_task is not None and not self._flush_task.done():
            return
        self._flush_task = asyncio.create_task(self._flush_said(), name="panvoice-flush-said")

    async def _flush_said(self) -> None:
        if not self._can_flush_said() or self._worker is None:
            return
        batch = self._said_queue[:]
        self._said_queue.clear()
        self._flush_in_flight = True
        joined = "\n\n".join(f"[{item.kind}] {item.text}" for item in batch)
        message: dict[str, Any] = {
            "role": "user",
            "content": (
                f"[PanCode update]\n{joined}\n"
                "Relay this to the user in first person using one or two short spoken sentences with no markdown."
            ),
        }
        await self._worker.queue_frame(LLMMessagesAppendFrame(messages=[message], run_llm=True))

    async def _consume_events(self) -> None:
        assert self._worker is not None
        try:
            async for event in self._line.events():
                match event:
                    case Phase(phase=phase):
                        self.phase = phase
                    case Said() as said:
                        self._said_queue.append(said)
                        self._maybe_schedule_flush()
                    case ApprovalOpened(approval=approval):
                        self.pending_approvals[approval.request_id] = approval
                        await self._sync_tools()
                        await self._worker.queue_frame(
                            LLMMessagesAppendFrame(
                                messages=[{"role": "user", "content": format_approval_context(approval)}],
                                run_llm=False,
                            )
                        )
                        await self._worker.queue_frame(
                            TTSSpeakFrame(text=format_approval_speech(approval), append_to_context=True)
                        )
                    case ApprovalClosed(request_id=request_id, status=status):
                        self.pending_approvals.pop(request_id, None)
                        await self._sync_tools()
                        await self._worker.queue_frame(
                            LLMMessagesAppendFrame(
                                messages=[
                                    {
                                        "role": "user",
                                        "content": f"[Approval closed] request_id={request_id}, status={status}.",
                                    }
                                ],
                                run_llm=False,
                            )
                        )
                    case Closed(reason=reason):
                        self._closed = True
                        self.pending_approvals.clear()
                        self._said_queue.clear()
                        await self._sync_tools()
                        await self._worker.queue_frame(
                            LLMMessagesAppendFrame(
                                messages=[
                                    {
                                        "role": "user",
                                        "content": f"[Session closed] The PanCode session left ({reason}). Tools are disabled.",
                                    }
                                ],
                                run_llm=False,
                            )
                        )
                        await self._worker.queue_frame(
                            TTSSpeakFrame(text="The PanCode session left.", append_to_context=True)
                        )
                        return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("PanCode line event consumer failed")
