"""Line-to-pipeline router bridge: manifest tools, system prompt, and live event relay."""

import asyncio
from contextlib import suppress
from typing import Any

from loguru import logger

from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import ToolsSchema
from pipecat.frames.frames import (
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    FunctionCallResultProperties,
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
    Answer,
    Approval,
    ApprovalClosed,
    ApprovalOpened,
    Closed,
    Line,
    LineError,
    Manifest,
    ManifestChanged,
    Phase,
    Question,
    QuestionClosed,
    QuestionOpened,
    RunEvent,
    Said,
    voice_approvable,
)

_EMPTY_TURN_GRACE_SECS = 1.5
_ACK_PHRASE = "On it."
_CLOSED_MSG = "The PanCode session has closed."
_NO_LLM_PROPS = FunctionCallResultProperties(run_llm=False)

_COMMAND_HINTS: tuple[tuple[str, str], ...] = (
    (
        "brief",
        "Call brief only for the session's own status (idle, working, waiting). "
        "Anything about the project itself, such as git, tests or files, is ask for a question or say for a task.",
    ),
    ("ask", "Call ask for questions about the project, code, or session."),
    ("say", "Call say to give Panos an instruction or task."),
    ("interrupt", "Call interrupt when the user asks to stop or cancel the current run."),
    ("reply", "Call answer_question with the exact request_id and answers list when a question is open."),
    (
        "decide",
        "Call approve with the exact request_id and allow true or false only for voice-approvable cards. "
        "If a card requires a screen tap, tell the user to tap Approve or Deny on their screen.",
    ),
)


def build_system_prompt(manifest: Manifest) -> str:
    parts = [
        manifest.instruction.strip()
        or "You are the voice of Panos, the agent running this PanCode session. Relay, do not answer for it.",
        "Speak short, natural sentences with no markdown or code blocks. "
        "When a tool applies, call it immediately without filler text. "
        "Never invent status, tool results, or file contents.",
    ]
    caps = manifest.commands
    if caps:
        parts.extend(hint for cmd, hint in _COMMAND_HINTS if cmd in caps)
    else:
        parts.append("This call is listen-only; you cannot run commands or answer approvals.")
    return " ".join(parts)


def format_approval_speech(approval: Approval) -> str:
    parts = [f"Approval needed for {approval.tool}, {approval.action_class.replace('_', ' ')}: {approval.reason}."]
    if approval.consequence:
        parts.append(" ".join(approval.consequence))
    parts.append(
        "Say yes to approve or no to deny."
        if voice_approvable(approval)
        else "Please tap Approve or Deny on your screen."
    )
    return " ".join(parts)


def format_approval_context(approval: Approval) -> str:
    tier = (
        "voice approval allowed via approve tool"
        if voice_approvable(approval)
        else "screen tap required; voice approval NOT allowed; ask the user to tap Approve or Deny on their screen"
    )
    consequence = f" Consequence: {' '.join(approval.consequence)}." if approval.consequence else ""
    return (
        f"[Approval opened] request_id={approval.request_id}, tool={approval.tool}, "
        f"action_class={approval.action_class} ({tier}), reason={approval.reason}.{consequence}"
    )


def format_question_speech(questions: tuple[Question, ...]) -> str:
    parts: list[str] = []
    for q in questions:
        text = q.question.strip()
        if text:
            parts.append(text if text[-1] in ".?!" else f"{text}.")
        if q.options:
            parts.append(f"Options: {', '.join(opt.label for opt in q.options)}.")
    return " ".join(parts) or "Panos has a question for you."


def format_question_context(request_id: str, questions: tuple[Question, ...]) -> str:
    lines = [f"[Question opened] request_id={request_id}"]
    for idx, q in enumerate(questions):
        opts = ", ".join(opt.label for opt in q.options) if q.options else "none"
        lines.append(
            f"  [{idx}] {q.question} (options: {opts}; allow_free_text={q.allow_free_text}; multi_select={q.multi_select})"
        )
    return "\n".join(lines)


def _parse_answers(questions: tuple[Question, ...], raw_answers: Any) -> tuple[Answer, ...] | str:
    if not isinstance(raw_answers, list) or len(raw_answers) != len(questions):
        return f"Provide exactly {len(questions)} answer(s), one per question in order."
    parsed: list[Answer] = []
    for idx, (q, item) in enumerate(zip(questions, raw_answers)):
        opts = tuple(str(o) for o in (item.get("options") or ())) if isinstance(item, dict) else ()
        text = str(item.get("text") or "").strip() if isinstance(item, dict) else str(item).strip()
        allowed = {opt.label for opt in q.options}
        if invalid := [label for label in opts if label not in allowed]:
            return f"Question {idx} invalid option(s): {invalid}. Valid options: {sorted(allowed)}."
        if len(opts) > 1 and not q.multi_select:
            return f"Question {idx} allows only one option."
        if text and not q.allow_free_text:
            return f"Question {idx} does not allow free text. Choose from: {sorted(allowed)}."
        if not opts and not text:
            return f"Question {idx} needs an option or text answer."
        # Models echo the chosen label into text too; PanCode would record "Subtract; Subtract".
        parsed.append(Answer(options=opts, text="" if text.casefold() in {o.casefold() for o in opts} else text))
    return tuple(parsed)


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
    """Connects a PanVoice Line to a running Pipecat PipelineWorker as a thin router."""

    def __init__(self, line: Line, manifest: Manifest) -> None:
        self._line = line
        self._manifest = manifest
        self._worker: PipelineWorker | None = None
        self._event_task: asyncio.Task[None] | None = None
        self._brief_task: asyncio.Task[None] | None = None
        self._flush_task: asyncio.Task[None] | None = None
        self._empty_turn_task: asyncio.Task[None] | None = None
        self._closed = False

        self.pending_approvals: dict[str, Approval] = {}
        self.pending_questions: dict[str, tuple[Question, ...]] = {}
        self.phase: str | None = None
        self._said_queue: list[Said] = []
        self._awaiting_say_response = False
        self._received_say_response = False
        self._acked = False  # the LLM already spoke the ack for the tool call in flight

        self._user_speaking = False
        self._user_turn_pending = False
        self._bot_speaking = False
        self._tools_state: tuple[bool, ...] = (False,) * 6

        # Keep the order byte-stable and append approve last so the LLM prompt prefix cache survives.
        self._tools: tuple[FunctionSchema, ...] = (
            FunctionSchema(
                name="brief",
                description=(
                    "Session status only: whether Panos is idle or working, on what, and what waits on the user. "
                    "Not for questions about code, files, tests or git; use ask for those."
                ),
                properties={},
                required=[],
                handler=self._handle_brief,
            ),
            FunctionSchema(
                name="ask",
                description="Ask Panos a question about the project, code, or session.",
                properties={"question": {"type": "string", "description": "The question for Panos."}},
                required=["question"],
                handler=self._handle_ask,
            ),
            FunctionSchema(
                name="say",
                description="Give Panos an instruction or task to perform in the coding session.",
                properties={"text": {"type": "string", "description": "Instruction or task for Panos."}},
                required=["text"],
                handler=self._handle_say,
            ),
            FunctionSchema(
                name="interrupt",
                description="Stop or cancel the currently running PanCode turn.",
                properties={},
                required=[],
                handler=self._handle_interrupt,
            ),
            FunctionSchema(
                name="answer_question",
                description="Answer an open PanCode question round with one entry per question in order.",
                properties={
                    "request_id": {"type": "string", "description": "Exact request_id of the open question round."},
                    "answers": {
                        "type": "array",
                        "description": "One answer object per question by index.",
                        "items": {
                            "type": "object",
                            "properties": {
                                "options": {"type": "array", "items": {"type": "string"}, "description": "Chosen option labels."},
                                "text": {"type": "string", "description": "Free text answer."},
                            },
                        },
                    },
                },
                required=["request_id", "answers"],
                handler=self._handle_answer_question,
            ),
            FunctionSchema(
                name="approve",
                description="Approve or deny an open voice-approvable PanCode approval card.",
                properties={
                    "request_id": {"type": "string", "description": "Exact request_id of the open approval."},
                    "allow": {"type": "boolean", "description": "True to approve, false to deny."},
                },
                required=["request_id", "allow"],
                handler=self._handle_approve,
            ),
        )
        self.observer: BaseObserver = _SpeechStateObserver(self)

    def _desired_tools_state(self) -> tuple[bool, ...]:
        if self._closed:
            return (False,) * 6
        cmds = self._manifest.commands
        return (
            "brief" in cmds,
            "ask" in cmds,
            "say" in cmds,
            "interrupt" in cmds,
            "reply" in cmds and bool(self.pending_questions),
            "decide" in cmds and any(voice_approvable(a) for a in self.pending_approvals.values()),
        )

    def _tools_for_state(self, state: tuple[bool, ...]) -> ToolsSchema | NotGiven:
        tools = [tool for enabled, tool in zip(state, self._tools) if enabled]
        return ToolsSchema(standard_tools=tools) if tools else NOT_GIVEN

    def build_tools(self) -> ToolsSchema | NotGiven:
        self._tools_state = self._desired_tools_state()
        return self._tools_for_state(self._tools_state)

    async def _sync_tools(self) -> None:
        if self._worker is None:
            return
        desired = self._desired_tools_state()
        if desired != self._tools_state:
            self._tools_state = desired
            await self._worker.queue_frame(LLMSetToolsFrame(tools=self._tools_for_state(desired)))

    async def _speak(self, text: str, *, append_to_context: bool = True) -> None:
        if self._worker is not None and text.strip():
            await self._worker.queue_frame(TTSSpeakFrame(text=text, append_to_context=append_to_context))

    async def _append_note(self, content: str, *, run_llm: bool = False) -> None:
        if self._worker is not None:
            await self._worker.queue_frame(
                LLMMessagesAppendFrame(messages=[{"role": "user", "content": content}], run_llm=run_llm)
            )

    async def _finish(
        self, params: FunctionCallParams, spoken: str, payload: dict[str, Any], *, append_to_context: bool = True
    ) -> None:
        await self._speak(spoken, append_to_context=append_to_context)
        await params.result_callback(payload, properties=_NO_LLM_PROPS)

    async def _check_open(self, params: FunctionCallParams) -> bool:
        if self._closed:
            await self._finish(params, _CLOSED_MSG, {"error": _CLOSED_MSG})
            return False
        return True

    def tool_ack(self, tool: str) -> str | None:
        """The ack the LLM speaks the moment it names a tool: only say and ask do slow work."""
        if tool not in ("say", "ask") or self._closed or (tool == "say" and self.pending_questions):
            return None
        self._acked = True
        return _ACK_PHRASE

    def _take_ack(self) -> bool:
        acked, self._acked = self._acked, False
        return acked

    async def _speak_opening_brief(self) -> None:
        try:
            text = await self._line.brief()
        except asyncio.CancelledError:
            raise
        except LineError as exc:
            logger.warning("Opening brief failed: {}", exc)
            return
        # An open card was already spoken from the replay, and the brief would only repeat it.
        if not (self.pending_questions or self.pending_approvals):
            await self._speak(text, append_to_context=True)

    async def _handle_brief(self, params: FunctionCallParams) -> None:
        if not await self._check_open(params):
            return
        try:
            text = await self._line.brief()
        except LineError as exc:
            await self._finish(params, str(exc), {"error": str(exc)})
            return
        await self._finish(params, text, {"status": "ok", "text": text})

    async def _handle_ask(self, params: FunctionCallParams) -> None:
        acked = self._take_ack()
        if not await self._check_open(params):
            return
        question = str(params.arguments.get("question", "")).strip()
        if not question:
            await params.result_callback({"error": "Nothing to ask."})
            return
        if not acked:
            await self._speak(_ACK_PHRASE, append_to_context=False)
        try:
            answer = await self._line.ask(question)
        except LineError as exc:
            await self._finish(params, str(exc), {"error": str(exc)})
            return
        await self._finish(params, answer, {"status": "answered", "text": answer})

    async def _handle_say(self, params: FunctionCallParams) -> None:
        acked = self._take_ack()
        if not await self._check_open(params):
            return
        if self.pending_questions:
            msg = "Please answer the open question first."
            await self._finish(params, msg, {"error": msg, "open_question_ids": list(self.pending_questions)})
            return
        text = str(params.arguments.get("text", "")).strip()
        if not text:
            await params.result_callback({"error": "Nothing to send."})
            return
        prev = (self._awaiting_say_response, self._received_say_response)
        self._awaiting_say_response, self._received_say_response = True, False
        try:
            detail = await self._line.say(text)
        except LineError as exc:
            self._awaiting_say_response, self._received_say_response = prev
            spoken = "Please answer the open question first." if "question" in str(exc).lower() else str(exc)
            await self._finish(params, spoken, {"error": str(exc)})
            return
        self._user_turn_pending = False
        if not acked:
            await self._speak(_ACK_PHRASE, append_to_context=False)
        await params.result_callback({"status": "sent", "detail": detail}, properties=_NO_LLM_PROPS)

    async def _handle_interrupt(self, params: FunctionCallParams) -> None:
        if not await self._check_open(params):
            return
        try:
            detail = await self._line.interrupt()
        except LineError as exc:
            await self._finish(params, str(exc), {"error": str(exc)})
            return
        self._awaiting_say_response = self._received_say_response = False
        self._said_queue.clear()
        await self._finish(params, "Stopped.", {"status": "interrupted", "detail": detail})

    async def _handle_approve(self, params: FunctionCallParams) -> None:
        if not await self._check_open(params):
            return
        request_id = str(params.arguments.get("request_id", "")).strip()
        allow = bool(params.arguments.get("allow", False))
        approval = self.pending_approvals.get(request_id)
        if approval is None:
            await params.result_callback(
                {"error": f"No open approval with request_id {request_id!r}.", "open_request_ids": list(self.pending_approvals)}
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
            await self._finish(params, str(exc), {"error": str(exc)})
            return
        self.pending_approvals.pop(request_id, None)
        await self._sync_tools()
        await self._finish(params, "Approved." if allow else "Denied.", {"status": "answered", "detail": detail})

    async def _handle_answer_question(self, params: FunctionCallParams) -> None:
        if not await self._check_open(params):
            return
        request_id = str(params.arguments.get("request_id", "")).strip()
        questions = self.pending_questions.get(request_id)
        if questions is None:
            await params.result_callback(
                {"error": f"No open question with request_id {request_id!r}.", "open_request_ids": list(self.pending_questions)}
            )
            return
        parsed = _parse_answers(questions, params.arguments.get("answers"))
        if isinstance(parsed, str):
            await params.result_callback({"error": parsed})
            return
        try:
            detail = await self._line.reply(request_id, parsed)
        except LineError as exc:
            spoken = str(exc)
            if "stale" in spoken.lower():
                self.pending_questions.pop(request_id, None)
                await self._sync_tools()
                spoken = "That question was already answered."
            await self._finish(params, spoken, {"error": str(exc)})
            return
        self.pending_questions.pop(request_id, None)
        await self._sync_tools()
        await self._finish(params, "Sent.", {"status": "answered", "detail": detail})

    def start(self, worker: PipelineWorker) -> None:
        if self._event_task is not None:
            return
        self._worker = worker
        self._event_task = asyncio.create_task(self._consume_events(), name="panvoice-line-events")
        if "brief" in self._manifest.commands:
            self._brief_task = asyncio.create_task(self._speak_opening_brief(), name="panvoice-opening-brief")

    async def stop(self) -> None:
        for task in (self._brief_task, self._event_task, self._flush_task, self._empty_turn_task):
            if task is not None and not task.done():
                task.cancel()
        for task in (self._brief_task, self._event_task):
            if task is not None:
                with suppress(asyncio.CancelledError):
                    await task
        self._brief_task = self._event_task = self._flush_task = self._empty_turn_task = None

    def on_user_started_speaking(self) -> None:
        self._user_speaking = self._user_turn_pending = True
        self._acked = False  # a barge-in cancels the tool call whose ack was spoken
        self._cancel_empty_turn_timer()

    def on_user_stopped_speaking(self) -> None:
        self._user_speaking = False
        self._cancel_empty_turn_timer()
        self._empty_turn_task = asyncio.create_task(self._release_empty_user_turn())

    def on_llm_started(self) -> None:
        self._cancel_empty_turn_timer()

    def on_bot_started_speaking(self) -> None:
        self._bot_speaking = True
        self._cancel_empty_turn_timer()

    def on_bot_stopped_speaking(self) -> None:
        self._bot_speaking = self._user_turn_pending = False
        self._maybe_schedule_flush()

    def _cancel_empty_turn_timer(self) -> None:
        if self._empty_turn_task is not None and not self._empty_turn_task.done():
            self._empty_turn_task.cancel()
        self._empty_turn_task = None

    async def _release_empty_user_turn(self) -> None:
        with suppress(asyncio.CancelledError):
            await asyncio.sleep(_EMPTY_TURN_GRACE_SECS)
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
        )

    def _maybe_schedule_flush(self) -> None:
        if self._can_flush_said() and (self._flush_task is None or self._flush_task.done()):
            self._flush_task = asyncio.create_task(self._flush_said(), name="panvoice-flush-said")

    async def _flush_said(self) -> None:
        if not self._can_flush_said() or self._worker is None:
            return
        batch = self._said_queue[:]
        self._said_queue.clear()
        for said in batch:
            if said.kind == "response":
                await self._speak(said.text, append_to_context=True)
            else:
                await self._append_note(
                    f"[Agent reply, written for a screen]\n{said.text}\n"
                    "Tell the user what it means in one or two short spoken sentences, in first person. "
                    "Never read code, file paths, diffs or command lines aloud.",
                    run_llm=True,
                )

    async def _consume_events(self) -> None:
        assert self._worker is not None
        try:
            async for event in self._line.events():
                match event:
                    case Phase(phase=phase):
                        self.phase = phase
                        if self._awaiting_say_response and self._received_say_response and phase in ("idle", "ended"):
                            self._awaiting_say_response = self._received_say_response = False
                    case Said(text=text, kind=kind) as said:
                        # Only relay answers to a say this call sent; the operator's own turns stay on their screen.
                        if kind in ("response", "screen") and text.strip() and self._awaiting_say_response:
                            self._received_say_response = True
                            if self.phase in (None, "idle", "ended"):
                                self._awaiting_say_response = self._received_say_response = False
                            self._said_queue.append(said)
                            self._maybe_schedule_flush()
                    case ApprovalOpened(approval=approval):
                        self.pending_approvals[approval.request_id] = approval
                        await self._sync_tools()
                        await self._append_note(format_approval_context(approval))
                        await self._speak(format_approval_speech(approval), append_to_context=True)
                    case ApprovalClosed(request_id=request_id, status=status):
                        self.pending_approvals.pop(request_id, None)
                        await self._sync_tools()
                        await self._append_note(f"[Approval closed] request_id={request_id}, status={status}.")
                    case QuestionOpened(request_id=request_id, questions=questions):
                        self.pending_questions[request_id] = questions
                        await self._sync_tools()
                        await self._append_note(format_question_context(request_id, questions))
                        await self._speak(format_question_speech(questions), append_to_context=True)
                    case QuestionClosed(request_id=request_id, status=status):
                        self.pending_questions.pop(request_id, None)
                        await self._sync_tools()
                        await self._append_note(f"[Question closed] request_id={request_id}, status={status}.")
                    case RunEvent() as run_event if not self._awaiting_say_response:
                        await self._speak(run_event.summary(), append_to_context=True)
                    case ManifestChanged(manifest=manifest):
                        self._manifest = manifest
                        await self._sync_tools()
                    case Closed(reason=reason):
                        self._closed = True
                        self._awaiting_say_response = self._received_say_response = False
                        self.pending_approvals.clear()
                        self.pending_questions.clear()
                        self._said_queue.clear()
                        await self._sync_tools()
                        await self._append_note(
                            f"[Session closed] The PanCode session left ({reason}). Tools are disabled."
                        )
                        await self._speak("The PanCode session left.", append_to_context=True)
                        return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("PanCode line event consumer failed")
