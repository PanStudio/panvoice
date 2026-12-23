"""The line: PanVoice's one contract with a coding agent.

A line connects a call, a text thread or the inbox to one agent session. The
agent describes itself in the Manifest it returns from open(); the call
routes speech by that manifest, so a command a line lacks is never sent. A line
raises LineError for a command its manifest does not list. The PanCode line
(pancode.py) and the ACP line for Claude Code and Codex implement the same
protocol.
"""

import asyncio
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

# What a line can accept. A manifest lists the subset this session admits now.
COMMANDS = frozenset({"say", "talk", "ask", "brief", "interrupt", "decide", "reply", "page.ack"})

# PanCode's action classes (pancode src/domains/safety/action-classifier.ts:47). A spoken yes may answer these,
# unless the line says a card needs a tap; every other class, unknown included, always waits for one.
VOICE_APPROVABLE = frozenset({"read", "write", "execute", "dispatch"})

# asyncio's default of 64 KiB per line is less than a long transcript replay or a file an agent writes.
STDIO_LINE_LIMIT = 64 * 1024 * 1024

SPEAK_TITLE = "Speak to the operator"  # the speak tool's own title; some agents ask for permission under it
# How a coding agent PanVoice starts learns to use `panvoice mcp`: MCP server instructions for
# Claude Code, developer instructions for Codex.
SPEAK_INSTRUCTION = (
    "The operator follows this session from their phone. When you have the answer or the outcome, call the "
    "panvoice speak tool with it in one or two short spoken sentences, first person, before your written reply. "
    "Speak results, not plans; keep code, paths and details in the written reply."
)


@dataclass(frozen=True)
class Target:
    session_id: str
    host: str | None = None  # None means this machine
    agent: str = "pancode"  # which line serves it: an id from agents.py


@dataclass(frozen=True)
class Manifest:
    commands: frozenset[str]  # subset of COMMANDS
    holder: str = ""  # who has control of the session, when commands are missing because this line does not
    notice: str = ""  # what the operator can do about that, written for a screen


@dataclass(frozen=True)
class Approval:
    request_id: str
    tool: str
    action_class: str  # PanCode's vocabulary; other lines map onto it
    reason: str
    consequence: tuple[str, ...] = ()
    needs_tap: bool = False  # the line cannot tell what a yes would allow, whatever the class says


def voice_approvable(approval: Approval) -> bool:
    return approval.action_class in VOICE_APPROVABLE and not approval.needs_tap


@dataclass(frozen=True)
class Option:
    label: str
    description: str = ""


@dataclass(frozen=True)
class Question:
    question: str
    header: str = ""
    options: tuple[Option, ...] = ()
    allow_free_text: bool = True
    multi_select: bool = False


@dataclass(frozen=True)
class Answer:
    """One answer per Question, by index: chosen option labels, free text, or both."""

    options: tuple[str, ...] = ()
    text: str = ""


@dataclass(frozen=True)
class Said:
    """A transcript block worth relaying.

    kind "response" is the agent's answer written for the ear and is spoken as is; "screen" is an
    answer written for a screen, of which a call speaks only a cleaned first sentence; "note" is never spoken.
    """

    text: str
    kind: str


@dataclass(frozen=True)
class Phase:
    phase: str


@dataclass(frozen=True)
class ApprovalOpened:
    approval: Approval


@dataclass(frozen=True)
class ApprovalClosed:
    request_id: str
    status: str


@dataclass(frozen=True)
class QuestionOpened:
    request_id: str
    questions: tuple[Question, ...]


@dataclass(frozen=True)
class QuestionClosed:
    request_id: str
    status: str  # answered, cancelled or expired


@dataclass(frozen=True)
class RunEvent:
    """Work finished or changed: run.completed, run.failed or job.changed."""

    kind: str
    payload: Mapping[str, Any] = field(default_factory=dict)

    def summary(self) -> str:
        """One short sentence for a notification or for speech."""
        # An id such as "verifier" or "build_runner" reads as "The verifier"; a proper name such as "Claude Code" stays.
        name = " ".join(re.split(r"[-_\s]+", str(self.payload.get("agentId") or ""))).strip()
        if name and name == name.lower() and not name[-1].isdigit():
            name = f"the {name}"
        agent = name[:1].upper() + name[1:] if name else "A worker"
        if self.kind == "run.completed":
            outcome = str(self.payload.get("outcome") or "").strip()
            return f"{agent} finished with {outcome}." if outcome and outcome != "succeeded" else f"{agent} finished."
        if self.kind == "run.failed":
            detail = str(self.payload.get("outcomeDetail") or self.payload.get("reason") or "").strip()
            return f"{agent} failed: {detail[:100].rstrip('.')}." if detail else f"{agent} failed."
        return f"Job {self.payload.get('jobId') or ''} is now {self.payload.get('state') or 'updated'}.".replace("  ", " ")


@dataclass(frozen=True)
class ManifestChanged:
    manifest: Manifest


@dataclass(frozen=True)
class Closed:
    reason: str


@dataclass(frozen=True)
class Page:
    """The agent wants the operator. The text is written for the ear: the push body and a call's first line."""

    page_id: str
    text: str
    urgency: str  # "low" is quiet, "normal" buzzes, "high" buzzes and stays until handled
    expires_at: float  # epoch seconds


LineEvent = (
    Said
    | Phase
    | ApprovalOpened
    | ApprovalClosed
    | QuestionOpened
    | QuestionClosed
    | RunEvent
    | ManifestChanged
    | Closed
    | Page
)


class LineError(RuntimeError):
    """The agent refused a command; the message is the agent's own reason."""


@dataclass(frozen=True)
class TalkDone:
    text: str  # the whole reply; it wins over the joined clauses
    action: str  # "answered", or "steered" when the agent handed the work to its main loop
    turn_id: str = ""  # the steered turn, whose answer later arrives as a Said "response"


class Talk:
    """One talk exchange. Iterate it for reply clauses as they stream; done resolves to TalkDone or LineError.

    cancel() ends the clauses at once. done still resolves afterwards, because a steer sent before the
    cancel stands and its answer is still owed.
    """

    def __init__(self, talk_id: str, send_cancel: Callable[[], Awaitable[None]]) -> None:
        self.id = talk_id
        self.done: asyncio.Future[TalkDone] = asyncio.get_running_loop().create_future()
        self._clauses: asyncio.Queue[str | None] = asyncio.Queue()
        self._send_cancel = send_cancel
        self._streamed = self._cancelled = False

    def feed(self, clause: str) -> None:
        if clause and not self._cancelled:
            self._streamed = True
            self._clauses.put_nowait(clause)

    def finish(self, outcome: TalkDone | LineError) -> None:
        # A hung-up call cancels the task awaiting done, and with it the future; the line closing later
        # must not fail its reader on it.
        if self.done.done():
            self._clauses.put_nowait(None)
            return
        if isinstance(outcome, LineError):
            self.done.set_exception(outcome)
        else:
            if not self._streamed:
                self.feed(outcome.text)
            self.done.set_result(outcome)
        self._clauses.put_nowait(None)

    async def cancel(self) -> None:
        if self._cancelled or self.done.done():
            return
        self._cancelled = True
        self._clauses.put_nowait(None)
        try:
            await self._send_cancel()
        except (LineError, OSError):
            pass  # the line is gone, so its close finishes this talk

    def __aiter__(self) -> "Talk":
        return self

    async def __anext__(self) -> str:
        # A clause dequeued just as the caller cancelled is stale, so it is dropped too.
        if (clause := await self._clauses.get()) is not None and not self._cancelled:
            return clause
        self._clauses.put_nowait(None)
        if not self._cancelled and self.done.done() and not self.done.cancelled() and (exc := self.done.exception()) is not None:
            raise exc
        raise StopAsyncIteration


class Line(Protocol):
    target: Target

    async def open(self) -> Manifest: ...
    async def say(self, text: str) -> str: ...  # an instruction; returns the agent's ack, the answer arrives as Said
    async def talk(self, text: str, channel: str) -> Talk: ...  # channel "voice" or "text"; only where listed
    async def ask(self, question: str) -> str: ...  # a side question; returns the answer, written for the ear
    async def brief(self) -> str: ...  # short spoken status, no model call where the agent can avoid one
    async def interrupt(self) -> str: ...
    async def decide(self, request_id: str, allow: bool) -> str: ...
    async def reply(self, request_id: str, answers: tuple[Answer, ...]) -> str: ...
    async def ack_page(self, page_id: str) -> None: ...  # only where the manifest lists page.ack
    def events(self) -> AsyncIterator[LineEvent]: ...
    async def close(self) -> None: ...
