"""The line: PanVoice's one contract with a coding agent.

A line connects a call, a text thread or the inbox to one agent session. The
agent describes itself in the Manifest it returns from open(); the front-agent
builds its tools from that manifest, so a command a line lacks never becomes a
tool. A line raises LineError for a command its manifest does not list. The
PanCode line (pancode.py) and the ACP line for Claude Code and Codex implement
the same protocol.
"""

from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

# What a line can accept. A manifest lists the subset this session admits now.
COMMANDS = frozenset({"say", "ask", "brief", "interrupt", "decide", "reply"})

# PanCode's action classes (pancode src/domains/safety/action-classifier.ts:47). A spoken
# yes answers these; every other class, unknown included, waits for a tap on a screen.
VOICE_APPROVABLE = frozenset({"read", "write", "execute", "dispatch"})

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
    agent: str = "pancode"  # which line serves it: pancode, claude or codex


@dataclass(frozen=True)
class Manifest:
    commands: frozenset[str]  # subset of COMMANDS
    instruction: str = ""  # how the front-agent speaks for this agent, written by the agent


@dataclass(frozen=True)
class Approval:
    request_id: str
    tool: str
    action_class: str  # PanCode's vocabulary; other lines map onto it
    reason: str
    consequence: tuple[str, ...] = ()


def voice_approvable(approval: Approval) -> bool:
    return approval.action_class in VOICE_APPROVABLE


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
    answer written for a screen, which the front-agent summarizes; "note" is never spoken.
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
        agent = str(self.payload.get("agentId") or "A worker")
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
)


class LineError(RuntimeError):
    """The agent refused a command; the message is the agent's own reason."""


class Line(Protocol):
    target: Target

    async def open(self) -> Manifest: ...
    async def say(self, text: str) -> str: ...  # an instruction; returns the agent's ack, the answer arrives as Said
    async def ask(self, question: str) -> str: ...  # a side question; returns the answer, written for the ear
    async def brief(self) -> str: ...  # short spoken status, no model call where the agent can avoid one
    async def interrupt(self) -> str: ...
    async def decide(self, request_id: str, allow: bool) -> str: ...
    async def reply(self, request_id: str, answers: tuple[Answer, ...]) -> str: ...
    def events(self) -> AsyncIterator[LineEvent]: ...
    async def close(self) -> None: ...
