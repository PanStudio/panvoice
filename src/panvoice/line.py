"""The line: PanVoice's one contract with a coding agent.

A line connects a call, a text thread or the inbox to one agent session. The
agent describes itself in the Manifest it returns from open(); the front-agent
builds its tools from that manifest, so a capability a line lacks never becomes
a tool. Lines for other agents implement the same protocol.
"""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class Target:
    session_id: str
    host: str | None = None  # None means this machine


@dataclass(frozen=True)
class Manifest:
    capabilities: frozenset[str]  # subset of {"say", "decide"} today
    instructions: str = ""  # how the agent wants to be spoken for, served by the agent


@dataclass(frozen=True)
class Approval:
    request_id: str
    tool: str
    action_class: str
    reason: str
    consequence: tuple[str, ...] = ()


@dataclass(frozen=True)
class Said:
    """A transcript block worth relaying: the agent's answer, or a note."""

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
class Closed:
    reason: str


LineEvent = Said | Phase | ApprovalOpened | ApprovalClosed | Closed


class LineError(RuntimeError):
    """The agent refused a command; the message is the agent's own reason."""


class Line(Protocol):
    async def open(self) -> Manifest: ...
    async def say(self, text: str) -> str: ...
    async def decide(self, request_id: str, allow: bool) -> str: ...
    def events(self) -> AsyncIterator[LineEvent]: ...
    async def close(self) -> None: ...
