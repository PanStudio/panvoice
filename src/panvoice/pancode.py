"""The PanCode line, over PanCode's attach protocol (v1).

A PanCode terminal session admits attach clients after its operator runs
`/attach observe|approve|pair`; that word is the most this line can do.
`pancode session attach <id> --json` relays the protocol as NDJSON on stdio, so
a session on another machine is reached by running it over ssh.

Wire source: pancode src/domains/attach/protocol.ts (events and commands),
src/cli/session-attach.ts (stdio relay), src/interactive/attach-host.ts (say
steers a running turn, starts one when idle, is refused while a card is open).
"""

import asyncio
import json
import shlex
from collections.abc import AsyncIterator, Sequence

from panvoice.line import (
    Approval,
    ApprovalClosed,
    ApprovalOpened,
    Closed,
    LineError,
    LineEvent,
    Manifest,
    Phase,
    Said,
    Target,
)

ROLE_CAPABILITIES = {"observer": frozenset(), "approver": frozenset({"decide"}), "pair": frozenset({"say", "decide"})}

# PanCode's action classes (src/domains/safety/action-classifier.ts). A spoken yes
# answers these; every other class waits for a tap on a screen.
VOICE_APPROVABLE = frozenset({"read", "write", "execute", "dispatch"})

RELAYED_BLOCKS = frozenset({"response", "note"})


def voice_approvable(approval: Approval) -> bool:
    return approval.action_class in VOICE_APPROVABLE


def command(host: str | None, args: Sequence[str], pancode: str = "pancode") -> list[str]:
    if host is None:
        return [pancode, *args]
    # A non-interactive ssh shell skips the profile that puts PanCode's installer dir on PATH.
    remote = f'PATH="$HOME/.local/bin:$PATH" exec {shlex.join([pancode, *args])}'
    return ["ssh", "-T", "-o", "BatchMode=yes", host, remote]


async def list_sessions(host: str | None = None, pancode: str = "pancode") -> list[dict]:
    """Live PanCode sessions on a host, as `pancode session list --json` reports them."""
    proc = await asyncio.create_subprocess_exec(
        *command(host, ["session", "list", "--json"], pancode),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
    if proc.returncode != 0:
        raise LineError(err.decode().strip() or f"session list exited {proc.returncode}")
    return [s for s in json.loads(out)["sessions"] if s["state"] == "live"]


def _event(raw: dict) -> LineEvent | None:
    match raw.get("type"):
        case "block" if raw["block"]["kind"] in RELAYED_BLOCKS:
            block = raw["block"]
            return Said(text=block["text"], kind=block["kind"])
        case "status":
            return Phase(raw["status"]["phase"])
        case "approval.open":
            r = raw["request"]
            return ApprovalOpened(
                Approval(r["requestId"], r["tool"], r["actionClass"], r["reason"], tuple(r.get("consequence", ())))
            )
        case "approval.closed":
            return ApprovalClosed(raw["requestId"], raw["status"])
        case "bye":
            return Closed(raw["reason"])
    return None


class AttachLine:
    def __init__(self, target: Target, role: str = "pair", label: str = "panvoice", pancode: str = "pancode"):
        self.target = target
        self.role = role
        self._args = ["session", "attach", target.session_id, "--role", role, "--label", label, "--json"]
        self._pancode = pancode
        self._proc: asyncio.subprocess.Process | None = None
        self._events: asyncio.Queue[LineEvent] = asyncio.Queue()
        self._replies: dict[str, asyncio.Queue[dict]] = {"say": asyncio.Queue(), "approve": asyncio.Queue(), "deny": asyncio.Queue()}
        self._hello: asyncio.Future[dict] | None = None
        self._reader: asyncio.Task | None = None

    async def open(self) -> Manifest:
        self._proc = await asyncio.create_subprocess_exec(
            *command(self.target.host, self._args, self._pancode),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        self._hello = asyncio.get_running_loop().create_future()
        self._reader = asyncio.create_task(self._read())
        hello = await self._hello
        self.role = hello["role"]
        return Manifest(capabilities=ROLE_CAPABILITIES[self.role])

    async def say(self, text: str) -> str:
        return await self._send({"type": "say", "text": text})

    async def decide(self, request_id: str, allow: bool) -> str:
        return await self._send({"type": "approve" if allow else "deny", "requestId": request_id})

    async def events(self) -> AsyncIterator[LineEvent]:
        while True:
            event = await self._events.get()
            yield event
            if isinstance(event, Closed):
                return

    async def close(self) -> None:
        if self._proc is None or self._proc.returncode is not None:
            return
        try:
            self._proc.stdin.write(b'{"v":1,"type":"bye"}\n')
            await self._proc.stdin.drain()
            self._proc.stdin.close()
            await asyncio.wait_for(self._proc.wait(), 5)
        except (TimeoutError, ConnectionError):
            self._proc.kill()

    async def _send(self, cmd: dict) -> str:
        self._proc.stdin.write((json.dumps({"v": 1, **cmd}) + "\n").encode())
        await self._proc.stdin.drain()
        reply = await self._replies[cmd["type"]].get()
        if reply["type"] == "error":
            raise LineError(reply["message"])
        return reply["detail"]

    async def _read(self) -> None:
        async for line in self._proc.stdout:
            raw = json.loads(line)
            match raw.get("type"):
                case "hello":
                    self._hello.set_result(raw)
                case "ok" | "error" if raw.get("command") in self._replies:
                    self._replies[raw["command"]].put_nowait(raw)
                case "error" if not self._hello.done():
                    self._hello.set_exception(LineError(raw["message"]))
                case _:
                    if (event := _event(raw)) is not None:
                        self._events.put_nowait(event)
        reason = (await self._proc.stderr.read()).decode().strip() or "attach ended"
        if not self._hello.done():
            self._hello.set_exception(LineError(reason))
        self._events.put_nowait(Closed(reason))
