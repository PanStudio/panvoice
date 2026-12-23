"""The PanCode line, over PanCode's attach protocol (v2 with v1 fallback).

A PanCode terminal session admits attach clients after its operator runs
`/attach observe|approve|pair`; that word is the most this line can do.
`pancode session attach <id> --json --protocol 2` relays the protocol as NDJSON
on stdio, so a session on another machine is reached by running it over ssh.

Wire source: pancode src/domains/attach/protocol.ts (events and commands),
src/cli/session-attach.ts (stdio relay), src/interactive/attach-host.ts.
"""

import asyncio
import json
import logging
import os
import shlex
import shutil
import signal
from collections import deque
from collections.abc import AsyncIterator, Sequence
from contextlib import suppress
from pathlib import Path
from typing import Any
from uuid import uuid4

from panvoice.commands import sensitive
from panvoice.line import (
    COMMANDS,
    STDIO_LINE_LIMIT,
    Answer,
    Approval,
    ApprovalClosed,
    ApprovalOpened,
    Closed,
    LineError,
    LineEvent,
    Manifest,
    ManifestChanged,
    Option,
    Page,
    Phase,
    Question,
    QuestionClosed,
    QuestionOpened,
    RunEvent,
    Said,
    Talk,
    TalkDone,
    Target,
)

logger = logging.getLogger(__name__)

# What only the holder of a session's input control may send; each carries the grant the host gave that holder.
HOLDER_COMMANDS = frozenset({"say", "interrupt", "decide", "reply"})
_CONTROL_WAIT = 1.0  # seconds for a host whose manifest lists control.view to say who holds control; it follows hello at once
_SURFACES = {"tui": "The terminal", "gui": "The PanCode app", "acp": "Another app", "headless": "The headless run"}

# Seconds before a host that does not answer is given up on, ssh connection included. A side question runs a model.
_CLI_TIMEOUT, _START_TIMEOUT, _HELLO_TIMEOUT, _REPLY_TIMEOUT, _ASK_TIMEOUT = 20.0, 90.0, 20.0, 30.0, 180.0

ROLE_COMMANDS = {"observer": frozenset(), "approver": frozenset({"decide"}), "pair": frozenset({"say", "decide"})}

# The PanCode cards a spoken yes may answer, by tool and the class PanCode gives it. PanCode calls every shell command
# its patterns do not lift "execute", and the wire carries only a clipped, redacted preview of it with no folder, so
# commands.py cannot vouch for one. Its "read" cards ask for folders outside the project, and its "write" class also
# covers web posts and wider write access for a worker. All of those wait for a tap.
VOICE_TOOLS = {"write": "write", "edit": "write", "dispatch": "dispatch"}

RELAYED_BLOCKS = frozenset({"response", "note"})
_SELF_BIN_PARTS = (".local", "state", "pancode", "self-bin")


class SessionConflictError(LineError):
    """Raised when a host session request conflicts with a live session owner."""


def _is_pancode_self_bin(entry: str) -> bool:
    if not entry:
        return False
    norm = Path(os.path.normpath(os.path.expanduser(entry)))
    parts = norm.parts
    n = len(_SELF_BIN_PARTS)
    if any(parts[i : i + n] == _SELF_BIN_PARTS for i in range(len(parts) - n + 1)):
        return True
    if xdg_state := os.environ.get("XDG_STATE_HOME", "").strip():
        xdg_self_bin = Path(os.path.normpath(os.path.expanduser(xdg_state))) / "pancode" / "self-bin"
        if norm.is_relative_to(xdg_self_bin):
            return True
    return False


def sanitize_path(path_value: str) -> str:
    """Strip PanCode's ephemeral per-session self-bin shims from PATH while preserving other entries."""
    return os.pathsep.join(p for p in path_value.split(os.pathsep) if p and not _is_pancode_self_bin(p))


def find_pancode_bin(path_value: str | None = None) -> str | None:
    """Resolve pancode from PANVOICE_PANCODE, ~/.local/bin launcher, or sanitized PATH."""
    raw_path = os.environ.get("PATH", "") if path_value is None else path_value
    clean_path = sanitize_path(raw_path)
    if override := os.environ.get("PANVOICE_PANCODE", "").strip():
        return shutil.which(override, path=clean_path)
    local_bin = str(Path.home() / ".local" / "bin")
    local_norm = os.path.normpath(local_bin)
    rest = [p for p in clean_path.split(os.pathsep) if p and os.path.normpath(os.path.expanduser(p)) != local_norm]
    return shutil.which("pancode", path=os.pathsep.join([local_bin, *rest]))


def resolve_pancode_bin() -> str:
    if override := os.environ.get("PANVOICE_PANCODE", "").strip():
        return override
    return find_pancode_bin() or "pancode"


def _cli_error_info(out: bytes, err: bytes, code: int | None) -> tuple[str | None, str]:
    try:
        parsed = json.loads(out)
        if isinstance(parsed, dict) and isinstance(parsed.get("error"), dict):
            error = parsed["error"]
            slug = error.get("code") if isinstance(error.get("code"), str) else None
            msg = error.get("message") if isinstance(error.get("message"), str) else ""
            if msg:
                return slug, msg
    except ValueError:
        pass
    return None, err.decode().strip() or f"pancode exited {code}"


def command(host: str | None, args: Sequence[str], pancode: str = "pancode") -> list[str]:
    if host is None:
        return [resolve_pancode_bin() if pancode == "pancode" else pancode, *args]
    # A non-interactive ssh shell skips the profile that puts PanCode's installer dir on PATH.
    remote = f'PATH="$HOME/.local/bin:$PATH" exec {shlex.join([pancode, *args])}'
    return ["ssh", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", host, remote]


def _kill(proc: asyncio.subprocess.Process) -> None:
    """End a PanCode command and whatever it started; each runs in a process group of its own."""
    with suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGKILL)


async def _run_cli(host: str | None, args: Sequence[str], pancode: str, timeout: float) -> tuple[int | None, bytes, bytes]:
    proc = await asyncio.create_subprocess_exec(
        *command(host, args, pancode), stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, start_new_session=True
    )
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout)
    except TimeoutError as exc:
        raise LineError(f"PanCode on {host or 'this machine'} did not answer in {timeout:.0f} seconds") from exc
    finally:
        if proc.returncode is None:
            _kill(proc)
            await proc.wait()
    return proc.returncode, out, err


async def list_sessions(host: str | None = None, pancode: str = "pancode") -> list[dict]:
    """Live PanCode sessions on a host, as `pancode session list --json` reports them."""
    try:
        code, out, err = await _run_cli(host, ["session", "list", "--json"], pancode, _CLI_TIMEOUT)
    except FileNotFoundError:
        if host is None:
            return []  # no PanCode on this machine, so no PanCode sessions: a Claude Code or Codex only install
        raise
    if code != 0:
        raise LineError(err.decode().strip() or f"session list exited {code}")
    data = json.loads(out)
    state_dir = Path(data.get("stateDir") or (Path.home() / ".local" / "state" / "pancode"))
    live: list[dict] = []
    for item in data["sessions"]:
        if item.get("state") != "live":
            continue
        session = dict(item)
        if not isinstance(session.get("attachAvailable"), bool) and host is None:
            sock = state_dir / "live" / f"{session['id']}.attach.sock"
            session["attachAvailable"] = sock.is_socket()
        live.append(session)
    return live


async def _run_pancode_json(
    host: str | None,
    args: Sequence[str],
    pancode: str,
    label: str,
    timeout: float | None = None,
) -> dict[str, Any]:
    try:
        code, out, err = await _run_cli(host, args, pancode, timeout or _CLI_TIMEOUT)
    except FileNotFoundError as exc:
        raise LineError("PanCode CLI is not installed") from exc
    if code != 0:
        slug, message = _cli_error_info(out, err, code)
        if slug == "session_live":
            raise SessionConflictError(message)
        raise LineError(message)
    try:
        data = json.loads(out)
    except ValueError as exc:
        raise LineError(f"PanCode returned invalid JSON for {label}") from exc
    if not isinstance(data, dict):
        raise LineError(f"PanCode returned unexpected payload for {label}")
    return data


async def list_project_sessions(
    cwd: str,
    host: str | None = None,
    pancode: str = "pancode",
) -> dict[str, Any]:
    """Deduplicated live and saved PanCode sessions for one folder via the host CLI contract."""
    data = await _run_pancode_json(host, ["session", "list", "--cwd", cwd, "--include-saved", "--json"], pancode, "session list")
    raw_sessions = data.get("sessions") if isinstance(data.get("sessions"), list) else []
    sessions: list[dict[str, Any]] = []
    for item in raw_sessions:
        if not isinstance(item, dict) or not item.get("id"):
            continue
        is_live = bool(item.get("live", False))
        sessions.append(
            {
                "session_id": str(item["id"]),
                "title": str(item.get("name") or item.get("firstMessagePreview") or item["id"]),
                "updated_at": item.get("lastActivityAt") or item.get("updatedAt") or item.get("startedAt"),
                "cwd": str(item.get("cwd") or cwd),
                "live": is_live,
                "state": str(item.get("state") or ("live" if is_live else "saved")),
                "attach_available": bool(item.get("attachAvailable", False)),
                "resumable": not is_live,
            }
        )
    return {"sessions": sessions, "supported": True}


async def start_session(
    cwd: str,
    resume: str | None = None,
    request_id: str | None = None,
    host: str | None = None,
    pancode: str = "pancode",
) -> dict[str, Any]:
    """Start or resume a host-owned PanCode session through the narrow fixed CLI contract."""
    args = ["session", "start", "--cwd", cwd]
    if resume:
        args.extend(["--resume", resume])
    if request_id:
        args.extend(["--request-id", request_id])
    args.append("--json")
    data = await _run_pancode_json(host, args, pancode, "session start", _START_TIMEOUT)
    if data.get("ok") is not True or not isinstance(data.get("session"), dict):
        raise LineError("PanCode did not return a verified live session")
    session = data["session"]
    session_id = session.get("id")
    if not isinstance(session_id, str) or not session_id.strip():
        raise LineError("PanCode returned an empty session id")
    return {**session, "deduplicated": bool(data.get("deduplicated", False))}


def _manifest_from_wire(raw: dict[str, Any]) -> Manifest:
    if isinstance(wire := raw.get("manifest"), dict):
        cmds = {
            "decide" if name in ("approve", "deny") else name
            for name in wire.get("commands", ())
            if name in ("approve", "deny") or name in COMMANDS
        }
        return Manifest(commands=frozenset(cmds))
    return Manifest(commands=ROLE_COMMANDS.get(raw.get("role", ""), frozenset()))


def _parse_question(raw: dict[str, Any]) -> Question:
    return Question(
        question=str(raw["question"]),
        header=str(raw.get("header", "")),
        options=tuple(Option(str(o["label"]), str(o.get("description", ""))) for o in (raw.get("options") or ())),
        allow_free_text=bool(raw.get("allowFreeText", True)),
        multi_select=bool(raw.get("multiSelect", False)),
    )


def _needs_tap(request: dict[str, Any]) -> bool:
    tool, target = request["tool"], str(request.get("target") or "")
    if request.get("operatorOnly") or VOICE_TOOLS.get(tool) != request["actionClass"]:
        return True
    # An edit's target starts with its path; one that is missing, cut short or sensitive is for the screen.
    return tool != "dispatch" and (not target or "more characters" in target or sensitive(target))


def _event(raw: dict[str, Any]) -> LineEvent | None:
    match raw.get("type"):
        case "block" if raw["block"]["kind"] in RELAYED_BLOCKS and raw["block"]["text"].strip():
            return Said(text=raw["block"]["text"], kind=raw["block"]["kind"])
        case "status":
            return Phase(raw["status"]["phase"])
        case "approval.open":
            r = raw["request"]
            return ApprovalOpened(Approval(r["requestId"], r["tool"], r["actionClass"], r["reason"], tuple(r.get("consequence", ())), _needs_tap(r)))
        case "approval.closed":
            return ApprovalClosed(raw["requestId"], raw["status"])
        case "question.open":
            r = raw["request"]
            return QuestionOpened(r["requestId"], tuple(_parse_question(q) for q in r.get("questions", ())))
        case "question.closed":
            return QuestionClosed(raw["requestId"], raw["status"])
        case "event":
            return RunEvent(kind=raw["kind"], payload=dict(raw.get("payload") or {}))
        case "page":
            return Page(raw["pageId"], raw["text"], raw.get("urgency", "normal"), raw["expiresAt"] / 1000)
        case "bye":
            return Closed(raw["reason"])
    return None


class AttachLine:
    def __init__(self, target: Target, role: str = "pair", label: str = "panvoice", pancode: str = "pancode"):
        self.target = target
        self.role = role
        self._base_args = ["session", "attach", target.session_id, "--role", role, "--label", label, "--json"]
        self._pancode = pancode
        self._version = 2
        self._manifest = Manifest(commands=frozenset())
        self._proc: asyncio.subprocess.Process | None = None
        self._events: asyncio.Queue[LineEvent] = asyncio.Queue()
        # The host answers each kind of command in the order it was sent. A command given up on keeps its place, so
        # its late answer is not taken for the next one's.
        self._replies: dict[str, deque[asyncio.Future[dict[str, Any]]]] = {}
        self._talks: dict[str, Talk] = {}  # registered until their terminal talk.done or error
        self._hello: asyncio.Future[dict[str, Any]] | None = None
        self._reader: asyncio.Task[None] | None = None
        self._closed = False
        self.link_id = ""  # this attach in the host's control view; every attach is a link of its own
        self._control: dict[str, Any] | None = None  # the host's latest view of who holds input control
        self._control_seen = asyncio.Event()

    @property
    def manifest(self) -> Manifest:
        """What the host takes from this line now: its role's commands, less the holder's when it lacks control."""
        control = self._control
        if control is None or self._grant or not self._manifest.commands & HOLDER_COMMANDS:
            return self._manifest
        holder, take = control.get("holder"), f"/attach handover {self.link_id}"
        if holder is None:
            who, how = "Nobody", f"type /attach reclaim and then {take} in its terminal"
        else:
            who = _SURFACES.get(holder.get("surface", ""), "Another client")
            how = f"type {take} in that terminal" if holder.get("surface") == "tui" else f"hand it over there, or with {take}"
        return Manifest(
            self._manifest.commands - HOLDER_COMMANDS,
            who,
            f"{who} has control of this session, so from here you can only ask. To give it work or answer it from your phone, {how}.",
        )

    @property
    def _grant(self) -> str:
        return (self._control or {}).get("yourGrantId") or ""

    def _with_grant(self) -> dict[str, str]:
        return {"grantId": self._grant} if self._grant else {}

    async def pass_control(self, link_id: str) -> None:
        """Hand input control to another link of this session, if this line holds it and that link may take it.

        Waits for the host's answer: a line that leaves before then loses the handover, and nobody has control.
        """
        control = self._control or {}
        if (grant := self._grant) and link_id in control.get("transferTargets", ()):
            with suppress(TimeoutError):
                await asyncio.wait_for(self._send({"type": "control.handover", "targetLinkId": link_id, "grantId": grant}), _CONTROL_WAIT)

    async def _spawn_and_hello(self, args: Sequence[str]) -> dict[str, Any]:
        self._closed = False
        self._events = asyncio.Queue()
        self._replies = {name: deque() for name in ("say", "ask", "brief", "interrupt", "approve", "deny", "reply", "control.handover")}
        self._talks = {}
        self._control, self._control_seen = None, asyncio.Event()
        self._proc = await asyncio.create_subprocess_exec(
            *command(self.target.host, args, self._pancode),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
            limit=STDIO_LINE_LIMIT,
        )
        self._hello = asyncio.get_running_loop().create_future()
        self._reader = asyncio.create_task(self._read())
        try:
            return await asyncio.wait_for(self._hello, _HELLO_TIMEOUT)
        except TimeoutError as exc:
            _kill(self._proc)
            raise LineError(f"PanCode on {self.target.host or 'this machine'} did not answer in {_HELLO_TIMEOUT:.0f} seconds") from exc

    async def open(self) -> Manifest:
        try:
            hello = await self._spawn_and_hello([*self._base_args, "--protocol", "2"])
        except LineError as exc:
            if self._reader is not None:
                await self._reader
            if "--protocol" not in str(exc).lower():
                raise
            # Older pancode installs exit with a usage error on --protocol before sending hello.
            hello = await self._spawn_and_hello(self._base_args)

        self._version = int(hello.get("v", 1))
        self.role = hello["role"]
        self._manifest = _manifest_from_wire(hello)
        self.link_id = str(hello.get("linkId") or "")
        if self.link_id and "control.view" in (hello.get("manifest") or {}).get("commands", ()):
            with suppress(TimeoutError):
                await asyncio.wait_for(self._control_seen.wait(), _CONTROL_WAIT)
        return self.manifest

    def _require(self, command_name: str) -> None:
        manifest = self.manifest
        if command_name not in manifest.commands:
            if manifest.notice and command_name in HOLDER_COMMANDS:
                raise LineError(manifest.notice)
            raise LineError(f"role {self.role} cannot {command_name}")

    async def say(self, text: str) -> str:
        self._require("say")
        return (await self._send({"type": "say", "text": text, **self._with_grant()}))["detail"]

    async def talk(self, text: str, channel: str) -> Talk:
        self._require("talk")
        talk_id = uuid4().hex[:12]  # unique across lines and restarts, so the PWA keys a streamed reply by it
        talk = Talk(talk_id, lambda: self._write({"type": "talk.cancel", "id": talk_id}))
        self._talks[talk_id] = talk
        try:
            await self._write({"type": "talk", "id": talk_id, "text": text, "channel": channel, **self._with_grant()})
        except LineError:
            del self._talks[talk_id]
            raise
        return talk

    async def ask(self, question: str) -> str:
        self._require("ask")
        reply = await self._send({"type": "ask", "question": question})
        if reply.get("type") == "answer":
            status = reply.get("status")
            if status == "answered" or (status == "aborted" and reply.get("text")):
                return reply["text"]
            raise LineError(reply.get("reason") or f"ask {status}")
        raise LineError(reply.get("message", "unexpected ask response"))

    async def brief(self) -> str:
        self._require("brief")
        return (await self._send({"type": "brief"}))["text"]

    async def interrupt(self) -> str:
        self._require("interrupt")
        return (await self._send({"type": "interrupt", **self._with_grant()}))["detail"]

    async def decide(self, request_id: str, allow: bool) -> str:
        self._require("decide")
        return (await self._send({"type": "approve" if allow else "deny", "requestId": request_id, **self._with_grant()}))["detail"]

    async def reply(self, request_id: str, answers: tuple[Answer, ...]) -> str:
        self._require("reply")
        wire_answers = [
            {**({"options": list(a.options)} if a.options else {}), **({"text": a.text} if a.text else {})}
            for a in answers
        ]
        return (await self._send({"type": "reply", "requestId": request_id, "answers": wire_answers, **self._with_grant()}))["detail"]

    async def ack_page(self, page_id: str) -> None:
        self._require("page.ack")
        await self._write({"type": "page.ack", "pageId": page_id})  # PanCode sends no reply to an ack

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
            assert self._proc.stdin is not None
            # The host's owner cannot take control back from a live holder, so a line that leaves returns it.
            owner = next((link["linkId"] for link in (self._control or {}).get("links", ()) if link.get("isOwner")), "")
            with suppress(LineError):
                await self.pass_control(owner)
            self._proc.stdin.write((json.dumps({"v": self._version, "type": "bye"}) + "\n").encode())
            await self._proc.stdin.drain()
            self._proc.stdin.close()
            await asyncio.wait_for(self._proc.wait(), 5)
        except (TimeoutError, ConnectionError, BrokenPipeError):
            _kill(self._proc)
            await self._proc.wait()

    async def _write(self, cmd: dict[str, Any]) -> None:
        if self._closed or self._proc is None or self._proc.stdin is None or self._proc.returncode is not None:
            raise LineError("line is closed")
        self._proc.stdin.write((json.dumps({"v": self._version, **cmd}) + "\n").encode())
        await self._proc.stdin.drain()

    async def _send(self, cmd: dict[str, Any]) -> dict[str, Any]:
        waiting, answer = self._replies[cmd["type"]], asyncio.get_running_loop().create_future()
        waiting.append(answer)
        try:
            await self._write(cmd)
        except LineError:
            with suppress(ValueError):
                waiting.remove(answer)
            raise
        timeout = _ASK_TIMEOUT if cmd["type"] == "ask" else _REPLY_TIMEOUT
        try:
            reply = await asyncio.wait_for(answer, timeout)
        except TimeoutError as exc:
            raise LineError(f"PanCode did not answer in {timeout:.0f} seconds") from exc
        if reply.get("type") == "error":
            raise LineError(reply["message"])
        return reply

    def _answered(self, name: str, reply: dict[str, Any]) -> None:
        if (waiting := self._replies[name]) and not (answer := waiting.popleft()).done():
            answer.set_result(reply)

    def _take_control_view(self, view: dict[str, Any]) -> None:
        if self._control is not None and view["seq"] <= self._control["seq"]:
            return
        before, first = self.manifest, not self._control_seen.is_set()
        self._control = view
        self._control_seen.set()
        # open() returns what the first view allows; later views often change nothing a caller can do.
        if not first and self.manifest != before:
            self._events.put_nowait(ManifestChanged(self.manifest))

    async def _read(self) -> None:
        assert self._proc is not None and self._proc.stdout is not None and self._proc.stderr is not None
        assert self._hello is not None
        closed_sent, reason = False, ""
        try:
            async for line in self._proc.stdout:
                raw = json.loads(line)
                match raw.get("type"):
                    case "hello":
                        if not self._hello.done():
                            self._hello.set_result(raw)
                    case "role":
                        self.role = raw["role"]
                        self._manifest = _manifest_from_wire(raw)
                        self._events.put_nowait(ManifestChanged(self.manifest))
                    case "control":
                        self._take_control_view(raw["control"])
                    case "talk.delta" if raw.get("id") in self._talks:
                        self._talks[raw["id"]].feed(raw["text"])
                    case "talk.done" if raw.get("id") in self._talks:
                        done = TalkDone(raw.get("text", ""), raw.get("action", "answered"), raw.get("turnId") or "")
                        self._talks.pop(raw["id"]).finish(done)
                    case "error" if raw.get("id") in self._talks:
                        self._talks.pop(raw["id"]).finish(LineError(raw["message"]))
                    case "brief":
                        self._answered("brief", raw)
                    case "answer":
                        self._answered("ask", raw)
                    case "ok" | "error" if raw.get("command") in self._replies:
                        self._answered(raw["command"], raw)
                    case "error" if not self._hello.done():
                        self._hello.set_exception(LineError(raw["message"]))
                    case _:
                        if (event := _event(raw)) is not None:
                            if isinstance(event, Closed):
                                closed_sent = True
                            self._events.put_nowait(event)
        except Exception as exc:
            # A line this reader cannot take ends the attach with a Closed, so the hub attaches again; left
            # alone the reader would die and every command and event after it would wait forever.
            logger.exception("attach reader failed for session %s", self.target.session_id)
            _kill(self._proc)
            reason = f"attach reader failed: {exc}"
        reason = reason or (await self._proc.stderr.read()).decode().strip() or "attach ended"
        await self._proc.wait()
        self._closed = True
        if not self._hello.done():
            self._hello.set_exception(LineError(reason))
        for name, waiting in self._replies.items():
            while waiting:
                self._answered(name, {"type": "error", "message": reason})
        for talk in self._talks.values():
            talk.finish(LineError(reason))
        self._talks.clear()
        if not closed_sent:
            self._events.put_nowait(Closed(reason))
