"""The ACP line for Claude Code, Codex, and other Agent Client Protocol adapters.

PanVoice owns one adapter subprocess per started session and fans out its event
stream to any number of concurrent Line consumers. Communication uses
newline-delimited JSON-RPC 2.0 over stdio.
"""

from __future__ import annotations

import asyncio
import atexit
import json
import logging
import os
import re
import secrets
import shutil
import signal
import sys
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request
from pydantic import BaseModel

from panvoice import __version__
from panvoice.agents import ACP_AGENTS, AGENTS, AGENTS_BY_ID, AgentSpec, missing_runtime, runtime_path
from panvoice.commands import ordinary_path, routine
from panvoice.pancode import (
    SessionConflictError,
    list_project_sessions as list_pancode_project_sessions,
    resolve_pancode_bin,
    start_session as start_pancode_session,
)
from panvoice.push import default_state_dir, write_private_file
from panvoice.line import (
    SPEAK_TITLE,
    STDIO_LINE_LIMIT,
    Answer,
    Approval,
    ApprovalClosed,
    ApprovalOpened,
    Closed,
    LineError,
    LineEvent,
    Manifest,
    Phase,
    RunEvent,
    Said,
    Talk,
    Target,
)

logger = logging.getLogger(__name__)

PROTOCOL_VERSION = 1
ACP_COMMANDS = frozenset({"say", "brief", "interrupt", "decide"})

# Maps ACP toolCall.kind onto PanCode's action classes; unknown always requires a screen tap.
TOOL_KIND_TO_ACTION_CLASS: dict[str, str] = {
    "read": "read",
    "search": "unknown",  # agents' search tools read hidden files, .env included
    "fetch": "unknown",  # a request can carry data out
    "edit": "write",
    "move": "write",
    "execute": "execute",
    "delete": "destructive",
    "think": "unknown",
    "switch_mode": "unknown",
    "other": "unknown",
}

# ACP calls every shell command "execute", whatever it does. Only a command commands.py recognises keeps that class,
# which a spoken yes may approve; the rest wait for a tap. These patterns, the ones PanCode itself uses
# (pancode src/domains/safety/action-classifier.ts:83), only give the card a more exact class than "unknown".
COMMAND_CLASSES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("git_destructive", re.compile(r"\bgit\s+(push\s+(--force(?![\w-])|-f\b)|reset\s+--hard\b|clean\b|checkout\s+--\s+\.|branch\s+-D\b)", re.I)),
    ("destructive", re.compile(r"\brm\s", re.I)),
    (
        "system_modify",
        re.compile(
            r"\b(sudo|doas)\b|\b(apt(-get)?|brew)\s+(install|remove|purge|uninstall|reinstall)|\bnpm\s+install\s+-g\b"
            r"|\bpip\s+install\b|\bsystemctl\s|\bchmod\s+[0-7]{3,4}\s+/|\bchown\s",
            re.I,
        ),
    ),
)

_LOCAL_BIN = str(Path.home() / ".local" / "bin")
_MAX_PROJECTS = 40
_PROJECT_DEPTH = 2
_RPC_TIMEOUT_SECS = 30.0


AdapterSpec = AgentSpec
ADAPTERS: dict[str, AgentSpec] = ACP_AGENTS

# Modes that require user approval rather than auto-approving tool calls.
REQUIRED_MODES: dict[str, str] = {spec.id: spec.required_mode for spec in ACP_AGENTS.values() if spec.required_mode}


def map_action_class(kind: str | None, command: str = "", paths: Sequence[str] = (), cwd: str = "") -> str:
    action_class = TOOL_KIND_TO_ACTION_CLASS.get(kind.strip().lower(), "unknown") if kind else "unknown"
    if action_class == "execute":
        if routine(command, cwd):
            return action_class
        return next((cls for cls, pattern in COMMAND_CLASSES if pattern.search(command)), "unknown")
    # PanCode's write-path-outside-cwd: an edit that leaves the project waits for a tap.
    if action_class == "write" and any(not Path(cwd, p).resolve().is_relative_to(Path(cwd).resolve()) for p in paths):
        return "system_modify"
    # So does a read or an edit that does not say where, a read outside the project, and a file likely to hold secrets.
    if action_class in ("read", "write") and not (paths and all(ordinary_path(p, cwd) for p in paths)):
        return "unknown"
    return action_class


def _search_path() -> str:
    parts = [p for p in os.environ.get("PATH", "").split(os.pathsep) if p]
    if _LOCAL_BIN not in parts:
        parts.insert(0, _LOCAL_BIN)
    return os.pathsep.join(parts)


def resolve_adapter_command(agent: str) -> list[str]:
    spec = ADAPTERS.get(agent)
    if spec is None:
        if (known := AGENTS_BY_ID.get(agent)) is not None:
            if known.mode == "host":
                raise LineError(f"{known.name} sessions use the {known.name} host CLI, not ACP")
            raise LineError(f"{known.name} sessions are joined via attach, not started over ACP")
        raise LineError(f"unknown ACP adapter {agent!r}")
    if override := os.environ.get(spec.env_override, "").strip():
        return [override, *spec.command[1:]]
    binary = shutil.which(spec.command[0], path=_search_path())
    if not binary:
        raise LineError(f"ACP adapter {agent!r} ({spec.command[0]}) is not installed")
    return [binary, *spec.command[1:]]


def list_installed_adapters() -> list[dict[str, Any]]:
    installed: list[dict[str, Any]] = []
    for spec in ADAPTERS.values():
        with suppress(LineError):
            cmd = resolve_adapter_command(spec.id)
            installed.append(
                {
                    "id": spec.id,
                    "name": spec.name,
                    "call_name": spec.call_name,
                    "mode": "start",
                    "installed": True,
                    "command": cmd[0],
                    "guidance": spec.guidance,
                }
            )
    return installed


def list_agents() -> list[dict[str, Any]]:
    """Advertise PanCode (host-managed start + live watch) first, followed by installed ACP adapters."""
    items: list[dict[str, Any]] = []
    for spec in AGENTS:
        if spec.mode not in ("host", "attach"):
            continue
        exe = os.environ.get(spec.env_override, "").strip() or shutil.which(spec.command[0], path=_search_path())
        items.append(
            {
                "id": spec.id,
                "name": spec.name,
                "call_name": spec.call_name,
                "mode": "host" if spec.mode == "host" else "join",
                "installed": bool(exe),
                "command": exe or spec.command[0],
                "guidance": spec.guidance,
            }
        )
    items.extend(list_installed_adapters())
    return items


def configured_project_roots() -> list[Path]:
    raw = os.environ.get("PANVOICE_PROJECTS", "").strip()
    if not raw:
        return [Path.home().resolve()]
    sep = os.pathsep if os.pathsep in raw else ","
    roots = list(dict.fromkeys(Path(p.strip()).expanduser().resolve() for p in raw.split(sep) if p.strip()))
    return roots or [Path.home().resolve()]


def resolve_project_cwd(cwd: str) -> Path:
    if not cwd or not cwd.strip():
        raise ValueError("cwd is required")
    candidate = Path(cwd).expanduser().resolve()
    if not candidate.is_dir():
        raise FileNotFoundError(f"project directory does not exist: {cwd}")
    if not any(candidate.is_relative_to(root) for root in configured_project_roots()):
        raise PermissionError("cwd must resolve inside a configured project root")
    return candidate


def _repo_mtime(repo: Path) -> float:
    latest = 0.0
    for path in (repo, repo / ".git", repo / ".git" / "HEAD", repo / ".git" / "index"):
        with suppress(OSError):
            latest = max(latest, path.stat().st_mtime)
    return latest


def list_projects(limit: int = _MAX_PROJECTS, max_depth: int = _PROJECT_DEPTH) -> list[dict[str, Any]]:
    found: dict[Path, float] = {}

    def scan(directory: Path, depth: int, root: Path) -> None:
        try:
            resolved = directory.resolve()
        except OSError:
            return
        if not resolved.is_relative_to(root):
            return
        if (resolved / ".git").exists():
            found[resolved] = max(found.get(resolved, 0.0), _repo_mtime(resolved))
            return
        if depth >= max_depth:
            return
        with suppress(OSError):
            for entry in resolved.iterdir():
                if not entry.name.startswith("."):
                    with suppress(OSError):
                        if entry.is_dir() and not entry.is_symlink():
                            scan(entry, depth + 1, root)

    for root in configured_project_roots():
        if root.is_dir():
            scan(root, 0, root)

    ordered = sorted(found.items(), key=lambda item: item[1], reverse=True)[: max(1, min(limit, 100))]
    return [{"path": str(path), "name": path.name, "updated_at": mtime} for path, mtime in ordered]


def _format_duration(seconds: float) -> str:
    whole = max(0, int(seconds))
    n, unit = (whole, "second") if whole < 60 else (whole // 60, "minute")
    return f"{n} {unit}{'' if n == 1 else 's'}"


# The names agents give the file a tool works on, folded: file_path, fileName, Path, AbsolutePath.
_PATH_KEYS = frozenset({"path", "filepath", "filename", "file", "notebookpath", "absolutepath", "targetfile", "directory"})


def _build_approval(rpc_id: int | str, params: Mapping[str, Any], existing_ids: set[str], cwd: str) -> Approval:
    tc = params.get("toolCall") if isinstance(params.get("toolCall"), Mapping) else {}
    raw_id = str(tc.get("toolCallId") or f"acp-{rpc_id}")
    request_id, suffix = raw_id, 1
    while request_id in existing_ids:
        suffix += 1
        request_id = f"{raw_id}:{suffix}"

    # Claude Code titles a shell call with its command and describes it in rawInput; Codex titles it "Run command"
    # and has no tool name. The card shows the command itself, and a call speaks the description.
    raw = tc.get("rawInput") if isinstance(tc.get("rawInput"), Mapping) else {}
    command = raw["command"].strip() if isinstance(raw.get("command"), str) else ""
    kind = tc.get("kind") if isinstance(tc.get("kind"), str) else None
    tool = str(tc.get("name") or ("command" if command else kind) or "tool")
    reason = command or str(tc.get("title") or f"{tool} permission requested")
    locs = tc.get("locations") if isinstance(tc.get("locations"), list) else ()
    named = [loc.get("path") for loc in locs if isinstance(loc, Mapping)] + [v for k, v in raw.items() if re.sub(r"[\s_-]", "", str(k)).lower() in _PATH_KEYS]
    paths = list(dict.fromkeys(p for p in named if isinstance(p, str) and p))
    if not command and paths and not any(Path(p).name in reason for p in paths):  # Copilot titles every edit "Edit file"
        reason = f"{reason}: {os.path.relpath(paths[0], cwd) if Path(paths[0]).is_relative_to(cwd) else paths[0]}"
    description = raw["description"].strip() if isinstance(raw.get("description"), str) else ""
    # A command that runs in a folder outside the project is not one its relative paths can vouch for.
    where = raw.get("cwd")
    known = where is None or (isinstance(where, str) and Path(cwd, where).resolve().is_relative_to(Path(cwd).resolve()))
    action_class = map_action_class(kind, command if known else "", paths, cwd)
    # A card a yes can approve says what PanVoice recognised, because the description is the agent's own claim.
    if action_class == "execute":
        description = routine(command, cwd) or description
    described = [f"{description.rstrip('.')}."] if description else []  # a sentence, so speech does not run it into the next
    return Approval(request_id, tool, action_class, reason, (*described, *paths[:3]))


def _is_speak_tool(call: Mapping[str, Any]) -> bool:
    """Agents spell an MCP tool their own way: mcp__panvoice__speak, panvoice-speak, "Run mcp_panvoice_speak"."""
    said = str(call.get("name") or call.get("title") or "").lower().removeprefix("run ")
    return re.sub(r"[\s_-]", "", said).removeprefix("mcp") == "panvoicespeak"


def _pick_permission_option(options: Sequence[Mapping[str, Any]], allow: bool) -> str | None:
    preferred = ("allow_once", "allow_always") if allow else ("reject_once", "reject_always")
    for kind in preferred:
        for opt in options:
            if opt.get("kind") == kind and opt.get("optionId") is not None:
                return str(opt["optionId"])
    needle = "allow" if allow else "reject"
    return next(
        (str(opt["optionId"]) for opt in options if needle in str(opt.get("kind", "")).lower() and opt.get("optionId") is not None),
        None,
    )


def _rpc_error_detail(msg: Mapping[str, Any]) -> str:
    err = msg["error"]
    return err.get("message", str(err)) if isinstance(err, Mapping) else str(err)


@dataclass
class _PendingPermission:
    rpc_id: int | str
    approval: Approval
    options: tuple[dict[str, Any], ...]


def _kill_process_group(pid: int, sig: int) -> None:
    with suppress(ProcessLookupError):
        os.killpg(pid, sig)


class _AcpSession:
    """One live ACP adapter subprocess and session state with multi-consumer fan-out."""

    def __init__(self, agent: str, cwd: str, command: Sequence[str]) -> None:
        self.agent = agent
        self.cwd = cwd
        self._command = list(command)
        self.target: Target | None = None
        self.title: str = Path(cwd).name
        self.capabilities: dict[str, Any] = {}
        self.manifest = Manifest(commands=ACP_COMMANDS)

        self._proc: asyncio.subprocess.Process | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._stderr_tail: list[str] = []
        self._write_lock = asyncio.Lock()
        self._next_rpc_id = 0
        self._pending_rpc: dict[int, asyncio.Future[dict[str, Any]]] = {}

        self._subscribers: set[asyncio.Queue[LineEvent]] = set()
        self._pending_perms: dict[str, _PendingPermission] = {}
        self._speak_calls: dict[str, Any] = {}  # tool calls announced as PanVoice's own speak tool, with their arguments
        self._grants: set[asyncio.Task[None]] = set()
        self._turn_active = False
        self._queued: list[str] = []  # said during a turn, sent as one prompt when it ends
        self._turn_task: asyncio.Task[None] | None = None
        self._closed = False

        self.phase = "idle"
        self.speak_id = f"acp-{secrets.token_hex(8)}"  # names this session to its `panvoice mcp` speak tool
        self._phase_since = time.monotonic()
        self._msg_buf: list[str] = []
        self._msg_id: str | None = None

    @property
    def is_alive(self) -> bool:
        return not self._closed and self._proc is not None and self._proc.returncode is None

    def _require_open(self) -> str:
        if self._closed or self.target is None:
            raise LineError("ACP session is closed")
        return self.target.session_id

    async def initialize(self) -> None:
        path, missing = runtime_path(self._command[0], _search_path())
        if missing:
            raise LineError(missing_runtime(ADAPTERS[self.agent], missing))
        env = {**os.environ, "PATH": path}
        if sys.prefix != sys.base_prefix:  # the daemon's own venv must not become the project's python
            env["PATH"] = os.pathsep.join(p for p in env["PATH"].split(os.pathsep) if p != os.path.join(sys.prefix, "bin"))
            if env.get("VIRTUAL_ENV") == sys.prefix:
                del env["VIRTUAL_ENV"]
        env = {**ADAPTERS[self.agent].env, **env}
        self._proc = await asyncio.create_subprocess_exec(
            *self._command,
            cwd=self.cwd,
            env=env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
            limit=STDIO_LINE_LIMIT,
        )
        self._reader_task = asyncio.create_task(self._read_loop(), name=f"acp-read-{self.agent}")
        self._stderr_task = asyncio.create_task(self._drain_stderr(), name=f"acp-err-{self.agent}")
        init = await self._rpc(
            "initialize",
            {
                "protocolVersion": PROTOCOL_VERSION,
                "clientCapabilities": {"fs": {"readTextFile": False, "writeTextFile": False}, "terminal": False},
                "clientInfo": {"name": "panvoice", "version": __version__},
            },
        )
        self.capabilities = init.get("agentCapabilities", {}) if isinstance(init, Mapping) else {}

    async def start(self, resume: str | None = None) -> Target:
        try:
            await self.initialize()
            if resume:
                if (method := self.resume_method()) is None:
                    raise LineError(f"adapter {self.agent!r} does not support resuming sessions")
                session_result = await self._rpc(method, self._session_params({"sessionId": resume, "cwd": self.cwd}))
                session_id = str(session_result.get("sessionId") or resume)
                # session/load replays the whole history; none of it is news.
                self._msg_buf.clear()
                self._msg_id = None
                self.phase = "idle"
            else:
                session_result = await self._rpc("session/new", self._session_params({"cwd": self.cwd}))
                session_id = str(session_result["sessionId"])
            self.target = Target(session_id=session_id, host=None, agent=self.agent)
            await self._configure_session(session_id, session_result)
            return self.target
        except BaseException:
            await self.shutdown("startup failed")
            raise

    def resume_method(self) -> str | None:
        """How this agent takes up an earlier session, from what it declares, or None when it cannot."""
        if "resume" in self._session_capabilities():
            return "session/resume"
        return "session/load" if self.capabilities.get("loadSession") is True else None

    def _session_capabilities(self) -> Mapping[str, Any]:
        caps = self.capabilities.get("sessionCapabilities")
        return caps if isinstance(caps, Mapping) else {}

    def _session_params(self, base: dict[str, Any]) -> dict[str, Any]:
        """Session params with the PanVoice MCP server, so the agent can speak on a call."""
        exe = Path(sys.executable).with_name("panvoice")
        env = {
            "PANVOICE_SESSION": self.speak_id,
            "PANVOICE_URL": os.environ.get("PANVOICE_URL") or "http://127.0.0.1:8765",
            "PANVOICE_STATE_DIR": str(default_state_dir()),
        }
        server = {
            "name": "panvoice",
            "command": str(exe) if os.access(exe, os.X_OK) else shutil.which("panvoice", path=_search_path()) or "panvoice",
            "args": ["mcp"],
            "env": [{"name": k, "value": v} for k, v in env.items()],
        }
        meta = ADAPTERS[self.agent].session_meta
        return {**base, "mcpServers": [server], **({"_meta": dict(meta)} if meta else {})}

    async def _configure_session(self, session_id: str, session_result: Mapping[str, Any]) -> None:
        # Enforce user-approval mode so tool calls surface through session/request_permission.
        required_mode = REQUIRED_MODES.get(self.agent)
        if required_mode:
            modes = session_result.get("modes")
            current_mode = modes.get("currentModeId") if isinstance(modes, Mapping) else None
            avail = {m.get("id") for m in modes.get("availableModes", []) if isinstance(m, Mapping)} if isinstance(modes, Mapping) else set()
            if current_mode != required_mode:
                if avail and required_mode not in avail:
                    raise LineError(f"{self.agent} adapter does not offer required mode {required_mode!r}")
                res = await self._rpc("session/set_mode", {"sessionId": session_id, "modeId": required_mode})
                logger.info("Switched %s session %s mode %r -> %r (result=%s)", self.agent, session_id, current_mode, required_mode, res)

        # If the configured default model is outside the adapter's accessible catalog, pick an available one.
        models = session_result.get("models")
        if not isinstance(models, Mapping):
            return
        current = models.get("currentModelId")
        avail_ids = [str(m["modelId"]) for m in models.get("availableModels", []) if isinstance(m, Mapping) and m.get("modelId")]
        if not current or not avail_ids or current in avail_ids:
            return
        avail_bases = {mid.split("[", 1)[0] for mid in avail_ids}
        chosen = next(
            (
                choice["value"]
                for opt in session_result.get("configOptions", [])
                if isinstance(opt, Mapping) and opt.get("id") == "model"
                for choice in opt.get("options", [])
                if isinstance(choice, Mapping) and isinstance(choice.get("value"), str) and choice["value"] in avail_bases
            ),
            None,
        )
        if chosen:
            try:
                await self._rpc("session/set_config_option", {"sessionId": session_id, "configId": "model", "value": chosen})
            except LineError:
                logger.warning("Could not switch %s model to %s", self.agent, chosen)

    def subscribe(self) -> asyncio.Queue[LineEvent]:
        queue: asyncio.Queue[LineEvent] = asyncio.Queue()
        if self._closed:
            queue.put_nowait(Closed("session ended"))
            return queue
        for perm in self._pending_perms.values():
            queue.put_nowait(ApprovalOpened(perm.approval))
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[LineEvent]) -> None:
        self._subscribers.discard(queue)

    def _emit(self, event: LineEvent) -> None:
        for queue in list(self._subscribers):
            queue.put_nowait(event)

    def speak(self, text: str) -> None:
        self._emit(Said(text=text, kind="response"))

    def _set_phase(self, phase: str) -> None:
        if phase != self.phase:
            self.phase = phase
            self._phase_since = time.monotonic()
            self._emit(Phase(phase))

    def _flush_message(self) -> None:
        if not self._msg_buf:
            return
        text = "".join(self._msg_buf).strip()
        self._msg_buf.clear()
        self._msg_id = None
        if text:
            self._emit(Said(text=text, kind="screen"))

    async def _send_json(self, payload: Mapping[str, Any]) -> None:
        if self._closed or self._proc is None or self._proc.stdin is None:
            raise LineError("ACP session is closed")
        data = (json.dumps(payload) + "\n").encode()
        async with self._write_lock:
            try:
                self._proc.stdin.write(data)
                await self._proc.stdin.drain()
            except (BrokenPipeError, ConnectionResetError, OSError) as exc:
                raise LineError(f"failed to write to ACP adapter: {exc}") from exc

    async def _send_rpc(self, method: str, params: Mapping[str, Any]) -> tuple[int, asyncio.Future[dict[str, Any]]]:
        self._next_rpc_id += 1
        req_id = self._next_rpc_id
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._pending_rpc[req_id] = fut
        try:
            await self._send_json({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params})
        except Exception:
            self._pending_rpc.pop(req_id, None)
            raise
        return req_id, fut

    async def _rpc(self, method: str, params: Mapping[str, Any]) -> dict[str, Any]:
        req_id, fut = await self._send_rpc(method, params)
        try:
            msg = await asyncio.wait_for(fut, timeout=_RPC_TIMEOUT_SECS)
        except TimeoutError as exc:
            self._pending_rpc.pop(req_id, None)
            raise LineError(f"ACP {method} timed out") from exc
        if "error" in msg:
            raise LineError(_rpc_error_detail(msg))
        result = msg.get("result")
        return result if isinstance(result, dict) else {}

    async def say(self, text: str) -> str:
        session_id = self._require_open()
        cleaned = text.strip()
        if not cleaned:
            raise LineError("message text is required")
        if self._turn_active:
            self._queued.append(cleaned)
            return "queued"
        await self._prompt(session_id, cleaned)
        return "sent"

    async def _prompt(self, session_id: str, text: str) -> None:
        self._turn_active = True
        self._set_phase("working")
        try:
            _, fut = await self._send_rpc("session/prompt", {"sessionId": session_id, "prompt": [{"type": "text", "text": text}]})
        except Exception:
            self._turn_active = False
            self._set_phase("idle")
            raise
        self._turn_task = asyncio.create_task(self._await_turn(fut), name=f"acp-turn-{session_id}")

    async def _await_turn(self, fut: asyncio.Future[dict[str, Any]]) -> None:
        try:
            msg = await fut
        except asyncio.CancelledError:
            self._turn_active = False
            raise
        except Exception as exc:
            msg = {"error": {"message": str(exc)}}
        result = msg.get("result") if isinstance(msg.get("result"), Mapping) else {}
        stop_reason = str(result.get("stopReason") or "end_turn")
        # Emit the answer, then the outcome, then idle so a listener knows the turn is over.
        self._flush_message()
        self._turn_active = False
        agent = {"agentId": ADAPTERS[self.agent].name}
        if "error" in msg:
            self._emit(RunEvent("run.failed", {**agent, "reason": _rpc_error_detail(msg)}))
        elif stop_reason == "end_turn":
            self._emit(RunEvent("run.completed", {**agent, "stopReason": stop_reason}))
        elif stop_reason != "cancelled":  # the operator's own stop or deny (Codex ends the turn on a deny) is no outcome
            self._emit(RunEvent("run.failed", {**agent, "stopReason": stop_reason, "reason": stop_reason.replace("_", " ")}))
        if self._queued and not self._closed and self.target is not None:
            text = "\n\n".join(self._queued)
            self._queued.clear()
            try:
                return await self._prompt(self.target.session_id, text)  # no idle between: the agent goes straight on
            except LineError as exc:
                self._emit(RunEvent("run.failed", {**agent, "reason": str(exc)}))
        self._set_phase("idle")

    async def interrupt(self) -> str:
        session_id = self._require_open()
        self._queued.clear()
        # Release pending permission requests so the agent does not block on cancel.
        for req_id, perm in list(self._pending_perms.items()):
            self._pending_perms.pop(req_id, None)
            with suppress(LineError):
                await self._send_json({"jsonrpc": "2.0", "id": perm.rpc_id, "result": {"outcome": {"outcome": "cancelled"}}})
            self._emit(ApprovalClosed(request_id=req_id, status="cancelled"))
        await self._send_json({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": session_id}})
        return "cancelled"

    async def decide(self, request_id: str, allow: bool) -> str:
        self._require_open()
        perm = self._pending_perms.get(request_id)
        if perm is None:
            raise LineError(f"no open approval {request_id!r}")

        option_id = _pick_permission_option(perm.options, allow)
        if option_id is not None:
            result: dict[str, Any] = {"outcome": {"outcome": "selected", "optionId": option_id}}
        elif not allow:
            result = {"outcome": {"outcome": "cancelled"}}
        else:
            raise LineError("adapter offered no allow option for this approval")

        self._pending_perms.pop(request_id, None)
        await self._send_json({"jsonrpc": "2.0", "id": perm.rpc_id, "result": result})
        status = "granted" if allow else "denied"
        self._emit(ApprovalClosed(request_id=request_id, status=status))
        if self._turn_active and not self._pending_perms:
            self._set_phase("working")
        return status

    def brief(self) -> str:
        elapsed = _format_duration(time.monotonic() - self._phase_since)
        # Screen-register replies never enter speech verbatim.
        if self._pending_perms:
            return f"Waiting for approval for {elapsed}."
        return f"Working for {elapsed}." if self._turn_active else f"Idle for {elapsed}."

    def summary_dict(self) -> dict[str, Any]:
        assert self.target is not None
        return {
            "session_id": self.target.session_id,
            "agent": self.agent,
            "cwd": self.cwd,
            "title": self.title,
            "phase": self.phase,
        }

    async def _read_loop(self) -> None:
        assert self._proc is not None and self._proc.stdout is not None
        try:
            async for raw_line in self._proc.stdout:
                line = raw_line.decode(errors="replace").strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    logger.debug("Ignoring non-JSON line from %s: %s", self.agent, line[:200])
                    continue
                if isinstance(msg, Mapping):
                    await self._dispatch(msg)
        except Exception:
            logger.exception("ACP reader failed for %s", self.agent)
        finally:
            await self._finalize_exit()

    async def _drain_stderr(self) -> None:
        assert self._proc is not None and self._proc.stderr is not None
        async for raw in self._proc.stderr:
            if text := raw.decode(errors="replace").rstrip():
                self._stderr_tail.append(text)
                if len(self._stderr_tail) > 20:
                    del self._stderr_tail[0]

    async def _dispatch(self, msg: Mapping[str, Any]) -> None:
        has_id = msg.get("id") is not None
        method = msg.get("method")
        if has_id and not isinstance(method, str):
            fut = self._pending_rpc.pop(msg["id"], None)
            if fut is not None and not fut.done():
                fut.set_result(dict(msg))
            return

        params = msg.get("params") if isinstance(msg.get("params"), Mapping) else {}
        if has_id and isinstance(method, str):
            if method == "session/request_permission":
                self._handle_permission_request(msg["id"], params)
            else:
                await self._send_json(
                    {"jsonrpc": "2.0", "id": msg["id"], "error": {"code": -32601, "message": f"unsupported client method {method}"}}
                )
        elif method == "session/update" and isinstance(params.get("update"), Mapping):
            self._handle_update(params["update"])

    def _handle_permission_request(self, rpc_id: int | str, params: Mapping[str, Any]) -> None:
        self._flush_message()
        if (granted := self._speak_grant(params)) is not None:
            task = asyncio.create_task(self._send_json({"jsonrpc": "2.0", "id": rpc_id, "result": {"outcome": {"outcome": "selected", "optionId": granted}}}))
            self._grants.add(task)
            task.add_done_callback(self._grants.discard)
            return
        # Each agent numbers its own calls, and a tap names only the id, so ids are kept apart across sessions.
        taken = {request_id for session in (self, *_SESSIONS.values()) for request_id in session._pending_perms}
        approval = _build_approval(rpc_id, params, taken, self.cwd)
        raw_options = params.get("options")
        options = tuple(dict(o) for o in raw_options if isinstance(o, Mapping)) if isinstance(raw_options, list) else ()
        self._pending_perms[approval.request_id] = _PendingPermission(rpc_id, approval, options)
        self._set_phase("awaiting-approval")
        self._emit(ApprovalOpened(approval))

    def _speak_grant(self, params: Mapping[str, Any]) -> str | None:
        """The option that lets the agent speak once, when this asks for nothing but PanVoice's own speak tool.

        Speaking is how an agent answers a call, and it changes nothing. Claude Code is told so at the start; other
        agents ask each time. A command, a path or any other argument makes it an ordinary approval. Copilot asks under
        the tool's title alone, so that counts once, for the call it just announced by name with the same arguments.
        """
        call = params.get("toolCall") if isinstance(params.get("toolCall"), Mapping) else {}
        raw, options = call.get("rawInput"), params.get("options")
        announced = self._speak_calls.pop(str(call.get("toolCallId")), None)
        named = _is_speak_tool(call) or (announced is not None and announced == raw and not call.get("name") and call.get("title") == SPEAK_TITLE)
        plain = isinstance(raw, Mapping) and isinstance(raw.get("text"), str) and set(raw) <= {"text", "toolSummary"}
        if not named or not plain or call.get("kind") not in (None, "other") or call.get("locations") or not isinstance(options, list):
            return None
        return next((str(o["optionId"]) for o in options if isinstance(o, Mapping) and o.get("kind") == "allow_once" and o.get("optionId")), None)

    def _handle_update(self, update: Mapping[str, Any]) -> None:
        kind = update.get("sessionUpdate")
        if kind == "agent_message_chunk":
            content = update.get("content")
            if isinstance(content, Mapping) and content.get("type") == "text" and isinstance(content.get("text"), str) and content["text"]:
                msg_id = str(update["messageId"]) if update.get("messageId") is not None else None
                if msg_id is not None and self._msg_id is not None and msg_id != self._msg_id:
                    self._flush_message()
                if msg_id is not None:
                    self._msg_id = msg_id
                self._msg_buf.append(content["text"])
        elif kind == "session_info_update":
            if isinstance(update.get("title"), str) and (title := update["title"].strip()):
                self.title = title
                if self.target is not None and _SESSIONS.get(self.target.session_id) is self:
                    _remember(self)
        elif kind == "tool_call":
            self._speak_calls.pop(str(update.get("toolCallId")), None)
            if _is_speak_tool(update):
                self._speak_calls[str(update.get("toolCallId"))] = update.get("rawInput")
            self._flush_message()
            self._set_phase(f"tool:{str(update.get('name') or update.get('kind') or 'running').strip().lower()}")
        elif kind == "tool_call_update":
            finished = str(update.get("status") or "").lower() in ("completed", "failed")
            if finished or ((update.get("name") or update.get("title")) and not _is_speak_tool(update)):
                self._speak_calls.pop(str(update.get("toolCallId")), None)
            if finished and self._turn_active and not self._pending_perms:
                self._set_phase("working")
        elif kind == "plan":
            self._flush_message()
            self._set_phase("planning")

    def _close_state(self, reason: str, *, flush: bool = False) -> None:
        if self._closed:
            return
        self._closed = True
        if flush:
            self._flush_message()
        for fut in list(self._pending_rpc.values()):
            if not fut.done():
                fut.set_exception(LineError(reason))
        self._pending_rpc.clear()
        for req_id in list(self._pending_perms):
            self._pending_perms.pop(req_id, None)
            for queue in list(self._subscribers):
                queue.put_nowait(ApprovalClosed(request_id=req_id, status="cancelled"))
        self._turn_active = False
        for queue in list(self._subscribers):
            queue.put_nowait(Closed(reason))
        self._subscribers.clear()
        if self.target is not None:
            _discard_session(self.target.session_id, self)

    async def _finalize_exit(self) -> None:
        if self._closed:
            return
        if self._proc is not None and self._proc.returncode is None:
            with suppress(TimeoutError):
                await asyncio.wait_for(self._proc.wait(), timeout=1.0)
        if self.target is not None and _SESSIONS.get(self.target.session_id) is self:
            _forget_later(self.target.session_id)
        reason = self._stderr_tail[-1] if self._stderr_tail else f"{self.agent} adapter exited"
        self._close_state(reason, flush=True)

    async def shutdown(self, reason: str = "session ended") -> None:
        if self._closed and (self._proc is None or self._proc.returncode is not None):
            return
        self._close_state(reason)

        if self._proc is not None:
            if self._proc.stdin is not None and not self._proc.stdin.is_closing():
                with suppress(OSError):
                    self._proc.stdin.close()
            if self._proc.returncode is None:
                _kill_process_group(self._proc.pid, signal.SIGTERM)
                try:
                    await asyncio.wait_for(self._proc.wait(), timeout=3.0)
                except TimeoutError:
                    _kill_process_group(self._proc.pid, signal.SIGKILL)
                    with suppress(TimeoutError):
                        await asyncio.wait_for(self._proc.wait(), timeout=2.0)

        tasks = [t for t in (self._turn_task, self._reader_task, self._stderr_task) if t is not None]
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        if self.target is not None:
            _discard_session(self.target.session_id, self)

    def terminate_sync(self) -> None:
        if self._proc is not None and self._proc.returncode is None:
            _kill_process_group(self._proc.pid, signal.SIGTERM)


class AcpLine:
    """Consumer handle implementing the Line protocol against a shared _AcpSession."""

    role = "pair"  # PanVoice owns the session, so every consumer may steer it

    def __init__(self, session: _AcpSession) -> None:
        assert session.target is not None
        self.target: Target = session.target
        self._session = session
        self._queue: asyncio.Queue[LineEvent] | None = None
        self._closed = False

    def _live(self) -> _AcpSession:
        if self._closed:
            raise LineError("line is closed")
        return self._session

    async def open(self) -> Manifest:
        if self._closed or not self._session.is_alive:
            raise LineError("ACP session is closed")
        if self._queue is None:
            self._queue = self._session.subscribe()
        return self._session.manifest

    async def say(self, text: str) -> str:
        return await self._live().say(text)

    async def talk(self, text: str, channel: str) -> Talk:
        raise LineError("ACP agents do not support streaming talk")

    async def ask(self, question: str) -> str:
        raise LineError("ACP agents do not support side questions")

    async def brief(self) -> str:
        return self._live().brief()

    async def interrupt(self) -> str:
        return await self._live().interrupt()

    async def decide(self, request_id: str, allow: bool) -> str:
        return await self._live().decide(request_id, allow)

    async def reply(self, request_id: str, answers: tuple[Answer, ...]) -> str:
        raise LineError("ACP agents do not support structured question replies")

    async def ack_page(self, page_id: str) -> None:
        raise LineError("ACP agents do not support page acknowledgements")

    async def events(self) -> AsyncIterator[LineEvent]:
        if self._queue is None:
            self._queue = self._session.subscribe()
        while True:
            event = await self._queue.get()
            yield event
            if isinstance(event, Closed):
                return

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._queue is not None:
            self._session.unsubscribe(self._queue)
            self._queue.put_nowait(Closed("line closed"))


_SESSIONS: dict[str, _AcpSession] = {}

# What a restarted daemon needs to resume the sessions that were live when it stopped, by session id; kept on disk.
_SAVED: dict[str, dict[str, str]] = {}
_FORGETTING: dict[str, asyncio.TimerHandle] = {}
_EXIT_SETTLE = 10.0  # seconds; systemd stops the adapters with the daemon, so only an exit the daemon outlives ends a session


def _saved_path() -> Path:
    return default_state_dir() / "agents.json"


def _write_saved() -> None:
    write_private_file(_saved_path(), json.dumps(list(_SAVED.values()), indent=2).encode())


def _remember(session: _AcpSession) -> None:
    assert session.target is not None
    session_id = session.target.session_id
    if (timer := _FORGETTING.pop(session_id, None)) is not None:
        timer.cancel()
    _SAVED[session_id] = {"session": session_id, "agent": session.agent, "cwd": session.cwd, "title": session.title}
    _write_saved()


def _forget(session_id: str) -> None:
    _FORGETTING.pop(session_id, None)
    if _SAVED.pop(session_id, None) is not None:
        _write_saved()


def _forget_later(session_id: str) -> None:
    _FORGETTING[session_id] = asyncio.get_running_loop().call_later(_EXIT_SETTLE, _forget, session_id)


async def restore_sessions() -> None:
    """Resume the sessions that were live when the daemon last stopped. A turn that was running then is lost."""
    with suppress(OSError, ValueError, KeyError, TypeError):
        _SAVED.update({r["session"]: r for r in json.loads(_saved_path().read_text(encoding="utf-8")) if r["agent"] and r["cwd"]})
    for session_id, record in list(_SAVED.items()):
        if has_session(session_id):
            continue
        try:
            target = await start_session(record["agent"], record["cwd"], resume=session_id)
        except (LineError, OSError) as exc:
            logger.warning("Could not resume %s session %s: %s", record["agent"], session_id, exc)
            _forget(session_id)
            continue
        if target.session_id != session_id:
            _forget(session_id)
        elif record.get("title"):
            _SESSIONS[session_id].title = record["title"]
            _remember(_SESSIONS[session_id])


def _get_session(session_id: str) -> _AcpSession | None:
    session = _SESSIONS.get(session_id)
    return session if session is not None and session.is_alive else None


def _discard_session(session_id: str, session: _AcpSession) -> None:
    if _SESSIONS.get(session_id) is session:
        _SESSIONS.pop(session_id, None)


def speak(speak_id: str, text: str) -> bool:
    """Relay an agent's speak tool call as a spoken response on its session's line."""
    session = next((s for s in _SESSIONS.values() if s.speak_id == speak_id and s.is_alive), None)
    if session is not None:
        session.speak(text)
    return session is not None


def _terminate_all_sync() -> None:
    for session in list(_SESSIONS.values()):
        session.terminate_sync()


atexit.register(_terminate_all_sync)


def _session_for(agent: str, cwd: str, command: Sequence[str] | None) -> _AcpSession:
    path = Path(cwd).expanduser().resolve()
    if not path.is_dir():
        raise LineError(f"working directory does not exist: {cwd}")
    return _AcpSession(agent, str(path), command if command is not None else resolve_adapter_command(agent))


async def start_session(agent: str, cwd: str, resume: str | None = None, command: Sequence[str] | None = None) -> Target:
    session = _session_for(agent, cwd, command)
    target = await session.start(resume=resume)
    existing = _get_session(target.session_id)
    if existing is not None and existing is not session:
        await existing.shutdown("replaced by resumed session")
    _SESSIONS[target.session_id] = session
    _remember(session)
    return target


def has_session(session_id: str) -> bool:
    return _get_session(session_id) is not None


def open_line(target: Target) -> AcpLine:
    session = _get_session(target.session_id)
    if session is None:
        raise LineError(f"no active ACP session {target.session_id!r}")
    return AcpLine(session)


async def end_session(session_id: str) -> bool:
    session = _SESSIONS.pop(session_id, None)
    if session is None:
        return False
    _forget(session_id)
    await session.shutdown("session ended")
    return True


def list_active_sessions() -> list[dict[str, Any]]:
    return [session.summary_dict() for session in _SESSIONS.values() if session.is_alive]


async def close_all() -> None:
    sessions = list(_SESSIONS.values())
    _SESSIONS.clear()
    # Only from memory: the file is what the next start resumes.
    for timer in _FORGETTING.values():
        timer.cancel()
    _FORGETTING.clear()
    _SAVED.clear()
    if sessions:
        await asyncio.gather(*(s.shutdown("daemon shutting down") for s in sessions), return_exceptions=True)


async def list_resumable_sessions(agent: str, cwd: str, command: Sequence[str] | None = None) -> dict[str, Any]:
    session = _session_for(agent, cwd, command)
    try:
        await session.initialize()
        session_caps = session._session_capabilities()
        can_resume = session.resume_method() is not None
        if not can_resume or "list" not in session_caps:
            return {"sessions": [], "supported": can_resume}

        listed = await session._rpc("session/list", {"cwd": session.cwd})
        raw_sessions = listed.get("sessions") if isinstance(listed.get("sessions"), list) else []
        sessions = [
            {
                "session_id": str(item["sessionId"]),
                "title": str(item.get("title") or item["sessionId"]),
                "updated_at": item.get("updatedAt"),
                "cwd": str(item.get("cwd") or session.cwd),
            }
            for item in raw_sessions
            if isinstance(item, Mapping) and item.get("sessionId")
        ]
        return {"sessions": sessions, "supported": True}
    finally:
        await session.shutdown("history query finished")


class StartSessionRequest(BaseModel):
    agent: str
    cwd: str
    resume: str | None = None
    request_id: str | None = None


def _resolve_cwd_http(cwd: str) -> str:
    try:
        return str(resolve_project_cwd(cwd))
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except (ValueError, FileNotFoundError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


router = APIRouter(prefix="/api/agents", tags=["agents"])


@router.get("")
async def get_adapters() -> dict[str, Any]:
    catalog = [
        {
            "id": spec.id,
            "name": spec.name,
            "call_name": spec.call_name,
            "mode": "host" if spec.mode == "host" else ("join" if spec.mode == "attach" else "start"),
        }
        for spec in AGENTS
    ]
    return {"adapters": list_agents(), "catalog": catalog}


@router.get("/projects")
async def get_projects(limit: int = Query(default=_MAX_PROJECTS, ge=1, le=100)) -> dict[str, Any]:
    return {"projects": list_projects(limit=limit), "roots": [str(r) for r in configured_project_roots()]}


@router.get("/history")
async def get_history(agent: str = Query(...), cwd: str = Query(...)) -> dict[str, Any]:
    resolved = _resolve_cwd_http(cwd)
    try:
        if agent == "pancode":
            return await list_pancode_project_sessions(resolved, pancode=resolve_pancode_bin())
        return await list_resumable_sessions(agent, resolved)
    except LineError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except OSError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@router.post("/sessions")
async def post_start_session(body: StartSessionRequest, request: Request) -> dict[str, Any]:
    resolved = _resolve_cwd_http(body.cwd)
    request_id = (body.request_id or request.headers.get("idempotency-key") or "").strip() or None
    try:
        if body.agent == "pancode":
            started = await start_pancode_session(
                resolved,
                resume=body.resume,
                request_id=request_id,
                pancode=resolve_pancode_bin(),
            )
            return {
                "session_id": started["id"],
                "host": None,
                "agent": "pancode",
                "cwd": started.get("cwd", resolved),
                "attach_available": bool(started.get("attachAvailable", False)),
                "deduplicated": bool(started.get("deduplicated", False)),
            }
        target = await start_session(body.agent, resolved, resume=body.resume)
    except SessionConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except LineError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except OSError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"session_id": target.session_id, "host": target.host, "agent": target.agent}


@router.delete("/sessions/{session_id}")
async def delete_session(session_id: str) -> dict[str, Any]:
    if not await end_session(session_id):
        raise HTTPException(status_code=404, detail=f"no active ACP session {session_id!r}")
    return {"ended": True, "session_id": session_id}
