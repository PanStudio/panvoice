"""The ACP line for Claude Code, Codex, and other Agent Client Protocol adapters.

PanVoice owns one adapter subprocess per started session and fans out its event
stream to any number of concurrent Line consumers (inbox watcher, voice call,
or text thread). Communication uses newline-delimited JSON-RPC 2.0 over stdio.
"""

from __future__ import annotations

import asyncio
import atexit
import json
import logging
import os
import re
import shutil
import signal
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from panvoice.line import (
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
    Target,
)

logger = logging.getLogger(__name__)

PROTOCOL_VERSION = 1

ACP_COMMANDS = frozenset({"say", "brief", "interrupt", "decide"})

ACP_INSTRUCTION = (
    "This coding agent writes its responses for a screen rather than a phone call. "
    "Summarize what it reports for the ear in one or two short spoken sentences. "
    "Never read code, file paths, diffs, or command lines aloud."
)

# Maps ACP toolCall.kind onto PanCode's action classes; unknown always requires a screen tap.
TOOL_KIND_TO_ACTION_CLASS: dict[str, str] = {
    "read": "read",
    "search": "read",
    "fetch": "read",
    "edit": "write",
    "move": "write",
    "execute": "execute",
    "delete": "destructive",
    "think": "unknown",
    "switch_mode": "unknown",
    "other": "unknown",
}

_LOCAL_BIN = str(Path.home() / ".local" / "bin")
_MAX_PROJECTS = 40
_PROJECT_DEPTH = 2
_RPC_TIMEOUT_SECS = 30.0
_SENTENCE_SPLIT = re.compile(r"(?<=[.!?])\s+|\n+")


@dataclass(frozen=True)
class AdapterSpec:
    id: str
    name: str
    command: tuple[str, ...]
    env_override: str


ADAPTERS: dict[str, AdapterSpec] = {
    "claude": AdapterSpec("claude", "Claude Code", ("claude-agent-acp",), "PANVOICE_ACP_CLAUDE"),
    "codex": AdapterSpec("codex", "Codex", ("codex-acp",), "PANVOICE_ACP_CODEX"),
    "opencode": AdapterSpec("opencode", "OpenCode", ("opencode", "acp"), "PANVOICE_ACP_OPENCODE"),
}


def map_action_class(kind: str | None) -> str:
    """Map an ACP toolCall.kind string onto PanCode's action-class vocabulary."""
    if not kind:
        return "unknown"
    return TOOL_KIND_TO_ACTION_CLASS.get(kind.strip().lower(), "unknown")


def _search_path() -> str:
    current = os.environ.get("PATH", "")
    parts = [p for p in current.split(os.pathsep) if p]
    if _LOCAL_BIN not in parts:
        parts.insert(0, _LOCAL_BIN)
    return os.pathsep.join(parts)


def resolve_adapter_command(agent: str) -> list[str]:
    """Return the executable command vector for an adapter, or raise LineError if unavailable."""
    spec = ADAPTERS.get(agent)
    if spec is None:
        raise LineError(f"unknown ACP adapter {agent!r}")

    override = os.environ.get(spec.env_override, "").strip()
    if override:
        return [override, *spec.command[1:]]

    binary = shutil.which(spec.command[0], path=_search_path())
    if not binary:
        raise LineError(f"ACP adapter {agent!r} ({spec.command[0]}) is not installed")
    return [binary, *spec.command[1:]]


def list_installed_adapters() -> list[dict[str, str]]:
    """Return metadata for each configured ACP adapter that is installed on this host."""
    installed: list[dict[str, str]] = []
    for spec in ADAPTERS.values():
        try:
            cmd = resolve_adapter_command(spec.id)
        except LineError:
            continue
        installed.append({"id": spec.id, "name": spec.name, "command": cmd[0]})
    return installed


def configured_project_roots() -> list[Path]:
    """Return resolved root directories from PANVOICE_PROJECTS, defaulting to the home directory."""
    raw = os.environ.get("PANVOICE_PROJECTS", "").strip()
    if not raw:
        return [Path.home().resolve()]
    sep = os.pathsep if os.pathsep in raw else ","
    roots: list[Path] = []
    for part in raw.split(sep):
        cleaned = part.strip()
        if not cleaned:
            continue
        resolved = Path(cleaned).expanduser().resolve()
        if resolved not in roots:
            roots.append(resolved)
    return roots or [Path.home().resolve()]


def resolve_project_cwd(cwd: str) -> Path:
    """Resolve cwd and verify it is an existing directory inside a configured project root."""
    if not cwd or not cwd.strip():
        raise ValueError("cwd is required")
    candidate = Path(cwd).expanduser().resolve()
    if not candidate.exists() or not candidate.is_dir():
        raise FileNotFoundError(f"project directory does not exist: {cwd}")
    roots = configured_project_roots()
    if not any(candidate.is_relative_to(root) for root in roots):
        raise PermissionError("cwd must resolve inside a configured project root")
    return candidate


def _repo_mtime(repo: Path) -> float:
    candidates = [repo, repo / ".git", repo / ".git" / "HEAD", repo / ".git" / "index"]
    latest = 0.0
    for path in candidates:
        try:
            latest = max(latest, path.stat().st_mtime)
        except OSError:
            continue
    return latest


def list_projects(limit: int = _MAX_PROJECTS, max_depth: int = _PROJECT_DEPTH) -> list[dict[str, Any]]:
    """Find git repositories under configured project roots up to max_depth, newest first."""
    roots = configured_project_roots()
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
        try:
            entries = list(resolved.iterdir())
        except OSError:
            return
        for entry in entries:
            if entry.name.startswith("."):
                continue
            try:
                if entry.is_dir() and not entry.is_symlink():
                    scan(entry, depth + 1, root)
            except OSError:
                continue

    for root in roots:
        if root.is_dir():
            scan(root, 0, root)

    ordered = sorted(found.items(), key=lambda item: item[1], reverse=True)[: max(1, min(limit, 100))]
    return [{"path": str(path), "name": path.name, "updated_at": mtime} for path, mtime in ordered]


def _first_sentence(text: str, max_chars: int = 180) -> str:
    cleaned = " ".join(text.replace("`", "").split()).strip()
    if not cleaned:
        return ""
    parts = _SENTENCE_SPLIT.split(cleaned, maxsplit=1)
    sentence = parts[0].strip()
    if len(sentence) > max_chars:
        sentence = sentence[: max_chars - 1].rstrip() + "…"
    return sentence


def _format_duration(seconds: float) -> str:
    whole = max(0, int(seconds))
    if whole < 60:
        unit = "second" if whole == 1 else "seconds"
        return f"{whole} {unit}"
    minutes = whole // 60
    unit = "minute" if minutes == 1 else "minutes"
    return f"{minutes} {unit}"


def _summarize_tool_input(raw_input: Any) -> str:
    if not isinstance(raw_input, Mapping):
        return ""
    for key in ("command", "file_path", "path", "url", "query"):
        val = raw_input.get(key)
        if isinstance(val, str) and val.strip():
            text = val.strip()
            return text if len(text) <= 120 else text[:117] + "..."
    return ""


def _build_approval(rpc_id: int | str, params: Mapping[str, Any], existing_ids: set[str]) -> Approval:
    tool_call = params.get("toolCall") if isinstance(params.get("toolCall"), Mapping) else {}
    raw_id = str(tool_call.get("toolCallId") or f"acp-{rpc_id}")
    request_id = raw_id
    suffix = 1
    while request_id in existing_ids:
        suffix += 1
        request_id = f"{raw_id}:{suffix}"

    meta = tool_call.get("_meta") if isinstance(tool_call.get("_meta"), Mapping) else {}
    claude_meta = meta.get("claudeCode") if isinstance(meta.get("claudeCode"), Mapping) else {}
    tool = str(tool_call.get("name") or claude_meta.get("toolName") or tool_call.get("kind") or "tool")
    action_class = map_action_class(tool_call.get("kind") if isinstance(tool_call.get("kind"), str) else None)
    reason = str(
        tool_call.get("title")
        or _summarize_tool_input(tool_call.get("rawInput"))
        or f"{tool} permission requested"
    )
    consequences: list[str] = []
    locations = tool_call.get("locations")
    if isinstance(locations, list):
        for loc in locations[:3]:
            if isinstance(loc, Mapping) and isinstance(loc.get("path"), str) and loc["path"]:
                consequences.append(loc["path"])
    return Approval(
        request_id=request_id,
        tool=tool,
        action_class=action_class,
        reason=reason,
        consequence=tuple(consequences),
    )


def _pick_permission_option(options: Sequence[Mapping[str, Any]], allow: bool) -> str | None:
    preferred = ("allow_once", "allow_always") if allow else ("reject_once", "reject_always")
    for kind in preferred:
        for opt in options:
            if opt.get("kind") == kind and opt.get("optionId") is not None:
                return str(opt["optionId"])
    needle = "allow" if allow else "reject"
    for opt in options:
        kind = str(opt.get("kind", "")).lower()
        if needle in kind and opt.get("optionId") is not None:
            return str(opt["optionId"])
    return None


@dataclass
class _PendingPermission:
    rpc_id: int | str
    approval: Approval
    options: tuple[dict[str, Any], ...]


def _kill_process_group(pid: int, sig: int) -> None:
    try:
        os.killpg(pid, sig)
    except ProcessLookupError:
        pass
    except PermissionError:
        try:
            os.kill(pid, sig)
        except ProcessLookupError:
            pass


class _AcpSession:
    """One live ACP adapter subprocess and session state with multi-consumer fan-out."""

    def __init__(self, agent: str, cwd: str, command: Sequence[str]) -> None:
        self.agent = agent
        self.cwd = cwd
        self._command = list(command)
        self.target: Target | None = None
        self.title: str = Path(cwd).name
        self.capabilities: dict[str, Any] = {}
        self.manifest = Manifest(commands=ACP_COMMANDS, instruction=ACP_INSTRUCTION)

        self._proc: asyncio.subprocess.Process | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._stderr_tail: list[str] = []
        self._write_lock = asyncio.Lock()
        self._next_rpc_id = 0
        self._pending_rpc: dict[int, asyncio.Future[dict[str, Any]]] = {}

        self._subscribers: set[asyncio.Queue[LineEvent]] = set()
        self._pending_perms: dict[str, _PendingPermission] = {}
        self._turn_active = False
        self._turn_task: asyncio.Task[None] | None = None
        self._loading = False
        self._closed = False

        self.phase = "idle"
        self._phase_since = time.monotonic()
        self.last_response = ""
        self._msg_buf: list[str] = []
        self._msg_id: str | None = None

    @property
    def is_alive(self) -> bool:
        return not self._closed and self._proc is not None and self._proc.returncode is None

    async def start(self, resume: str | None = None) -> Target:
        env = dict(os.environ)
        env["PATH"] = _search_path()
        self._proc = await asyncio.create_subprocess_exec(
            *self._command,
            cwd=self.cwd,
            env=env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        self._reader_task = asyncio.create_task(self._read_loop(), name=f"acp-read-{self.agent}")
        self._stderr_task = asyncio.create_task(self._drain_stderr(), name=f"acp-err-{self.agent}")

        try:
            init = await self._rpc(
                "initialize",
                {
                    "protocolVersion": PROTOCOL_VERSION,
                    "clientCapabilities": {
                        "fs": {"readTextFile": False, "writeTextFile": False},
                        "terminal": False,
                    },
                    "clientInfo": {"name": "panvoice", "version": "0.0.1"},
                },
            )
            self.capabilities = init.get("agentCapabilities", {}) if isinstance(init, Mapping) else {}

            if resume:
                session_result = await self._resume_or_load(resume)
                session_id = str(session_result.get("sessionId") or resume)
            else:
                session_result = await self._rpc("session/new", {"cwd": self.cwd, "mcpServers": []})
                session_id = str(session_result["sessionId"])

            self.target = Target(session_id=session_id, host=None, agent=self.agent)
            await self._configure_session(session_id, session_result)
            return self.target
        except Exception:
            await self.shutdown("startup failed")
            raise

    async def _resume_or_load(self, session_id: str) -> dict[str, Any]:
        session_caps = self.capabilities.get("sessionCapabilities")
        can_resume = isinstance(session_caps, Mapping) and "resume" in session_caps
        can_load = bool(self.capabilities.get("loadSession"))

        if can_resume:
            try:
                return await self._rpc(
                    "session/resume",
                    {"sessionId": session_id, "cwd": self.cwd, "mcpServers": []},
                )
            except LineError:
                if not can_load:
                    raise

        if not can_load:
            raise LineError(f"adapter {self.agent!r} does not support resuming sessions")

        self._loading = True
        try:
            res = await self._rpc(
                "session/load",
                {"sessionId": session_id, "cwd": self.cwd, "mcpServers": []},
            )
            if self._msg_buf:
                text = "".join(self._msg_buf).strip()
                if text:
                    self.last_response = text
                self._msg_buf.clear()
                self._msg_id = None
            return res
        finally:
            self._loading = False

    async def _configure_session(self, session_id: str, session_result: Mapping[str, Any]) -> None:
        # Ask Claude to use Manual mode so file writes surface through session/request_permission.
        if self.agent == "claude":
            modes = session_result.get("modes")
            if isinstance(modes, Mapping):
                available = [m.get("id") for m in modes.get("availableModes", []) if isinstance(m, Mapping)]
                if "default" in available and modes.get("currentModeId") != "default":
                    try:
                        await self._rpc("session/set_mode", {"sessionId": session_id, "modeId": "default"})
                    except LineError:
                        logger.warning("Could not switch claude session %s to default mode", session_id)

        # If the user's configured default model is outside the adapter's accessible catalog, pick an available one.
        models = session_result.get("models")
        if isinstance(models, Mapping):
            current = models.get("currentModelId")
            avail_ids = [
                str(m["modelId"])
                for m in models.get("availableModels", [])
                if isinstance(m, Mapping) and m.get("modelId")
            ]
            if current and avail_ids and current not in avail_ids:
                avail_bases = {mid.split("[", 1)[0] for mid in avail_ids}
                chosen: str | None = None
                for opt in session_result.get("configOptions", []):
                    if isinstance(opt, Mapping) and opt.get("id") == "model":
                        for choice in opt.get("options", []):
                            val = choice.get("value") if isinstance(choice, Mapping) else None
                            if isinstance(val, str) and val in avail_bases:
                                chosen = val
                                break
                if chosen:
                    try:
                        await self._rpc(
                            "session/set_config_option",
                            {"sessionId": session_id, "configId": "model", "value": chosen},
                        )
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
        if self._loading:
            return
        for queue in list(self._subscribers):
            queue.put_nowait(event)

    def _set_phase(self, phase: str) -> None:
        if phase == self.phase:
            return
        self.phase = phase
        self._phase_since = time.monotonic()
        self._emit(Phase(phase))

    def _flush_message(self) -> None:
        if not self._msg_buf:
            return
        text = "".join(self._msg_buf).strip()
        self._msg_buf.clear()
        self._msg_id = None
        if not text:
            return
        self.last_response = text
        self._emit(Said(text=text, kind="response"))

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

    async def _rpc(self, method: str, params: Mapping[str, Any], timeout: float | None = _RPC_TIMEOUT_SECS) -> dict[str, Any]:
        req_id, fut = await self._send_rpc(method, params)
        try:
            msg = await asyncio.wait_for(fut, timeout=timeout) if timeout is not None else await fut
        except TimeoutError as exc:
            self._pending_rpc.pop(req_id, None)
            raise LineError(f"ACP {method} timed out") from exc
        if "error" in msg:
            err = msg["error"]
            detail = err.get("message", str(err)) if isinstance(err, Mapping) else str(err)
            raise LineError(detail)
        result = msg.get("result")
        return result if isinstance(result, dict) else {}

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

    async def say(self, text: str) -> str:
        if self._closed or self.target is None:
            raise LineError("ACP session is closed")
        cleaned = text.strip()
        if not cleaned:
            raise LineError("message text is required")
        if self._turn_active:
            raise LineError("a turn is already running")

        self._turn_active = True
        self._set_phase("working")
        try:
            _, fut = await self._send_rpc(
                "session/prompt",
                {"sessionId": self.target.session_id, "prompt": [{"type": "text", "text": cleaned}]},
            )
        except Exception:
            self._turn_active = False
            self._set_phase("idle")
            raise
        self._turn_task = asyncio.create_task(self._await_turn(fut), name=f"acp-turn-{self.target.session_id}")
        return "sent"

    async def _await_turn(self, fut: asyncio.Future[dict[str, Any]]) -> None:
        try:
            msg = await fut
        except asyncio.CancelledError:
            self._turn_active = False
            raise
        except Exception as exc:
            self._flush_message()
            self._turn_active = False
            self._set_phase("idle")
            self._emit(RunEvent("run.failed", {"reason": str(exc)}))
            return

        self._flush_message()
        self._turn_active = False
        self._set_phase("idle")
        if "error" in msg:
            err = msg["error"]
            reason = err.get("message", str(err)) if isinstance(err, Mapping) else str(err)
            code = err.get("code") if isinstance(err, Mapping) else None
            self._emit(RunEvent("run.failed", {"reason": reason, "code": code}))
            return

        result = msg.get("result") if isinstance(msg.get("result"), Mapping) else {}
        stop_reason = str(result.get("stopReason") or "end_turn")
        if stop_reason == "end_turn":
            self._emit(RunEvent("run.completed", {"stop_reason": stop_reason}))
        else:
            self._emit(RunEvent("run.failed", {"stop_reason": stop_reason}))

    async def interrupt(self) -> str:
        if self._closed or self.target is None:
            raise LineError("ACP session is closed")
        # Release any pending permission request so the agent does not block on cancel.
        for req_id, perm in list(self._pending_perms.items()):
            self._pending_perms.pop(req_id, None)
            try:
                await self._send_json(
                    {"jsonrpc": "2.0", "id": perm.rpc_id, "result": {"outcome": {"outcome": "cancelled"}}}
                )
            except LineError:
                pass
            self._emit(ApprovalClosed(request_id=req_id, status="cancelled"))
        await self._send_json(
            {"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": self.target.session_id}}
        )
        return "cancelled"

    async def decide(self, request_id: str, allow: bool) -> str:
        if self._closed:
            raise LineError("ACP session is closed")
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
        if self._pending_perms:
            head = f"Waiting for approval for {elapsed}."
        elif self._turn_active:
            head = f"Working for {elapsed}."
        else:
            head = f"Idle for {elapsed}."
        summary = _first_sentence(self.last_response)
        if summary:
            return f"{head} Last reply: {summary}"
        return head

    def summary_dict(self) -> dict[str, Any]:
        assert self.target is not None
        return {
            "session_id": self.target.session_id,
            "agent": self.agent,
            "host": self.target.host,
            "cwd": self.cwd,
            "title": self.title,
            "phase": self.phase,
            "open_approvals": len(self._pending_perms),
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
                if not isinstance(msg, Mapping):
                    continue
                await self._dispatch(msg)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("ACP reader failed for %s", self.agent)
        finally:
            await self._finalize_exit()

    async def _drain_stderr(self) -> None:
        assert self._proc is not None and self._proc.stderr is not None
        try:
            async for raw in self._proc.stderr:
                text = raw.decode(errors="replace").rstrip()
                if text:
                    self._stderr_tail.append(text)
                    if len(self._stderr_tail) > 20:
                        del self._stderr_tail[0]
        except asyncio.CancelledError:
            raise

    async def _dispatch(self, msg: Mapping[str, Any]) -> None:
        has_id = "id" in msg and msg["id"] is not None
        has_method = isinstance(msg.get("method"), str)

        if has_id and not has_method:
            fut = self._pending_rpc.pop(msg["id"], None)
            if fut is not None and not fut.done():
                fut.set_result(dict(msg))
            return

        method = msg.get("method")
        params = msg.get("params") if isinstance(msg.get("params"), Mapping) else {}

        if has_id and has_method:
            if method == "session/request_permission":
                self._handle_permission_request(msg["id"], params)
            else:
                await self._send_json(
                    {
                        "jsonrpc": "2.0",
                        "id": msg["id"],
                        "error": {"code": -32601, "message": f"unsupported client method {method}"},
                    }
                )
            return

        if method == "session/update":
            update = params.get("update")
            if isinstance(update, Mapping):
                self._handle_update(update)

    def _handle_permission_request(self, rpc_id: int | str, params: Mapping[str, Any]) -> None:
        self._flush_message()
        approval = _build_approval(rpc_id, params, set(self._pending_perms))
        raw_options = params.get("options")
        options = tuple(dict(o) for o in raw_options if isinstance(o, Mapping)) if isinstance(raw_options, list) else ()
        self._pending_perms[approval.request_id] = _PendingPermission(rpc_id=rpc_id, approval=approval, options=options)
        self._set_phase("awaiting-approval")
        self._emit(ApprovalOpened(approval))

    def _handle_update(self, update: Mapping[str, Any]) -> None:
        kind = update.get("sessionUpdate")
        if kind == "agent_message_chunk":
            content = update.get("content")
            if isinstance(content, Mapping) and content.get("type") == "text":
                text = content.get("text")
                if isinstance(text, str) and text:
                    msg_id = update.get("messageId")
                    msg_id_str = str(msg_id) if msg_id is not None else None
                    if msg_id_str is not None and self._msg_id is not None and msg_id_str != self._msg_id:
                        self._flush_message()
                    if msg_id_str is not None:
                        self._msg_id = msg_id_str
                    self._msg_buf.append(text)
            return

        if kind == "session_info_update":
            title = update.get("title")
            if isinstance(title, str) and title.strip():
                self.title = title.strip()
            return

        if kind == "user_message_chunk":
            if self._loading:
                self._flush_message()
            return

        if kind == "tool_call":
            self._flush_message()
            if not self._loading:
                label = str(update.get("name") or update.get("kind") or "running").strip().lower()
                self._set_phase(f"tool:{label}")
        elif kind == "tool_call_update":
            if not self._loading:
                status = str(update.get("status") or "").lower()
                if status in ("completed", "failed") and self._turn_active and not self._pending_perms:
                    self._set_phase("working")
        elif kind == "plan":
            self._flush_message()
            if not self._loading:
                self._set_phase("planning")

    async def _finalize_exit(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._flush_message()
        if self._proc is not None and self._proc.returncode is None:
            try:
                await asyncio.wait_for(self._proc.wait(), timeout=1.0)
            except TimeoutError:
                pass
        reason = self._stderr_tail[-1] if self._stderr_tail else f"{self.agent} adapter exited"
        for fut in list(self._pending_rpc.values()):
            if not fut.done():
                fut.set_exception(LineError(reason))
        self._pending_rpc.clear()
        for req_id in list(self._pending_perms):
            self._pending_perms.pop(req_id, None)
            self._emit(ApprovalClosed(request_id=req_id, status="cancelled"))
        self._turn_active = False
        for queue in list(self._subscribers):
            queue.put_nowait(Closed(reason))
        self._subscribers.clear()
        if self.target is not None:
            _REGISTRY.discard(self.target.session_id, self)

    async def shutdown(self, reason: str = "session ended") -> None:
        if self._closed and (self._proc is None or self._proc.returncode is not None):
            return
        was_closed = self._closed
        self._closed = True

        if not was_closed:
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

        if self._proc is not None:
            if self._proc.stdin is not None and not self._proc.stdin.is_closing():
                try:
                    self._proc.stdin.close()
                except OSError:
                    pass
            if self._proc.returncode is None:
                _kill_process_group(self._proc.pid, signal.SIGTERM)
                try:
                    await asyncio.wait_for(self._proc.wait(), timeout=3.0)
                except TimeoutError:
                    _kill_process_group(self._proc.pid, signal.SIGKILL)
                    try:
                        await asyncio.wait_for(self._proc.wait(), timeout=2.0)
                    except TimeoutError:
                        pass

        for task in (self._turn_task, self._reader_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
        tasks = [t for t in (self._turn_task, self._reader_task, self._stderr_task) if t is not None]
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        if self.target is not None:
            _REGISTRY.discard(self.target.session_id, self)

    def terminate_sync(self) -> None:
        """Best-effort synchronous cleanup invoked at interpreter exit to avoid orphan adapters."""
        if self._proc is not None and self._proc.returncode is None:
            _kill_process_group(self._proc.pid, signal.SIGTERM)


class AcpLine:
    """Consumer handle implementing the Line protocol against a shared _AcpSession."""

    def __init__(self, session: _AcpSession) -> None:
        assert session.target is not None
        self.target: Target = session.target
        self._session = session
        self._queue: asyncio.Queue[LineEvent] | None = None
        self._closed = False

    async def open(self) -> Manifest:
        if self._closed or not self._session.is_alive:
            raise LineError("ACP session is closed")
        if self._queue is None:
            self._queue = self._session.subscribe()
        return self._session.manifest

    async def say(self, text: str) -> str:
        if self._closed:
            raise LineError("line is closed")
        return await self._session.say(text)

    async def ask(self, question: str) -> str:
        raise LineError("ACP agents do not support side questions")

    async def brief(self) -> str:
        if self._closed:
            raise LineError("line is closed")
        return self._session.brief()

    async def interrupt(self) -> str:
        if self._closed:
            raise LineError("line is closed")
        return await self._session.interrupt()

    async def decide(self, request_id: str, allow: bool) -> str:
        if self._closed:
            raise LineError("line is closed")
        return await self._session.decide(request_id, allow)

    async def reply(self, request_id: str, answers: tuple[Answer, ...]) -> str:
        raise LineError("ACP agents do not support structured question replies")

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


class SessionRegistry:
    """Module-level registry keeping one adapter process per PanVoice-owned ACP session."""

    def __init__(self) -> None:
        self._sessions: dict[str, _AcpSession] = {}

    def add(self, session: _AcpSession) -> None:
        assert session.target is not None
        self._sessions[session.target.session_id] = session

    def get(self, session_id: str) -> _AcpSession | None:
        session = self._sessions.get(session_id)
        if session is not None and not session.is_alive:
            self._sessions.pop(session_id, None)
            return None
        return session

    def discard(self, session_id: str, session: _AcpSession) -> None:
        if self._sessions.get(session_id) is session:
            self._sessions.pop(session_id, None)

    def list_sessions(self) -> list[dict[str, Any]]:
        live: list[dict[str, Any]] = []
        for sid, session in list(self._sessions.items()):
            if not session.is_alive:
                self._sessions.pop(sid, None)
                continue
            live.append(session.summary_dict())
        return live

    async def end(self, session_id: str) -> bool:
        session = self._sessions.pop(session_id, None)
        if session is None:
            return False
        await session.shutdown("session ended")
        return True

    async def close_all(self) -> None:
        sessions = list(self._sessions.values())
        self._sessions.clear()
        if sessions:
            await asyncio.gather(*(s.shutdown("daemon shutting down") for s in sessions), return_exceptions=True)

    def terminate_all_sync(self) -> None:
        for session in list(self._sessions.values()):
            session.terminate_sync()


_REGISTRY = SessionRegistry()
atexit.register(_REGISTRY.terminate_all_sync)


async def start_session(
    agent: str,
    cwd: str,
    resume: str | None = None,
    command: Sequence[str] | None = None,
) -> Target:
    """Spawn an ACP adapter in cwd, start or resume a session, and register it."""
    path = Path(cwd).expanduser().resolve()
    if not path.is_dir():
        raise LineError(f"working directory does not exist: {cwd}")
    cmd = list(command) if command is not None else resolve_adapter_command(agent)
    session = _AcpSession(agent=agent, cwd=str(path), command=cmd)
    target = await session.start(resume=resume)
    existing = _REGISTRY.get(target.session_id)
    if existing is not None and existing is not session:
        await existing.shutdown("replaced by resumed session")
    _REGISTRY.add(session)
    return target


def open_line(target: Target) -> AcpLine:
    """Return a new Line handle attached to a running PanVoice-owned ACP session."""
    session = _REGISTRY.get(target.session_id)
    if session is None:
        raise LineError(f"no active ACP session {target.session_id!r}")
    return AcpLine(session)


async def end_session(session_id: str) -> bool:
    """Terminate a PanVoice-owned ACP session and its adapter process."""
    return await _REGISTRY.end(session_id)


def list_active_sessions() -> list[dict[str, Any]]:
    """List currently running PanVoice-owned ACP sessions."""
    return _REGISTRY.list_sessions()


async def close_all() -> None:
    """Terminate every running ACP adapter process; call on daemon shutdown."""
    await _REGISTRY.close_all()


async def list_resumable_sessions(
    agent: str,
    cwd: str,
    command: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Query an adapter for resumable session history in cwd using a short-lived process."""
    path = Path(cwd).expanduser().resolve()
    if not path.is_dir():
        raise LineError(f"working directory does not exist: {cwd}")
    cmd = list(command) if command is not None else resolve_adapter_command(agent)
    env = dict(os.environ)
    env["PATH"] = _search_path()
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=str(path),
        env=env,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        start_new_session=True,
    )
    assert proc.stdin is not None and proc.stdout is not None

    async def rpc(req_id: int, method: str, params: Mapping[str, Any]) -> dict[str, Any]:
        proc.stdin.write((json.dumps({"jsonrpc": "2.0", "id": req_id, "method": method, "params": params}) + "\n").encode())
        await proc.stdin.drain()
        deadline = time.monotonic() + 15.0
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise LineError(f"ACP {method} timed out")
            raw = await asyncio.wait_for(proc.stdout.readline(), timeout=remaining)
            if not raw:
                raise LineError(f"{agent} adapter closed stdout during {method}")
            try:
                msg = json.loads(raw.decode(errors="replace"))
            except json.JSONDecodeError:
                continue
            if isinstance(msg, Mapping) and msg.get("id") == req_id:
                if "error" in msg:
                    err = msg["error"]
                    raise LineError(err.get("message", str(err)) if isinstance(err, Mapping) else str(err))
                result = msg.get("result")
                return result if isinstance(result, dict) else {}

    try:
        init = await rpc(
            1,
            "initialize",
            {
                "protocolVersion": PROTOCOL_VERSION,
                "clientCapabilities": {},
                "clientInfo": {"name": "panvoice", "version": "0.0.1"},
            },
        )
        caps = init.get("agentCapabilities", {}) if isinstance(init, Mapping) else {}
        session_caps = caps.get("sessionCapabilities") if isinstance(caps, Mapping) else {}
        can_list = isinstance(session_caps, Mapping) and "list" in session_caps
        can_resume = bool(caps.get("loadSession")) or (
            isinstance(session_caps, Mapping) and "resume" in session_caps
        )
        if not can_list:
            return {"sessions": [], "supported": can_resume}

        listed = await rpc(2, "session/list", {"cwd": str(path)})
        raw_sessions = listed.get("sessions") if isinstance(listed.get("sessions"), list) else []
        sessions = [
            {
                "session_id": str(item["sessionId"]),
                "title": str(item.get("title") or item["sessionId"]),
                "updated_at": item.get("updatedAt"),
                "cwd": str(item.get("cwd") or path),
            }
            for item in raw_sessions
            if isinstance(item, Mapping) and item.get("sessionId")
        ]
        return {"sessions": sessions, "supported": can_resume}
    finally:
        if not proc.stdin.is_closing():
            try:
                proc.stdin.close()
            except OSError:
                pass
        if proc.returncode is None:
            _kill_process_group(proc.pid, signal.SIGTERM)
            try:
                await asyncio.wait_for(proc.wait(), timeout=2.0)
            except TimeoutError:
                _kill_process_group(proc.pid, signal.SIGKILL)
                try:
                    await asyncio.wait_for(proc.wait(), timeout=1.0)
                except TimeoutError:
                    pass


class StartSessionRequest(BaseModel):
    agent: str
    cwd: str
    resume: str | None = None


router = APIRouter(prefix="/api/agents", tags=["agents"])


@router.get("")
async def get_adapters() -> dict[str, list[dict[str, str]]]:
    return {"adapters": list_installed_adapters()}


@router.get("/projects")
async def get_projects(limit: int = Query(default=_MAX_PROJECTS, ge=1, le=100)) -> dict[str, Any]:
    return {
        "projects": list_projects(limit=limit),
        "roots": [str(r) for r in configured_project_roots()],
    }


@router.get("/history")
async def get_history(agent: str = Query(...), cwd: str = Query(...)) -> dict[str, Any]:
    try:
        resolved = resolve_project_cwd(cwd)
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except (ValueError, FileNotFoundError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    try:
        return await list_resumable_sessions(agent, str(resolved))
    except LineError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except OSError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@router.get("/sessions")
async def get_active_sessions() -> dict[str, list[dict[str, Any]]]:
    return {"sessions": list_active_sessions()}


@router.post("")
@router.post("/sessions")
async def post_start_session(body: StartSessionRequest) -> dict[str, Any]:
    try:
        resolved = resolve_project_cwd(body.cwd)
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except (ValueError, FileNotFoundError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    try:
        target = await start_session(body.agent, str(resolved), resume=body.resume)
    except LineError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except OSError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    return {"session_id": target.session_id, "host": target.host, "agent": target.agent}


@router.delete("/sessions/{session_id}")
async def delete_session(session_id: str) -> dict[str, Any]:
    ended = await end_session(session_id)
    if not ended:
        raise HTTPException(status_code=404, detail=f"no active ACP session {session_id!r}")
    return {"ended": True, "session_id": session_id}
