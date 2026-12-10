"""PanVoice HTTP/SSE/WebRTC daemon."""

import asyncio
import ipaddress
import json
import logging
import os
import socket
import tempfile
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pipecat.transports.smallwebrtc.connection import SmallWebRTCConnection
from pipecat.transports.smallwebrtc.request_handler import (
    IceCandidate,
    SmallWebRTCPatchRequest,
    SmallWebRTCRequest,
    SmallWebRTCRequestHandler,
)
from pydantic import AliasChoices, BaseModel, Field

from panvoice.line import (
    Answer,
    ApprovalClosed,
    ApprovalOpened,
    Closed,
    LineError,
    LineEvent,
    Manifest,
    ManifestChanged,
    Phase,
    QuestionClosed,
    QuestionOpened,
    RunEvent,
    Said,
    Target,
    voice_approvable,
)
from panvoice import acp
from panvoice.line import Line
from panvoice.pancode import AttachLine, list_sessions
from panvoice.push import PushService

logger = logging.getLogger(__name__)

_LOCAL_HOSTNAME = socket.gethostname()
_NO_AUTH_DETAIL = (
    "no identity configured: set PANVOICE_ALLOW (comma-separated Tailscale logins) "
    "or PANVOICE_DEV=1 for headerless loopback development"
)


def _parse_csv_env(name: str) -> list[str]:
    raw = os.environ.get(name, "")
    return [part.strip() for part in raw.split(",") if part.strip()]


def _dev_loopback_enabled() -> bool:
    return os.environ.get("PANVOICE_DEV") == "1"


def _pancode_bin() -> str:
    return os.environ.get("PANVOICE_PANCODE") or "pancode"


def _rewatch_interval_secs() -> float:
    raw = os.environ.get("PANVOICE_REWATCH_SECS", "5.0")
    try:
        return max(0.05, float(raw))
    except ValueError:
        return 5.0


def _write_private_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    encoded = json.dumps(data, indent=2).encode("utf-8")
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write(encoded)
            f.flush()
        os.replace(tmp_name, path)
        os.chmod(path, 0o600)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _make_line(session: str, host: str | None, pancode: str) -> Line:
    """The line that serves a session: PanVoice-owned ACP sessions live in-process, the rest are PanCode."""
    if host is None and acp.has_session(session):
        return acp.open_line(Target(session, agent="acp"))
    return AttachLine(Target(session, host), role="pair", label="panvoice", pancode=pancode)


def _normalize_host(host: str | None) -> str | None:
    if not host or host == "local":
        return None
    configured = set(_parse_csv_env("PANVOICE_HOSTS"))
    if host == _LOCAL_HOSTNAME and host not in configured:
        return None
    return host


def _is_loopback(host: str | None) -> bool:
    if not host:
        return False
    if host == "localhost":
        return True
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        return False
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        return addr.ipv4_mapped.is_loopback
    return addr.is_loopback


def _default_web_dir() -> Path:
    env_dir = os.environ.get("PANVOICE_WEB_DIR")
    if env_dir:
        return Path(env_dir)
    packaged = Path(__file__).resolve().parent / "web"
    if packaged.is_dir():
        return packaged
    return Path(__file__).resolve().parents[2] / "web"


class IdentityMiddleware:
    """Authorize only allowlisted Tailscale logins, or headerless loopback when PANVOICE_DEV=1."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        allowed = set(_parse_csv_env("PANVOICE_ALLOW"))
        dev = _dev_loopback_enabled()
        if not allowed and not dev:
            response = JSONResponse({"detail": _NO_AUTH_DETAIL}, status_code=403)
            await response(scope, receive, send)
            return

        login: str | None = None
        for name, value in scope.get("headers", ()):
            if name.lower() == b"tailscale-user-login":
                login = value.decode("latin-1").strip()
                break

        if login is not None:
            authorized = bool(login) and login in allowed
        else:
            client = scope.get("client")
            client_host = client[0] if client else None
            authorized = dev and _is_loopback(client_host)

        if not authorized:
            response = JSONResponse({"detail": "forbidden"}, status_code=403)
            await response(scope, receive, send)
            return

        await self.app(scope, receive, send)


def _serialize_event(session: str, host: str | None, event: LineEvent, role: str | None = None) -> dict[str, Any]:
    base: dict[str, Any] = {"session": session, "host": host}
    match event:
        case Said(text=text, kind=kind):
            return {"type": "said", **base, "text": text, "kind": kind}
        case Phase(phase=phase):
            return {"type": "phase", **base, "phase": phase}
        case ApprovalOpened(approval=a):
            return {
                "type": "approval",
                **base,
                "request_id": a.request_id,
                "tool": a.tool,
                "action_class": a.action_class,
                "reason": a.reason,
                "consequence": list(a.consequence),
                "voice_approvable": voice_approvable(a),
            }
        case ApprovalClosed(request_id=request_id, status=status):
            return {
                "type": "approval_closed",
                **base,
                "request_id": request_id,
                "status": status,
            }
        case QuestionOpened(request_id=request_id, questions=questions):
            return {
                "type": "question",
                **base,
                "request_id": request_id,
                "questions": [
                    {
                        "question": q.question,
                        "header": q.header,
                        "options": [{"label": o.label, "description": o.description} for o in q.options],
                        "allow_free_text": q.allow_free_text,
                        "multi_select": q.multi_select,
                    }
                    for q in questions
                ],
            }
        case QuestionClosed(request_id=request_id, status=status):
            return {
                "type": "question_closed",
                **base,
                "request_id": request_id,
                "status": status,
            }
        case RunEvent(kind=kind, payload=payload):
            return {
                "type": "run_event",
                **base,
                "kind": kind,
                "payload": dict(payload),
                "summary": event.summary(),
            }
        case ManifestChanged(manifest=manifest):
            return {
                "type": "manifest",
                **base,
                "role": role,
                "commands": sorted(manifest.commands),
            }
        case Closed(reason=reason):
            return {"type": "closed", **base, "reason": reason}


@dataclass
class _WatchedEntry:
    key: tuple[str | None, str]
    line: AttachLine
    manifest: Manifest
    task: asyncio.Task[None] | None = None
    open_approvals: dict[str, dict[str, Any]] = field(default_factory=dict)
    open_questions: dict[str, dict[str, Any]] = field(default_factory=dict)
    _close_started: bool = False

    async def close_once(self) -> None:
        if self._close_started:
            return
        self._close_started = True
        try:
            await self.line.close()
        except RuntimeError:
            pass


class WatchHub:
    """Single registry of watched AttachLines keyed by (host, session) with persistence, SSE, and Push."""

    def __init__(
        self,
        push: PushService,
        pancode_factory: Callable[[], str] = _pancode_bin,
        rewatch_interval: float | None = None,
    ) -> None:
        self._push = push
        self._pancode_factory = pancode_factory
        self._rewatch_interval = rewatch_interval if rewatch_interval is not None else _rewatch_interval_secs()
        self._watched_path = self._push.state_dir / "watched.json"
        self._watched: dict[tuple[str | None, str], float] = self._load_watched()
        self._close_reasons: dict[tuple[str | None, str], str] = {}
        self._entries: dict[tuple[str | None, str], _WatchedEntry] = {}
        self._approvals: dict[str, tuple[str | None, str]] = {}
        self._questions: dict[str, tuple[str | None, str]] = {}
        self._subscribers: set[asyncio.Queue[dict[str, Any] | None]] = set()
        self._watch_lock = asyncio.Lock()
        self._rewatching: set[tuple[str | None, str]] = set()
        self._rewatch_task: asyncio.Task[None] | None = None
        self._closing = False

    def _load_watched(self) -> dict[tuple[str | None, str], float]:
        if not self._watched_path.exists():
            return {}
        try:
            raw = json.loads(self._watched_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("Failed to read watched sessions from %s: %s", self._watched_path, exc)
            return {}
        if not isinstance(raw, list):
            return {}
        loaded: dict[tuple[str | None, str], float] = {}
        for item in raw:
            if not isinstance(item, dict):
                continue
            session = item.get("session")
            if not isinstance(session, str) or not session.strip():
                continue
            host = _normalize_host(item.get("host"))
            ts = item.get("watched_at")
            loaded[(host, session)] = float(ts) if isinstance(ts, (int, float)) else 0.0
        return loaded

    def _save_watched(self) -> None:
        # ACP sessions die with the daemon, so only PanCode sessions are worth re-watching after a restart.
        records = [
            {"session": session, "host": host, "watched_at": watched_at}
            for (host, session), watched_at in self._watched.items()
            if not (host is None and acp.has_session(session))
        ]
        _write_private_json(self._watched_path, records)

    def watched_info(self) -> dict[tuple[str | None, str], dict[str, Any]]:
        result: dict[tuple[str | None, str], dict[str, Any]] = {}
        for key, watched_at in self._watched.items():
            entry = self._entries.get(key)
            result[key] = {
                "watched": True,
                "callable": entry is not None,
                "watched_at": watched_at,
                "role": entry.line.role if entry is not None else None,
                "commands": sorted(entry.manifest.commands) if entry is not None else [],
                "close_reason": None if entry is not None else self._close_reasons.get(key),
            }
        return result

    def start_rewatcher(self) -> None:
        if self._rewatch_task is None and not self._closing:
            self._rewatch_task = asyncio.create_task(self._rewatch_loop(), name="panvoice-rewatcher")

    async def _rewatch_loop(self) -> None:
        try:
            while not self._closing:
                await self.rewatch_once()
                await asyncio.sleep(self._rewatch_interval)
        except asyncio.CancelledError:
            raise

    async def rewatch_once(self) -> None:
        candidates = [
            key
            for key in list(self._watched)
            if key not in self._entries and key not in self._rewatching
        ]
        if not candidates:
            return
        await asyncio.gather(*(self._try_rewatch(key) for key in candidates), return_exceptions=True)

    async def _try_rewatch(self, key: tuple[str | None, str]) -> None:
        if self._closing or key in self._entries or key in self._rewatching:
            return
        self._rewatching.add(key)
        host, session = key
        line = _make_line(session, host, self._pancode_factory())
        try:
            manifest = await line.open()
        except (LineError, OSError) as exc:
            await line.close()
            self._close_reasons.setdefault(key, str(exc))
            return
        except asyncio.CancelledError:
            await line.close()
            raise
        except Exception:
            await line.close()
            return
        finally:
            self._rewatching.discard(key)

        async with self._watch_lock:
            if self._closing or key in self._entries or key not in self._watched:
                await line.close()
                return
            entry = _WatchedEntry(key=key, line=line, manifest=manifest)
            self._entries[key] = entry
            self._close_reasons.pop(key, None)
            entry.task = asyncio.create_task(self._pump(entry))
            self._broadcast(
                {
                    "type": "watched",
                    "session": session,
                    "host": host,
                    "role": entry.line.role,
                    "commands": sorted(entry.manifest.commands),
                    "watched_at": self._watched[key],
                }
            )

    async def watch(self, session: str, host: str | None = None) -> _WatchedEntry:
        norm_host = _normalize_host(host)
        key = (norm_host, session)
        async with self._watch_lock:
            existing = self._entries.get(key)
            if existing is not None:
                self._watched[key] = time.time()
                self._save_watched()
                return existing

            line = _make_line(session, norm_host, self._pancode_factory())
            try:
                manifest = await line.open()
            except Exception:
                await line.close()
                raise

            entry = _WatchedEntry(key=key, line=line, manifest=manifest)
            self._entries[key] = entry
            self._watched[key] = time.time()
            self._close_reasons.pop(key, None)
            self._save_watched()
            entry.task = asyncio.create_task(self._pump(entry))
            self._broadcast(
                {
                    "type": "watched",
                    "session": session,
                    "host": norm_host,
                    "role": entry.line.role,
                    "commands": sorted(entry.manifest.commands),
                    "watched_at": self._watched[key],
                }
            )
            return entry

    async def _pump(self, entry: _WatchedEntry) -> None:
        host, session = entry.key
        try:
            async for event in entry.line.events():
                if isinstance(event, ManifestChanged):
                    entry.manifest = event.manifest
                payload = _serialize_event(session, host, event, role=entry.line.role)
                if isinstance(event, ApprovalOpened):
                    a = event.approval
                    entry.open_approvals[a.request_id] = payload
                    self._approvals[a.request_id] = entry.key
                    self._push.send_background(
                        {
                            "kind": "approval",
                            "session": session,
                            "host": host,
                            "request_id": a.request_id,
                            "tool": a.tool,
                            "action_class": a.action_class,
                            "reason": a.reason,
                            "voice_approvable": voice_approvable(a),
                        }
                    )
                elif isinstance(event, ApprovalClosed):
                    entry.open_approvals.pop(event.request_id, None)
                    if self._approvals.get(event.request_id) == entry.key:
                        self._approvals.pop(event.request_id, None)
                elif isinstance(event, QuestionOpened):
                    entry.open_questions[event.request_id] = payload
                    self._questions[event.request_id] = entry.key
                    first_q = event.questions[0].question if event.questions else "Question waiting."
                    self._push.send_background(
                        {
                            "kind": "question",
                            "session": session,
                            "host": host,
                            "request_id": event.request_id,
                            "question": first_q,
                            "count": len(event.questions),
                        }
                    )
                elif isinstance(event, QuestionClosed):
                    entry.open_questions.pop(event.request_id, None)
                    if self._questions.get(event.request_id) == entry.key:
                        self._questions.pop(event.request_id, None)
                elif isinstance(event, RunEvent) and event.kind in ("run.completed", "run.failed"):
                    self._push.send_background(
                        {
                            "kind": event.kind,
                            "session": session,
                            "host": host,
                            "quiet": True,
                            "summary": event.summary(),
                            "run_id": str(event.payload.get("runId") or ""),
                            "agent_id": str(event.payload.get("agentId") or ""),
                        }
                    )
                elif isinstance(event, Closed):
                    self._close_reasons[entry.key] = event.reason

                self._broadcast(payload)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Event pump failed for watched session %s", entry.key)
        finally:
            if self._entries.get(entry.key) is entry:
                self._entries.pop(entry.key, None)
            for rid in list(entry.open_approvals):
                if self._approvals.get(rid) == entry.key:
                    self._approvals.pop(rid, None)
            entry.open_approvals.clear()
            for rid in list(entry.open_questions):
                if self._questions.get(rid) == entry.key:
                    self._questions.pop(rid, None)
            entry.open_questions.clear()
            if isinstance(entry.line, acp.AcpLine) and self._watched.pop(entry.key, None) is not None:
                # A PanVoice-owned session that ended is gone for good; there is nothing to re-watch.
                self._close_reasons.pop(entry.key, None)
            await entry.close_once()

    def _broadcast(self, payload: dict[str, Any] | None) -> None:
        for queue in list(self._subscribers):
            if queue.full():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                queue.put_nowait(payload)
            except asyncio.QueueFull:
                pass

    def subscribe(self) -> asyncio.Queue[dict[str, Any] | None]:
        queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue(maxsize=256)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[dict[str, Any] | None]) -> None:
        self._subscribers.discard(queue)

    def open_approval_events(self) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        for entry in self._entries.values():
            events.extend(entry.open_approvals.values())
        return events

    def open_question_events(self) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        for entry in self._entries.values():
            events.extend(entry.open_questions.values())
        return events

    def _find_entry(self, session: str, host: str | None = None) -> _WatchedEntry | None:
        if host is not None:
            return self._entries.get((_normalize_host(host), session))
        local = self._entries.get((None, session))
        if local is not None:
            return local
        for (_entry_host, entry_session), entry in self._entries.items():
            if entry_session == session:
                return entry
        return None

    async def say(self, session: str, text: str, host: str | None = None) -> str:
        entry = self._find_entry(session, host)
        if entry is None:
            raise KeyError(f"session {session!r} is not watched")
        return await entry.line.say(text)

    async def decide(self, request_id: str, allow: bool) -> str:
        key = self._approvals.get(request_id)
        entry = self._entries.get(key) if key is not None else None
        if entry is None:
            raise KeyError(f"approval {request_id!r} not found")
        return await entry.line.decide(request_id, allow)

    async def reply(self, request_id: str, answers: tuple[Answer, ...]) -> str:
        key = self._questions.get(request_id)
        entry = self._entries.get(key) if key is not None else None
        if entry is None:
            raise KeyError(f"question {request_id!r} not found")
        return await entry.line.reply(request_id, answers)

    async def close(self) -> None:
        self._closing = True
        if self._rewatch_task is not None and not self._rewatch_task.done():
            self._rewatch_task.cancel()
            try:
                await self._rewatch_task
            except asyncio.CancelledError:
                pass
        self._rewatch_task = None
        self._broadcast(None)
        entries = list(self._entries.values())
        self._entries.clear()
        self._approvals.clear()
        self._questions.clear()
        await asyncio.gather(*(e.close_once() for e in entries), return_exceptions=True)
        tasks = [e.task for e in entries if e.task is not None]
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)


class OfferRequest(BaseModel):
    sdp: str
    type: str
    pc_id: str | None = None
    restart_pc: bool | None = None
    session: str | None = None
    host: str | None = None
    request_data: Any | None = Field(
        default=None, validation_alias=AliasChoices("request_data", "requestData")
    )


class IceCandidateIn(BaseModel):
    candidate: str
    sdp_mid: str | None = Field(default=None, validation_alias=AliasChoices("sdp_mid", "sdpMid"))
    sdp_mline_index: int | None = Field(
        default=None, validation_alias=AliasChoices("sdp_mline_index", "sdpMLineIndex")
    )


class OfferPatchRequest(BaseModel):
    pc_id: str
    candidates: list[IceCandidateIn]


class WatchRequest(BaseModel):
    session: str = Field(min_length=1)
    host: str | None = None


class SayRequest(BaseModel):
    text: str


class ApprovalDecisionRequest(BaseModel):
    allow: bool


class QuestionAnswerIn(BaseModel):
    options: list[str] = Field(default_factory=list)
    text: str = ""


class QuestionReplyRequest(BaseModel):
    answers: list[QuestionAnswerIn]


def _load_run_call():
    from panvoice.voice import run_call

    return run_call


def create_app() -> FastAPI:
    push = PushService()
    hub = WatchHub(push)
    webrtc_handler = SmallWebRTCRequestHandler()
    call_tasks: set[asyncio.Task[None]] = set()
    call_lines: set[Line] = set()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if not _parse_csv_env("PANVOICE_ALLOW") and not _dev_loopback_enabled():
            logger.warning("%s; refusing all requests", _NO_AUTH_DETAIL)
        hub.start_rewatcher()
        try:
            yield
        finally:
            # Stop active call pipelines before closing peer connections so input tracks are not read while dying.
            for task in list(call_tasks):
                task.cancel()
            if call_tasks:
                await asyncio.gather(*call_tasks, return_exceptions=True)
            await webrtc_handler.close()
            if call_lines:
                await asyncio.gather(*(line.close() for line in list(call_lines)), return_exceptions=True)
                call_lines.clear()
            await hub.close()
            await acp.close_all()
            await push.close()

    app = FastAPI(title="PanVoice", lifespan=lifespan)
    app.add_middleware(IdentityMiddleware)
    app.include_router(acp.router)
    app.state.push = push
    app.state.hub = hub
    app.state.webrtc = webrtc_handler

    @app.post("/api/offer")
    async def offer(body: OfferRequest) -> dict[str, str]:
        session = body.session
        host = body.host
        if session is None and isinstance(body.request_data, dict):
            session = body.request_data.get("session")
            if host is None:
                host = body.request_data.get("host")
        if not isinstance(session, str) or not session.strip():
            raise HTTPException(status_code=422, detail="session is required for a call")
        target_session = session.strip()

        try:
            run_call = _load_run_call()
        except ImportError as exc:
            raise HTTPException(status_code=503, detail=f"voice engine unavailable: {exc}") from exc

        async def on_connection(connection: SmallWebRTCConnection) -> None:
            line = _make_line(target_session, _normalize_host(host), _pancode_bin())
            call_lines.add(line)

            async def _run() -> None:
                try:
                    await run_call(connection, line)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Voice call failed for pc_id=%s", connection.pc_id)
                finally:
                    call_lines.discard(line)
                    await line.close()

            task = asyncio.create_task(_run())
            call_tasks.add(task)
            task.add_done_callback(call_tasks.discard)

        req = SmallWebRTCRequest(
            sdp=body.sdp,
            type=body.type,
            pc_id=body.pc_id,
            restart_pc=body.restart_pc,
            request_data=body.request_data,
        )
        try:
            answer = await webrtc_handler.handle_web_request(req, on_connection)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if answer is None:
            raise HTTPException(status_code=500, detail="failed to produce WebRTC answer")
        return answer

    @app.patch("/api/offer")
    async def offer_patch(body: OfferPatchRequest) -> dict[str, str]:
        patch = SmallWebRTCPatchRequest(
            pc_id=body.pc_id,
            candidates=[
                IceCandidate(
                    candidate=c.candidate,
                    sdp_mid=c.sdp_mid or "",
                    sdp_mline_index=c.sdp_mline_index or 0,
                )
                for c in body.candidates
            ],
        )
        try:
            await webrtc_handler.handle_patch_request(patch)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"status": "success"}

    @app.get("/api/sessions")
    async def sessions() -> dict[str, list[dict[str, Any]]]:
        hosts: list[str | None] = [None, *_parse_csv_env("PANVOICE_HOSTS")]
        pancode = _pancode_bin()
        results = await asyncio.gather(
            *(list_sessions(h, pancode=pancode) for h in hosts),
            return_exceptions=True,
        )
        watched_map = hub.watched_info()
        seen_keys: set[tuple[str | None, str]] = set()
        live: list[dict[str, Any]] = []
        for ssh_host, result in zip(hosts, results):
            if isinstance(result, Exception):
                logger.warning("list_sessions failed for %s: %s", ssh_host or "local", result)
                continue
            for item in result:
                entry = dict(item)
                entry["ssh_host"] = ssh_host
                key = (_normalize_host(ssh_host), str(entry["id"]))
                seen_keys.add(key)
                info = watched_map.get(key)
                entry["watched"] = info is not None
                attach_ok = entry.get("attachAvailable")
                if info is not None:
                    entry["callable"] = info["callable"]
                else:
                    entry["callable"] = bool(attach_ok) if isinstance(attach_ok, bool) else False
                entry["watched_at"] = info["watched_at"] if info is not None else None
                entry["close_reason"] = info["close_reason"] if info is not None else None
                live.append(entry)
        for item in acp.list_active_sessions():
            key = (None, item["session_id"])
            seen_keys.add(key)
            info = watched_map.get(key)
            live.append(
                {
                    "id": item["session_id"],
                    "ssh_host": None,
                    "host": _LOCAL_HOSTNAME,
                    "state": "live",
                    "surface": item["agent"],
                    "model": item["agent"],
                    "cwd": item["cwd"],
                    "phase": item["phase"],
                    "watched": info is not None,
                    "callable": True,
                    "watched_at": info["watched_at"] if info is not None else None,
                    "close_reason": None,
                }
            )
        for key, info in watched_map.items():
            if key in seen_keys:
                continue
            w_host, w_session = key
            live.append(
                {
                    "id": w_session,
                    "ssh_host": w_host,
                    "host": w_host or _LOCAL_HOSTNAME,
                    "state": "closed",
                    "watched": True,
                    "callable": info["callable"],
                    "watched_at": info["watched_at"],
                    "close_reason": info["close_reason"],
                }
            )
        return {"sessions": live}

    @app.post("/api/watch")
    async def watch(body: WatchRequest) -> dict[str, Any]:
        try:
            entry = await hub.watch(body.session, body.host)
        except LineError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except OSError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        return {
            "session": entry.key[1],
            "host": entry.key[0],
            "role": entry.line.role,
            "commands": sorted(entry.manifest.commands),
        }

    @app.get("/api/events")
    async def events(request: Request) -> StreamingResponse:
        async def stream() -> AsyncIterator[str]:
            snapshots = [*hub.open_approval_events(), *hub.open_question_events()]
            queue = hub.subscribe()
            try:
                yield ": connected\n\n"
                for snapshot in snapshots:
                    yield f"data: {json.dumps(snapshot)}\n\n"
                while True:
                    try:
                        payload = await asyncio.wait_for(queue.get(), timeout=20.0)
                    except TimeoutError:
                        if await request.is_disconnected():
                            break
                        yield ": ping\n\n"
                        continue
                    if payload is None:
                        break
                    yield f"data: {json.dumps(payload)}\n\n"
            finally:
                hub.unsubscribe(queue)

        return StreamingResponse(
            stream(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.post("/api/sessions/{session_id}/say")
    async def say(session_id: str, body: SayRequest, host: str | None = None) -> dict[str, str]:
        try:
            detail = await hub.say(session_id, body.text, host=host)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except LineError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"detail": detail}

    @app.post("/api/approvals/{request_id}")
    async def approve(request_id: str, body: ApprovalDecisionRequest) -> dict[str, str]:
        try:
            detail = await hub.decide(request_id, body.allow)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except LineError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"detail": detail}

    @app.post("/api/questions/{request_id}")
    async def reply_question(request_id: str, body: QuestionReplyRequest) -> dict[str, str]:
        answers = tuple(Answer(options=tuple(a.options), text=a.text) for a in body.answers)
        try:
            detail = await hub.reply(request_id, answers)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except LineError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"detail": detail}

    @app.get("/api/push/key")
    async def push_key() -> dict[str, str]:
        return {"publicKey": push.public_key}

    @app.post("/api/push/subscribe")
    async def push_subscribe(body: dict[str, Any]) -> dict[str, bool]:
        sub = body.get("subscription") if "subscription" in body else body
        if not isinstance(sub, dict):
            raise HTTPException(status_code=422, detail="subscription object required")
        try:
            push.subscribe(sub)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {"ok": True}

    web_dir = _default_web_dir()
    app.mount("/", StaticFiles(directory=web_dir, html=True, check_dir=False), name="web")
    return app
