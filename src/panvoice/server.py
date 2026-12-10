"""PanVoice HTTP/SSE/WebRTC daemon."""

import asyncio
import ipaddress
import json
import logging
import os
import socket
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
from panvoice.line import voice_approvable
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


def _serialize_event(session: str, host: str | None, event: LineEvent) -> dict[str, Any]:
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
        case Closed(reason=reason):
            return {"type": "closed", **base, "reason": reason}


@dataclass
class _WatchedEntry:
    key: tuple[str | None, str]
    line: AttachLine
    manifest: Manifest
    task: asyncio.Task[None] | None = None
    open_approvals: dict[str, dict[str, Any]] = field(default_factory=dict)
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
    """Single registry of watched AttachLines keyed by (host, session) with SSE + Push fan-out."""

    def __init__(self, push: PushService, pancode_factory: Callable[[], str] = _pancode_bin) -> None:
        self._push = push
        self._pancode_factory = pancode_factory
        self._entries: dict[tuple[str | None, str], _WatchedEntry] = {}
        self._approvals: dict[str, tuple[str | None, str]] = {}
        self._subscribers: set[asyncio.Queue[dict[str, Any] | None]] = set()
        self._watch_lock = asyncio.Lock()
        self._closing = False

    async def watch(self, session: str, host: str | None = None) -> _WatchedEntry:
        norm_host = _normalize_host(host)
        key = (norm_host, session)
        async with self._watch_lock:
            existing = self._entries.get(key)
            if existing is not None:
                return existing

            line = AttachLine(
                Target(session, norm_host),
                role="pair",
                label="panvoice",
                pancode=self._pancode_factory(),
            )
            try:
                manifest = await line.open()
            except Exception:
                await line.close()
                raise

            entry = _WatchedEntry(key=key, line=line, manifest=manifest)
            self._entries[key] = entry
            entry.task = asyncio.create_task(self._pump(entry))
            return entry

    async def _pump(self, entry: _WatchedEntry) -> None:
        host, session = entry.key
        try:
            async for event in entry.line.events():
                payload = _serialize_event(session, host, event)
                if isinstance(event, ApprovalOpened):
                    a = event.approval
                    entry.open_approvals[a.request_id] = payload
                    self._approvals[a.request_id] = entry.key
                    self._push.send_background(
                        {
                            "session": session,
                            "request_id": a.request_id,
                            "tool": a.tool,
                            "reason": a.reason,
                            "voice_approvable": voice_approvable(a),
                        }
                    )
                elif isinstance(event, ApprovalClosed):
                    entry.open_approvals.pop(event.request_id, None)
                    if self._approvals.get(event.request_id) == entry.key:
                        self._approvals.pop(event.request_id, None)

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

    def _find_entry(self, session: str, host: str | None = None) -> _WatchedEntry | None:
        if host is not None:
            return self._entries.get((_normalize_host(host), session))
        local = self._entries.get((None, session))
        if local is not None:
            return local
        for (entry_host, entry_session), entry in self._entries.items():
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

    async def close(self) -> None:
        self._closing = True
        self._broadcast(None)
        entries = list(self._entries.values())
        self._entries.clear()
        self._approvals.clear()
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
    session: str
    host: str | None = None


class SayRequest(BaseModel):
    text: str


class ApprovalDecisionRequest(BaseModel):
    allow: bool


def _load_run_call():
    from panvoice.voice import run_call

    return run_call


def create_app() -> FastAPI:
    push = PushService()
    hub = WatchHub(push)
    webrtc_handler = SmallWebRTCRequestHandler()
    call_tasks: set[asyncio.Task[None]] = set()
    call_lines: set[AttachLine] = set()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if not _parse_csv_env("PANVOICE_ALLOW") and not _dev_loopback_enabled():
            logger.warning("%s; refusing all requests", _NO_AUTH_DETAIL)
        try:
            yield
        finally:
            await webrtc_handler.close()
            for task in list(call_tasks):
                task.cancel()
            if call_tasks:
                await asyncio.gather(*call_tasks, return_exceptions=True)
            if call_lines:
                await asyncio.gather(*(line.close() for line in list(call_lines)), return_exceptions=True)
                call_lines.clear()
            await hub.close()
            await push.close()

    app = FastAPI(title="PanVoice", lifespan=lifespan)
    app.add_middleware(IdentityMiddleware)
    app.state.push = push
    app.state.hub = hub
    app.state.webrtc = webrtc_handler

    @app.post("/api/offer")
    async def offer(body: OfferRequest) -> dict[str, str]:
        try:
            run_call = _load_run_call()
        except ImportError as exc:
            raise HTTPException(status_code=503, detail=f"voice engine unavailable: {exc}") from exc

        session = body.session
        host = body.host
        if session is None and isinstance(body.request_data, dict):
            session = body.request_data.get("session")
            if host is None:
                host = body.request_data.get("host")

        async def on_connection(connection: SmallWebRTCConnection) -> None:
            line: AttachLine | None = None
            if session:
                line = AttachLine(
                    Target(session, _normalize_host(host)),
                    role="pair",
                    label="panvoice",
                    pancode=_pancode_bin(),
                )
                call_lines.add(line)

            async def _run() -> None:
                try:
                    await run_call(connection, line)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("Voice call failed for pc_id=%s", connection.pc_id)
                finally:
                    if line is not None:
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
        live: list[dict[str, Any]] = []
        for ssh_host, result in zip(hosts, results):
            if isinstance(result, Exception):
                logger.warning("list_sessions failed for %s: %s", ssh_host or "local", result)
                continue
            for item in result:
                entry = dict(item)
                entry["ssh_host"] = ssh_host
                live.append(entry)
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
            snapshots = hub.open_approval_events()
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
