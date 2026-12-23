"""PanVoice HTTP/SSE/WebRTC daemon."""

import asyncio
import hmac
import ipaddress
import json
import logging
import os
import re
import secrets
import socket
import time
from collections import Counter, defaultdict
from collections.abc import AsyncIterator, Awaitable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pipecat.transports.smallwebrtc.connection import SmallWebRTCConnection
from pipecat.transports.smallwebrtc.request_handler import (
    SmallWebRTCPatchRequest,
    SmallWebRTCRequest,
    SmallWebRTCRequestHandler,
)
from pydantic import BaseModel, Field

from panvoice import acp
from panvoice.line import (
    Answer,
    ApprovalClosed,
    ApprovalOpened,
    Closed,
    Line,
    LineError,
    LineEvent,
    Manifest,
    ManifestChanged,
    Page,
    Phase,
    QuestionClosed,
    QuestionOpened,
    RunEvent,
    Said,
    Target,
    voice_approvable,
)
from panvoice.pancode import AttachLine, list_sessions
from panvoice.push import PushService, default_state_dir, write_private_file

logger = logging.getLogger(__name__)

_LOCAL_HOSTNAME = socket.gethostname()
_SPEAK_PATH = re.compile(r"/api/sessions/[^/]+/speak")
_NO_AUTH_DETAIL = (
    "no identity configured: set PANVOICE_ALLOW (comma-separated Tailscale logins) "
    "or PANVOICE_DEV=1 for headerless loopback development"
)


def _parse_csv_env(name: str) -> list[str]:
    return [part.strip() for part in os.environ.get(name, "").split(",") if part.strip()]


def _dev_loopback_enabled() -> bool:
    return os.environ.get("PANVOICE_DEV") == "1"


def _pancode_bin() -> str:
    return os.environ.get("PANVOICE_PANCODE") or "pancode"


def _make_line(session: str, host: str | None, pancode: str) -> Line:
    if host is None and acp.has_session(session):
        return acp.open_line(Target(session, agent="acp"))
    return AttachLine(Target(session, host), role="pair", label="panvoice", pancode=pancode)


def _normalize_host(host: str | None) -> str | None:
    if not host or host == "local":
        return None
    if host == _LOCAL_HOSTNAME and host not in set(_parse_csv_env("PANVOICE_HOSTS")):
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


class _WebFiles(StaticFiles):
    async def get_response(self, path: str, scope: dict[str, Any]) -> Response:
        response = await super().get_response(path, scope)
        # Revalidate the shell and its modules together, even outside the service worker.
        response.headers["Cache-Control"] = "no-cache"
        return response


class IdentityMiddleware:
    """Authorize allowlisted Tailscale logins, or headerless loopback when PANVOICE_DEV=1.

    One narrow exception: a headerless loopback POST to a speak endpoint carrying the daemon's
    bearer token, which `panvoice mcp` reads from the 0600 file this writes at start.
    """

    def __init__(self, app: Any) -> None:
        self.app = app
        self._token = secrets.token_urlsafe(32)
        write_private_file(default_state_dir() / "mcp-token", self._token.encode())

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers: dict[bytes, str] = {}
        for key, value in scope.get("headers", ()):
            headers.setdefault(key.lower(), value.decode("latin-1").strip())
        login = headers.get(b"tailscale-user-login")
        client = scope.get("client")
        loopback = _is_loopback(client[0] if client else None)
        if (
            login is None
            and loopback
            and scope["method"] == "POST"
            and _SPEAK_PATH.fullmatch(scope["path"])
            and hmac.compare_digest(headers.get(b"authorization", "").encode("latin-1"), f"Bearer {self._token}".encode())
        ):
            await self.app(scope, receive, send)
            return

        allowed = set(_parse_csv_env("PANVOICE_ALLOW"))
        dev = _dev_loopback_enabled()
        if not allowed and not dev:
            await JSONResponse({"detail": _NO_AUTH_DETAIL}, status_code=403)(scope, receive, send)
            return

        if login is not None:
            authorized = bool(login) and login in allowed
        else:
            authorized = dev and loopback

        if not authorized:
            await JSONResponse({"detail": "forbidden"}, status_code=403)(scope, receive, send)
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
                "type": "approval", **base, "request_id": a.request_id, "tool": a.tool,
                "action_class": a.action_class, "reason": a.reason,
                "consequence": list(a.consequence), "voice_approvable": voice_approvable(a),
            }
        case ApprovalClosed(request_id=request_id, status=status):
            return {"type": "approval_closed", **base, "request_id": request_id, "status": status}
        case QuestionOpened(request_id=request_id, questions=questions):
            return {
                "type": "question", **base, "request_id": request_id,
                "questions": [
                    {
                        "question": q.question, "header": q.header,
                        "options": [{"label": o.label, "description": o.description} for o in q.options],
                        "allow_free_text": q.allow_free_text, "multi_select": q.multi_select,
                    }
                    for q in questions
                ],
            }
        case QuestionClosed(request_id=request_id, status=status):
            return {"type": "question_closed", **base, "request_id": request_id, "status": status}
        case RunEvent(kind=kind, payload=payload):
            return {"type": "run_event", **base, "kind": kind, "payload": dict(payload), "summary": event.summary()}
        case ManifestChanged(manifest=manifest):
            return {"type": "manifest", **base, "role": role, "commands": sorted(manifest.commands), "notice": manifest.notice}
        case Closed(reason=reason):
            return {"type": "closed", **base, "reason": reason}


@dataclass
class _WatchedEntry:
    key: tuple[str | None, str]
    line: Line
    manifest: Manifest
    task: asyncio.Task[None] | None = None
    open_approvals: dict[str, dict[str, Any]] = field(default_factory=dict)
    open_questions: dict[str, dict[str, Any]] = field(default_factory=dict)
    _close_started: bool = False

    async def close_once(self) -> None:
        if self._close_started:
            return
        self._close_started = True
        with suppress(RuntimeError):
            await self.line.close()


class WatchHub:
    """Single registry of watched Lines keyed by (host, session) with persistence, SSE, and Push."""

    def __init__(self, push: PushService) -> None:
        self._push = push
        self._rewatch_interval = float(os.environ.get("PANVOICE_REWATCH_SECS", "5"))
        self._watched_path = self._push.state_dir / "watched.json"
        self._resuming: set[tuple[str | None, str]] = set()  # watched agent sessions a restart has yet to bring back
        self._watched: dict[tuple[str | None, str], float] = self._load_watched()
        # Pages handed to Web Push, by pageId, until they expire: a replayed page is acked, never pushed twice.
        # "heard" turns true once a call to that session has played the page to the end.
        self._pages_path = self._push.state_dir / "pages.json"
        self._pages: dict[str, dict[str, Any]] = self._load_pages()
        self.live_calls: Counter[tuple[str | None, str]] = Counter()  # calls in progress, by (host, session)
        self._call_lines: dict[tuple[str | None, str], Line] = {}  # the line of each call in progress
        self._page_tasks: set[asyncio.Task[None]] = set()
        self._close_reasons: dict[tuple[str | None, str], str] = {}
        self._entries: dict[tuple[str | None, str], _WatchedEntry] = {}
        self._approvals: dict[str, tuple[str | None, str]] = {}
        self._questions: dict[str, tuple[str | None, str]] = {}
        self._subscribers: set[asyncio.Queue[dict[str, Any] | None]] = set()
        self._watch_locks: defaultdict[tuple[str | None, str], asyncio.Lock] = defaultdict(asyncio.Lock)  # one per session: opening a line can take long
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
        self._resuming = {(None, item["session"]) for item in raw if isinstance(item, dict) and item.get("resume") and isinstance(item.get("session"), str)}
        return {
            (_normalize_host(item.get("host")), item["session"]): (
                float(item["watched_at"]) if isinstance(item.get("watched_at"), (int, float)) else 0.0
            )
            for item in raw
            if isinstance(item, dict) and isinstance(item.get("session"), str) and item["session"].strip()
        }

    def _load_pages(self) -> dict[str, dict[str, Any]]:
        with suppress(OSError, ValueError):
            return json.loads(self._pages_path.read_text(encoding="utf-8"))
        return {}

    def _save_pages(self) -> None:
        self._pages = {pid: rec for pid, rec in self._pages.items() if rec["expires_at"] > time.time()}
        write_private_file(self._pages_path, json.dumps(self._pages).encode("utf-8"))

    async def _deliver_page(self, entry: _WatchedEntry, page: Page) -> None:
        host, session = entry.key
        if page.page_id not in self._pages:
            record = {
                "type": "page", "session": session, "host": host, "page_id": page.page_id, "text": page.text,
                "urgency": page.urgency, "expires_at": page.expires_at, "heard": False,
            }
            # A live call to the session speaks the page itself, so the phone does not buzz mid-call.
            if not self.live_calls[entry.key] and not await self._push.notify({**record, "kind": "page", "quiet": page.urgency == "low"}):
                return  # no push service took it, so it stays unacked and PanCode replays it to the next attach
            self._pages[page.page_id] = record
            self._save_pages()
            self._broadcast(record)
        if "page.ack" in entry.manifest.commands:
            with suppress(LineError):
                await entry.line.ack_page(page.page_id)

    def unheard_pages(self, session: str, host: str | None) -> list[tuple[str, str]]:
        """Unheard pages for a session as (pageId, text), oldest first."""
        return [(r["page_id"], r["text"]) for r in self.open_page_events() if (r["session"], r["host"]) == (session, host)]

    def heard(self, page_id: str) -> None:
        if (rec := self._pages.get(page_id)) is not None and not rec["heard"]:
            rec["heard"] = True
            self._save_pages()

    def _save_watched(self) -> None:
        # A session PanVoice started comes back only if its agent resumes it, so its record says so.
        records = [
            {"session": session, "host": host, "watched_at": watched_at, **({"resume": True} if (host, session) in self._resuming or (host is None and acp.has_session(session)) else {})}
            for (host, session), watched_at in self._watched.items()
        ]
        write_private_file(self._watched_path, json.dumps(records, indent=2).encode("utf-8"))

    def _register_entry(
        self, key: tuple[str | None, str], line: Line, manifest: Manifest, watched_at: float
    ) -> _WatchedEntry:
        host, session = key
        entry = _WatchedEntry(key=key, line=line, manifest=manifest)
        self._entries[key] = entry
        self._close_reasons.pop(key, None)
        entry.task = asyncio.create_task(self._pump(entry))
        self._broadcast(
            {
                "type": "watched", "session": session, "host": host,
                "role": entry.line.role, "commands": sorted(entry.manifest.commands), "notice": entry.manifest.notice, "watched_at": watched_at,
            }
        )
        return entry

    def watched_info(self) -> dict[tuple[str | None, str], dict[str, Any]]:
        result: dict[tuple[str | None, str], dict[str, Any]] = {}
        for key, watched_at in self._watched.items():
            entry = self._entries.get(key)
            result[key] = {
                "callable": entry is not None,
                "notice": entry.manifest.notice if entry is not None else "",
                "watched_at": watched_at,
                "close_reason": None if entry is not None else self._close_reasons.get(key),
            }
        return result

    async def restore_agents(self) -> None:
        """Bring back the agent sessions that were live when the daemon stopped, and forget the ones that cannot be."""
        await acp.restore_sessions()
        for key in self._resuming:
            if not acp.has_session(key[1]):
                self._watched.pop(key, None)
        if self._resuming:
            self._resuming.clear()
            self._save_watched()

    def start_rewatcher(self) -> None:
        if self._rewatch_task is None and not self._closing:
            self._rewatch_task = asyncio.create_task(self._rewatch_loop(), name="panvoice-rewatcher")

    async def _rewatch_loop(self) -> None:
        while not self._closing:
            await self.rewatch_once()
            await asyncio.sleep(self._rewatch_interval)

    async def rewatch_once(self) -> None:
        candidates = [k for k in list(self._watched) if k not in self._entries and k not in self._rewatching and (k not in self._resuming or acp.has_session(k[1]))]
        if not candidates:
            return
        ready: list[tuple[str | None, str]] = []
        by_host: dict[str | None, list[tuple[str | None, str]]] = {}
        for key in candidates:
            host, session = key
            if host is None and acp.has_session(session):
                ready.append(key)
            else:
                by_host.setdefault(host, []).append(key)

        if by_host:
            pancode = _pancode_bin()
            hosts = list(by_host)
            results = await asyncio.gather(*(list_sessions(h, pancode=pancode) for h in hosts), return_exceptions=True)
            for host, result in zip(hosts, results, strict=True):
                if isinstance(result, Exception):
                    continue
                callable_ids = {
                    str(s["id"])
                    for s in result
                    if s.get("attachAvailable") is True or (host is not None and s.get("attachAvailable") is None)
                }
                ready.extend(key for key in by_host[host] if key[1] in callable_ids)

        if ready:
            await asyncio.gather(*(self._try_rewatch(key) for key in ready), return_exceptions=True)

    async def _try_rewatch(self, key: tuple[str | None, str]) -> None:
        if self._closing or key in self._entries or key in self._rewatching:
            return
        self._rewatching.add(key)
        host, session = key
        line = _make_line(session, host, _pancode_bin())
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

        async with self._watch_locks[key]:
            if self._closing or key in self._entries or key not in self._watched:
                await line.close()
                return
            self._register_entry(key, line, manifest, self._watched[key])

    async def watch(self, session: str, host: str | None = None) -> _WatchedEntry:
        norm_host = _normalize_host(host)
        key = (norm_host, session)
        async with self._watch_locks[key]:
            if (existing := self._entries.get(key)) is not None:
                self._watched[key] = time.time()
                self._save_watched()
                return existing

            line = _make_line(session, norm_host, _pancode_bin())
            try:
                manifest = await line.open()
            except BaseException:  # a phone that gives up waiting cancels this
                await line.close()
                raise

            now = time.time()
            self._watched[key] = now
            self._save_watched()
            return self._register_entry(key, line, manifest, now)

    async def unwatch(self, session: str, host: str | None = None) -> None:
        """Forget a watched session: no more pushes, no re-attach, gone from the inbox."""
        key = (_normalize_host(host), session)
        async with self._watch_locks[key]:
            self._watched.pop(key, None)
            self._close_reasons.pop(key, None)
            self._save_watched()
            entry = self._entries.pop(key, None)
        if entry is not None:
            await entry.close_once()

    async def _pump(self, entry: _WatchedEntry) -> None:
        host, session = entry.key
        try:
            async for event in entry.line.events():
                if isinstance(event, Page):
                    if event.expires_at > time.time():
                        task = asyncio.create_task(self._deliver_page(entry, event))
                        self._page_tasks.add(task)
                        task.add_done_callback(self._page_tasks.discard)
                    continue
                if isinstance(event, ManifestChanged):
                    entry.manifest = event.manifest
                payload = _serialize_event(session, host, event, role=entry.line.role)
                if isinstance(event, ApprovalOpened):
                    a = event.approval
                    entry.open_approvals[a.request_id] = payload
                    self._approvals[a.request_id] = entry.key
                    self._push.send_background(
                        {
                            "kind": "approval", "session": session, "host": host,
                            "request_id": a.request_id, "tool": a.tool, "action_class": a.action_class,
                            "reason": a.reason, "voice_approvable": voice_approvable(a),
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
                            "kind": "question", "session": session, "host": host,
                            "request_id": event.request_id, "question": first_q, "count": len(event.questions),
                        }
                    )
                elif isinstance(event, QuestionClosed):
                    entry.open_questions.pop(event.request_id, None)
                    if self._questions.get(event.request_id) == entry.key:
                        self._questions.pop(event.request_id, None)
                elif isinstance(event, RunEvent) and event.kind in ("run.completed", "run.failed"):
                    self._push.send_background(
                        {
                            "kind": event.kind, "session": session, "host": host, "quiet": True,
                            "summary": event.summary(), "run_id": str(event.payload.get("runId") or ""),
                            "agent_id": str(event.payload.get("agentId") or ""),
                        }
                    )
                elif isinstance(event, Closed):
                    self._close_reasons[entry.key] = event.reason

                self._broadcast(payload)
        except Exception:
            logger.exception("Event pump failed for watched session %s", entry.key)
        finally:
            if self._entries.get(entry.key) is entry:
                self._entries.pop(entry.key, None)
            for pending, index in ((entry.open_approvals, self._approvals), (entry.open_questions, self._questions)):
                for rid in list(pending):
                    if index.get(rid) == entry.key:
                        index.pop(rid, None)
                pending.clear()
            if isinstance(entry.line, acp.AcpLine) and self._watched.pop(entry.key, None) is not None:
                self._close_reasons.pop(entry.key, None)
            await entry.close_once()

    def _broadcast(self, payload: dict[str, Any] | None) -> None:
        for queue in list(self._subscribers):
            if queue.full():
                with suppress(asyncio.QueueEmpty):
                    queue.get_nowait()
            with suppress(asyncio.QueueFull):
                queue.put_nowait(payload)

    def subscribe(self) -> asyncio.Queue[dict[str, Any] | None]:
        queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue(maxsize=256)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[dict[str, Any] | None]) -> None:
        self._subscribers.discard(queue)

    def open_approval_events(self) -> list[dict[str, Any]]:
        return [ev for entry in self._entries.values() for ev in entry.open_approvals.values()]

    def open_question_events(self) -> list[dict[str, Any]]:
        return [ev for entry in self._entries.values() for ev in entry.open_questions.values()]

    def open_page_events(self) -> list[dict[str, Any]]:
        return [rec for rec in self._pages.values() if not rec["heard"] and rec["expires_at"] > time.time()]

    def _find_entry(self, session: str, host: str | None = None) -> _WatchedEntry | None:
        if host is not None:
            return self._entries.get((_normalize_host(host), session))
        if (local := self._entries.get((None, session))) is not None:
            return local
        return next((e for (_, sid), e in self._entries.items() if sid == session), None)

    @asynccontextmanager
    async def calling(self, key: tuple[str | None, str], line: Line) -> AsyncIterator[None]:
        """A call in progress. PanCode gives control to one link, so the watched line lends its own for the call."""
        self.live_calls[key] += 1
        self._call_lines[key] = line
        try:
            if (entry := self._entries.get(key)) is not None:
                await self._pass_control(entry.line, line)
            yield
        finally:
            self.live_calls[key] -= 1
            if self._call_lines.get(key) is line:
                del self._call_lines[key]
            if (entry := self._entries.get(key)) is not None:
                await self._pass_control(line, entry.line)

    @staticmethod
    async def _pass_control(giver: Line, taker: Line) -> None:
        if isinstance(giver, AttachLine) and isinstance(taker, AttachLine):
            with suppress(LineError, OSError):
                await giver.pass_control(taker.link_id)

    def _acting_line(self, entry: _WatchedEntry) -> Line:
        """The line that may act on the session: a call's while that call holds control, else the watched one."""
        call = self._call_lines.get(entry.key)
        return call if isinstance(call, AttachLine) and entry.manifest.notice and not call.manifest.notice else entry.line

    async def say(self, session: str, text: str, host: str | None = None) -> str:
        if (entry := self._find_entry(session, host)) is None:
            raise KeyError(f"session {session!r} is not watched")
        if "talk" not in entry.manifest.commands:
            return await self._acting_line(entry).say(text)
        # A typed talk streams into the thread as one said event that grows clause by clause.
        talk = await self._acting_line(entry).talk(text, "text")
        said, reply = {"type": "said", "session": session, "host": entry.key[0], "kind": "response", "talk": talk.id}, ""
        async for clause in talk:
            reply = f"{reply} {clause}".lstrip()
            self._broadcast({**said, "text": reply})
        if (done := await talk.done).text != reply:
            self._broadcast({**said, "text": done.text})
        return done.action

    async def decide(self, request_id: str, allow: bool) -> str:
        key = self._approvals.get(request_id)
        if (entry := self._entries.get(key) if key is not None else None) is None:
            raise KeyError(f"approval {request_id!r} not found")
        return await self._acting_line(entry).decide(request_id, allow)

    async def reply(self, request_id: str, answers: tuple[Answer, ...]) -> str:
        key = self._questions.get(request_id)
        if (entry := self._entries.get(key) if key is not None else None) is None:
            raise KeyError(f"question {request_id!r} not found")
        return await self._acting_line(entry).reply(request_id, answers)

    async def close(self) -> None:
        self._closing = True
        if self._rewatch_task is not None and not self._rewatch_task.done():
            self._rewatch_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._rewatch_task
        self._rewatch_task = None
        for task in self._page_tasks:
            task.cancel()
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
    session: str = Field(min_length=1)
    host: str | None = None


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


class VoiceRequest(BaseModel):
    agent: str
    voice: str


async def _detail_action(coro: Awaitable[str]) -> dict[str, str]:
    try:
        return {"detail": await coro}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except LineError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


def create_app() -> FastAPI:
    push = PushService()
    hub = WatchHub(push)
    webrtc_handler = SmallWebRTCRequestHandler()
    call_tasks: set[asyncio.Task[None]] = set()
    call_lines: set[Line] = set()
    call_pcs: dict[str, tuple[SmallWebRTCConnection, asyncio.Task[None]]] = {}

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        if not _parse_csv_env("PANVOICE_ALLOW") and not _dev_loopback_enabled():
            logger.warning("%s; refusing all requests", _NO_AUTH_DETAIL)
        hub.start_rewatcher()
        restoring = asyncio.create_task(hub.restore_agents(), name="panvoice-restore")
        try:
            yield
        finally:
            restoring.cancel()
            await asyncio.gather(restoring, return_exceptions=True)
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

    @app.post("/api/offer")
    async def offer(body: OfferRequest) -> dict[str, str]:
        from panvoice.voice import run_call  # imported here so the daemon's other routes load without the voice stack

        target_session, host = body.session.strip(), body.host
        # Open the line before answering, so a session that cannot take the call fails here with its reason
        # instead of connecting the phone to a call with no one on it.
        line = _make_line(target_session, _normalize_host(host), _pancode_bin())
        try:
            manifest = await line.open()
        except (LineError, OSError) as exc:
            await line.close()
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        call_lines.add(line)
        connected = False

        async def on_connection(connection: SmallWebRTCConnection) -> None:
            nonlocal connected
            connected = True

            async def _run() -> None:
                key = (_normalize_host(host), target_session)
                try:
                    async with hub.calling(key, line):
                        # A page this session sent is the call's first line, as a tap on its push expects.
                        await run_call(connection, line, manifest, hub.unheard_pages(target_session, key[0]), hub.heard)
                except Exception:
                    logger.exception("Voice call failed for pc_id=%s", connection.pc_id)
                finally:
                    call_lines.discard(line)
                    await line.close()

            task = asyncio.create_task(_run())
            call_tasks.add(task)
            call_pcs[connection.pc_id] = (connection, task)

            def _cleanup_call(done_task: asyncio.Task[None], pc_id: str = connection.pc_id) -> None:
                call_tasks.discard(done_task)
                entry = call_pcs.get(pc_id)
                if entry is not None and entry[1] is done_task:
                    call_pcs.pop(pc_id, None)

            task.add_done_callback(_cleanup_call)

        req = SmallWebRTCRequest(sdp=body.sdp, type=body.type, pc_id=body.pc_id)
        try:
            answer = await webrtc_handler.handle_web_request(req, on_connection)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        finally:
            if not connected:
                call_lines.discard(line)
                await line.close()
        if answer is None:
            raise HTTPException(status_code=500, detail="failed to produce WebRTC answer")
        return answer

    @app.patch("/api/offer")
    async def offer_patch(body: SmallWebRTCPatchRequest) -> dict[str, str]:
        try:
            await webrtc_handler.handle_patch_request(body)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"status": "success"}

    @app.delete("/api/offer")
    async def offer_delete(pc_id: str) -> dict[str, bool]:
        entry = call_pcs.pop(pc_id, None)
        if entry is None:
            return {"closed": False}
        connection, task = entry
        if not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await task
        with suppress(Exception):
            await connection.disconnect()
        return {"closed": True}

    @app.get("/api/sessions")
    async def sessions() -> dict[str, list[dict[str, Any]]]:
        hosts: list[str | None] = [None, *_parse_csv_env("PANVOICE_HOSTS")]
        pancode = _pancode_bin()
        results = await asyncio.gather(*(list_sessions(h, pancode=pancode) for h in hosts), return_exceptions=True)
        watched_map = hub.watched_info()
        seen_keys: set[tuple[str | None, str]] = set()
        live: list[dict[str, Any]] = []
        for ssh_host, result in zip(hosts, results, strict=True):
            if isinstance(result, Exception):
                logger.warning("list_sessions failed for %s: %s", ssh_host or "local", result)
                continue
            for item in result:
                key = (_normalize_host(ssh_host), str(item["id"]))
                seen_keys.add(key)
                info = watched_map.get(key)
                attach_ok = item.get("attachAvailable")
                live.append(
                    {
                        **item,
                        "ssh_host": ssh_host,
                        "watched": info is not None,
                        "callable": info["callable"] if info is not None else (bool(attach_ok) if isinstance(attach_ok, bool) else False),
                        "watched_at": info["watched_at"] if info is not None else None,
                        "close_reason": info["close_reason"] if info is not None else None,
                        "notice": info["notice"] if info is not None else "",
                    }
                )
        for item in acp.list_active_sessions():
            key = (None, item["session_id"])
            seen_keys.add(key)
            info = watched_map.get(key)
            live.append(
                {
                    "id": item["session_id"], "ssh_host": None, "host": _LOCAL_HOSTNAME, "name": item["title"],
                    "state": "live", "surface": item["agent"], "model": acp.ADAPTERS[item["agent"]].name,
                    "cwd": item["cwd"], "phase": item["phase"], "watched": info is not None,
                    "callable": True, "watched_at": info["watched_at"] if info is not None else None,
                    "close_reason": None,
                }
            )
        for key, info in watched_map.items():
            if key not in seen_keys:
                w_host, w_session = key
                live.append(
                    {
                        "id": w_session, "ssh_host": w_host, "host": w_host or _LOCAL_HOSTNAME,
                        "state": "closed", "watched": True, "callable": info["callable"],
                        "watched_at": info["watched_at"], "close_reason": info["close_reason"],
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
            "session": entry.key[1], "host": entry.key[0],
            "role": entry.line.role, "commands": sorted(entry.manifest.commands), "notice": entry.manifest.notice,
        }

    @app.delete("/api/watch")
    async def unwatch(session: str, host: str | None = None) -> dict[str, str]:
        await hub.unwatch(session, host)
        return {"detail": "forgotten"}

    @app.get("/api/events")
    async def events(request: Request) -> StreamingResponse:
        async def stream() -> AsyncIterator[str]:
            snapshots = [*hub.open_approval_events(), *hub.open_question_events(), *hub.open_page_events()]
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
        return await _detail_action(hub.say(session_id, body.text, host=host))

    @app.post("/api/sessions/{session_id}/speak")
    async def speak(session_id: str, body: SayRequest) -> dict[str, str]:
        text = body.text.strip()
        if not text:
            raise HTTPException(status_code=422, detail="text is required")
        if not acp.speak(session_id, text):
            raise HTTPException(status_code=404, detail=f"no PanVoice-owned agent session {session_id!r}")
        return {"detail": "spoken"}

    @app.post("/api/approvals/{request_id}")
    async def approve(request_id: str, body: ApprovalDecisionRequest) -> dict[str, str]:
        return await _detail_action(hub.decide(request_id, body.allow))

    @app.post("/api/questions/{request_id}")
    async def reply_question(request_id: str, body: QuestionReplyRequest) -> dict[str, str]:
        answers = tuple(Answer(options=tuple(a.options), text=a.text) for a in body.answers)
        return await _detail_action(hub.reply(request_id, answers))

    # The voice stack is imported inside these routes, as in the offer route.
    @app.get("/api/voice")
    async def voice() -> dict[str, Any]:
        from panvoice.voice import tts

        return tts.voice_choices()

    @app.put("/api/voice")
    async def set_voice(body: VoiceRequest) -> dict[str, Any]:
        from panvoice.voice import tts

        try:
            tts.set_agent_voice(body.agent, body.voice)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return tts.voice_choices()

    @app.get("/api/voice/sample")
    async def voice_sample(voice: str) -> Response:
        from panvoice.voice import tts

        try:
            wav = await asyncio.to_thread(tts.sample, voice)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except Exception as exc:
            raise HTTPException(status_code=503, detail=f"voice engine unavailable: {exc}") from exc
        return Response(wav, media_type="audio/wav")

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

    web = _WebFiles(directory=_default_web_dir(), html=True, check_dir=False)
    # A fresh base path moves every relative import off the old, already cached URLs.
    app.mount("/assets", web, name="assets")
    app.mount("/", web, name="web")
    return app
