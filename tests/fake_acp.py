#!/usr/bin/env python3
"""Minimal fake ACP JSON-RPC 2.0 agent over stdio for unit tests.

Prompt triggers:
- "perm:<kind>" requests permission for a toolCall with the given ACP kind
  (or omits kind when <kind> is "missing"), then completes after the client decides.
- "plan" emits a plan update, a tool_call, and a two-chunk response.
- "slow" streams a chunk and waits until session/cancel arrives, then returns stopReason="cancelled".
- "fail" returns stopReason="refusal".
- "error" returns a JSON-RPC error on session/prompt.
- Anything else streams a two-chunk reply and returns stopReason="end_turn".
"""

import json
import os
import sys
import threading
import time

_WRITE_LOCK = threading.Lock()
_CANCEL_EVENT = threading.Event()
_PERM_LOCK = threading.Lock()
_PERM_WAITERS: dict[int, tuple[threading.Event, dict]] = {}
_NEXT_AGENT_REQ_ID = 100
_MODE = "auto"


def emit(obj: dict) -> None:
    with _WRITE_LOCK:
        sys.stdout.write(json.dumps(obj) + "\n")
        sys.stdout.flush()


def notify_update(session_id: str, update: dict) -> None:
    emit({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": update}})


def request_permission(session_id: str, kind: str | None) -> dict:
    global _NEXT_AGENT_REQ_ID
    with _PERM_LOCK:
        _NEXT_AGENT_REQ_ID += 1
        req_id = _NEXT_AGENT_REQ_ID
        ev = threading.Event()
        holder: dict = {}
        _PERM_WAITERS[req_id] = (ev, holder)

    tool_call: dict = {
        "toolCallId": f"tc-{req_id}",
        "name": "FakeTool",
        "title": f"Run fake {kind or 'missing'} action",
        "status": "pending",
        "locations": [{"path": "/tmp/fake.txt"}],
    }
    if kind is not None:
        tool_call["kind"] = kind

    emit(
        {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "session/request_permission",
            "params": {
                "sessionId": session_id,
                "toolCall": tool_call,
                "options": [
                    {"optionId": "opt-allow-once", "name": "Allow once", "kind": "allow_once"},
                    {"optionId": "opt-allow-always", "name": "Allow always", "kind": "allow_always"},
                    {"optionId": "opt-reject-once", "name": "Reject once", "kind": "reject_once"},
                ],
            },
        }
    )
    ev.wait(timeout=10.0)
    with _PERM_LOCK:
        _PERM_WAITERS.pop(req_id, None)
    return holder.get("response", {})


def handle_prompt(rpc_id: int, params: dict) -> None:
    session_id = params["sessionId"]
    blocks = params.get("prompt", [])
    text = " ".join(b.get("text", "") for b in blocks if isinstance(b, dict)).strip()
    _CANCEL_EVENT.clear()

    if text == "error":
        emit({"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32000, "message": "boom"}})
        return

    if text == "fail":
        notify_update(
            session_id,
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Cannot do that."}},
        )
        emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "refusal"}})
        return

    if text == "slow":
        notify_update(
            session_id,
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Starting long work..."}},
        )
        cancelled = _CANCEL_EVENT.wait(timeout=10.0)
        stop = "cancelled" if cancelled else "end_turn"
        emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": stop}})
        return

    if text == "plan":
        notify_update(
            session_id,
            {"sessionUpdate": "plan", "entries": [{"content": "Inspect files", "status": "in_progress"}]},
        )
        notify_update(
            session_id,
            {
                "sessionUpdate": "tool_call",
                "toolCallId": "tc-plan-1",
                "name": "Read",
                "kind": "read",
                "status": "in_progress",
                "title": "Read README",
            },
        )
        notify_update(
            session_id,
            {"sessionUpdate": "tool_call_update", "toolCallId": "tc-plan-1", "status": "completed"},
        )
        notify_update(
            session_id,
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Plan complete. "}},
        )
        notify_update(
            session_id,
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "All files checked."}},
        )
        emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "end_turn"}})
        return

    if text.startswith("perm:"):
        raw_kind = text.split(":", 1)[1].strip()
        kind = None if raw_kind == "missing" else raw_kind
        notify_update(
            session_id,
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Requesting permission."}},
        )
        resp = request_permission(session_id, kind)
        outcome = resp.get("result", {}).get("outcome", {})
        chosen = outcome.get("optionId") or outcome.get("outcome") or "none"
        notify_update(
            session_id,
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"Decision was {chosen}."}},
        )
        stop = "cancelled" if chosen == "cancelled" else "end_turn"
        emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": stop}})
        return

    # Default reply: multiple chunks for one completed message.
    notify_update(
        session_id,
        {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"Echo ({_MODE}): "}},
    )
    time.sleep(0.01)
    notify_update(
        session_id,
        {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"{text}."}},
    )
    emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "end_turn"}})


def main() -> None:
    global _MODE
    load_only = os.environ.get("FAKE_ACP_LOAD_ONLY") == "1"
    session_counter = 0

    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        msg = json.loads(raw)

        # Response to an agent->client request (session/request_permission).
        if "id" in msg and "method" not in msg:
            with _PERM_LOCK:
                entry = _PERM_WAITERS.get(msg["id"])
            if entry is not None:
                ev, holder = entry
                holder["response"] = msg
                ev.set()
            continue

        method = msg.get("method")
        params = msg.get("params") or {}
        rpc_id = msg.get("id")

        if method == "initialize":
            session_caps = {"list": {}} if load_only else {"list": {}, "resume": {}}
            emit(
                {
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "result": {
                        "protocolVersion": 1,
                        "agentInfo": {"name": "fake-acp", "version": "0.1.0"},
                        "agentCapabilities": {
                            "loadSession": True,
                            "sessionCapabilities": session_caps,
                        },
                    },
                }
            )
        elif method == "session/new":
            session_counter += 1
            sid = f"fake-sess-{session_counter}"
            emit(
                {
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "result": {
                        "sessionId": sid,
                        "modes": {
                            "currentModeId": _MODE,
                            "availableModes": [
                                {"id": "default", "name": "Manual"},
                                {"id": "auto", "name": "Auto"},
                            ],
                        },
                    },
                }
            )
        elif method == "session/set_mode":
            _MODE = str(params.get("modeId") or _MODE)
            emit({"jsonrpc": "2.0", "id": rpc_id, "result": {}})
        elif method == "session/list":
            cwd = params.get("cwd", "")
            emit(
                {
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "result": {
                        "sessions": [
                            {
                                "sessionId": "hist-1",
                                "cwd": cwd,
                                "title": "Prior session",
                                "updatedAt": "2026-12-10T12:00:00Z",
                            }
                        ]
                    },
                }
            )
        elif method == "session/resume":
            emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"sessionId": params["sessionId"]}})
        elif method == "session/load":
            sid = params["sessionId"]
            notify_update(
                sid,
                {"sessionUpdate": "user_message_chunk", "content": {"type": "text", "text": "Old prompt"}},
            )
            notify_update(
                sid,
                {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Old answer."}},
            )
            notify_update(
                sid,
                {"sessionUpdate": "user_message_chunk", "content": {"type": "text", "text": "Latest prompt"}},
            )
            notify_update(
                sid,
                {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": "Latest historical reply. Second sentence."},
                },
            )
            emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"sessionId": sid}})
        elif method == "session/prompt":
            threading.Thread(target=handle_prompt, args=(rpc_id, params), daemon=True).start()
        elif method == "session/cancel":
            _CANCEL_EVENT.set()
        elif rpc_id is not None:
            emit({"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32601, "message": f"unknown {method}"}})


if __name__ == "__main__":
    main()
