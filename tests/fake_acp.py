#!/usr/bin/env python3
"""Minimal fake ACP JSON-RPC 2.0 agent over stdio for unit tests."""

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


def notify_chunk(session_id: str, text: str) -> None:
    notify_update(session_id, {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text}})


def request_permission(session_id: str, kind: str | None) -> dict:
    global _NEXT_AGENT_REQ_ID
    with _PERM_LOCK:
        _NEXT_AGENT_REQ_ID += 1
        req_id = _NEXT_AGENT_REQ_ID
        ev, holder = threading.Event(), {}
        _PERM_WAITERS[req_id] = (ev, holder)

    tool_call: dict = {
        "toolCallId": f"tc-{req_id}", "name": "FakeTool", "title": f"Run fake {kind or 'missing'} action",
        "status": "pending", "locations": [{"path": "/tmp/fake.txt"}],
    }
    if kind is not None:
        tool_call["kind"] = kind
    if kind == "execute":
        tool_call["rawInput"] = {"command": "pytest -q"}
    emit({
        "jsonrpc": "2.0", "id": req_id, "method": "session/request_permission",
        "params": {
            "sessionId": session_id, "toolCall": tool_call,
            "options": [
                {"optionId": "opt-allow-once", "name": "Allow once", "kind": "allow_once"},
                {"optionId": "opt-allow-always", "name": "Allow always", "kind": "allow_always"},
                {"optionId": "opt-reject-once", "name": "Reject once", "kind": "reject_once"},
            ],
        },
    })
    ev.wait(timeout=10.0)
    with _PERM_LOCK:
        _PERM_WAITERS.pop(req_id, None)
    return holder.get("response", {})


def handle_prompt(rpc_id: int, params: dict) -> None:
    sid = params["sessionId"]
    text = " ".join(b.get("text", "") for b in params.get("prompt", []) if isinstance(b, dict)).strip()
    _CANCEL_EVENT.clear()

    if text == "error":
        return emit({"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32000, "message": "boom"}})
    if text == "fail":
        notify_chunk(sid, "Cannot do that.")
        return emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "refusal"}})
    if text == "slow":
        notify_chunk(sid, "Starting long work...")
        stop = "cancelled" if _CANCEL_EVENT.wait(timeout=10.0) else "end_turn"
        return emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": stop}})
    if text == "plan":
        notify_update(sid, {"sessionUpdate": "plan", "entries": [{"content": "Inspect files", "status": "in_progress"}]})
        notify_update(sid, {"sessionUpdate": "tool_call", "toolCallId": "tc-plan-1", "name": "Read", "kind": "read", "status": "in_progress", "title": "Read README"})
        notify_update(sid, {"sessionUpdate": "tool_call_update", "toolCallId": "tc-plan-1", "status": "completed"})
        notify_chunk(sid, "Plan complete. ")
        notify_chunk(sid, "All files checked.")
        return emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "end_turn"}})
    if text.startswith("perm:"):
        raw_kind = text.split(":", 1)[1].strip()
        notify_chunk(sid, "Requesting permission.")
        resp = request_permission(sid, None if raw_kind == "missing" else raw_kind)
        outcome = resp.get("result", {}).get("outcome", {})
        chosen = outcome.get("optionId") or outcome.get("outcome") or "none"
        notify_chunk(sid, f"Decision was {chosen}.")
        return emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "cancelled" if chosen == "cancelled" else "end_turn"}})

    notify_chunk(sid, f"Echo ({_MODE}): ")
    time.sleep(0.01)
    notify_chunk(sid, f"{text}.")
    emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "end_turn"}})


def main() -> None:
    global _MODE
    fail_set_mode = os.environ.get("FAKE_ACP_FAIL_SET_MODE") == "1"
    load_only = os.environ.get("FAKE_ACP_LOAD_ONLY") == "1"  # as Copilot: no resume, and load replays the history
    session_counter = 0

    for raw in sys.stdin:
        if not (raw := raw.strip()):
            continue
        msg = json.loads(raw)
        if "id" in msg and "method" not in msg:
            with _PERM_LOCK:
                entry = _PERM_WAITERS.get(msg["id"])
            if entry is not None:
                entry[1]["response"] = msg
                entry[0].set()
            continue

        method, params, rpc_id = msg.get("method"), msg.get("params") or {}, msg.get("id")
        if method == "initialize":
            emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"protocolVersion": 1, "agentInfo": {"name": "fake-acp", "version": "0.1.0"}, "agentCapabilities": {"loadSession": True, "sessionCapabilities": {"list": {}} if load_only else {"list": {}, "resume": {}}}}})
        elif method == "session/new":
            session_counter += 1
            emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"sessionId": f"fake-sess-{session_counter}", "modes": {"currentModeId": _MODE, "availableModes": [{"id": "default", "name": "Manual"}, {"id": "read-only", "name": "Ask for approval"}, {"id": "auto", "name": "Auto"}]}}})
        elif method == "session/set_mode":
            if fail_set_mode:
                emit({"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32000, "message": "mode switch refused"}})
            else:
                _MODE = str(params.get("modeId") or _MODE)
                emit({"jsonrpc": "2.0", "id": rpc_id, "result": {}})
        elif method == "session/list":
            emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"sessions": [{"sessionId": "hist-1", "cwd": params.get("cwd", ""), "title": "Prior session", "updatedAt": "2026-12-10T12:00:00Z"}]}})
        elif method == "session/load" and load_only:
            notify_chunk(params["sessionId"], "An old answer.")
            notify_update(params["sessionId"], {"sessionUpdate": "tool_call", "toolCallId": "old", "kind": "read", "title": "Old read"})
            notify_chunk(params["sessionId"], "Another old answer.")
            emit({"jsonrpc": "2.0", "id": rpc_id, "result": {}})
        elif method == "session/resume" and not load_only:
            emit({"jsonrpc": "2.0", "id": rpc_id, "result": {"sessionId": params["sessionId"]}})
        elif method == "session/prompt":
            threading.Thread(target=handle_prompt, args=(rpc_id, params), daemon=True).start()
        elif method == "session/cancel":
            _CANCEL_EVENT.set()
        elif rpc_id is not None:
            emit({"jsonrpc": "2.0", "id": rpc_id, "error": {"code": -32601, "message": f"unknown {method}"}})


if __name__ == "__main__":
    main()
