#!/usr/bin/env python3
"""Fake `pancode` CLI: speaks attach protocol v2 with --protocol 2, and v1 without it."""
import json
import os
import sys
import threading
import time
from pathlib import Path

ROLE_RANK = {"observer": 0, "approver": 1, "pair": 2}


def _commands_for(role: str, include_reply: bool) -> list[str]:
    cmds = ["hello", "brief"]
    if ROLE_RANK[role] >= ROLE_RANK["approver"]:
        cmds.extend(["ask", "approve", "deny", *(["reply"] if include_reply else [])])
        cmds.extend(["page.ack"] if os.environ.get("FAKE_PANCODE_ACK_FILE") else [])
    if role == "pair":
        cmds.extend(["say", "interrupt", *(["talk"] if os.environ.get("FAKE_PANCODE_TALK") == "1" else [])])
    return [*cmds, "bye"]


HELD = ("say", "interrupt", "approve", "deny", "reply")


class Control:
    """PanCode 0.9.14's single input holder, shared by every attach through a file: {"holder", "grant", "links"}."""

    def __init__(self, path: str, out) -> None:
        self.path, self.out, self.link, self.seen = Path(path), out, f"lnk-{os.getpid()}", None

    def read(self) -> dict:
        return json.loads(self.path.read_text())

    def write(self, state: dict) -> None:
        tmp = self.path.with_suffix(f".{os.getpid()}.{threading.get_ident()}")
        tmp.write_text(json.dumps(state))
        tmp.replace(self.path)

    def join(self) -> None:
        state = self.read()
        self.write({**state, "links": [*state["links"], self.link]})
        self.publish()
        threading.Thread(target=self.watch, daemon=True).start()

    def watch(self) -> None:
        while True:
            time.sleep(0.01)
            self.publish()

    def publish(self) -> None:
        state = self.read()
        if state == self.seen:
            return
        self.seen, holder = state, state["holder"]
        link = lambda i: {"linkId": i, "surface": "tui" if i == "lnk-owner" else "attach", "isOwner": i == "lnk-owner", "holdsInput": i == holder}
        self.out({"type": "control", "control": {
            "seq": time.monotonic_ns(), "sessionId": "s1", "grantState": "held" if holder else "reserved",
            "holder": link(holder) if holder else None, "you": link(self.link), "links": [link(i) for i in state["links"]],
            **({"yourGrantId": state["grant"]} if holder == self.link else {}),
            "transferTargets": [i for i in state["links"] if i != holder],
        }})

    def hand(self, target: str) -> None:
        self.write({**self.read(), "holder": target, "grant": f"g-{time.monotonic_ns()}"})

    def refusal(self, cmd: dict) -> str | None:
        state = self.read()
        if state["holder"] != self.link:
            return f"only the current input holder can {cmd['type']}"
        return None if cmd.get("grantId") == state["grant"] else f"{cmd['type']} requires the holder's current grantId"

    def leave(self) -> None:
        state = self.read()
        holder = None if state["holder"] == self.link else state["holder"]
        self.write({**state, "links": [i for i in state["links"] if i != self.link], "holder": holder})


def main() -> int:
    args = sys.argv[1:]
    if args[:2] == ["session", "list"]:
        refuse_file = os.environ.get("FAKE_PANCODE_REFUSE_FILE")
        sessions = [{"id": "s1", "state": "live", "attachAvailable": not Path(refuse_file).exists()}] if refuse_file else []
        print(json.dumps({"sessions": sessions}), flush=True)
        return 0

    if count_file := os.environ.get("FAKE_PANCODE_ATTACH_COUNT_FILE"):
        with open(count_file, "a", encoding="utf-8") as f:
            f.write("attach\n")

    if os.environ.get("FAKE_PANCODE_V1_ONLY") == "1" and "--protocol" in args:
        print("pancode session attach: unexpected flag: --protocol", file=sys.stderr, flush=True)
        return 2

    refuse_file = os.environ.get("FAKE_PANCODE_REFUSE_FILE")
    if refuse_file and Path(refuse_file).exists():
        print("pancode session attach: session is not open for attach", file=sys.stderr, flush=True)
        return 1

    protocol = int(args[args.index("--protocol") + 1]) if "--protocol" in args else 1
    role = args[args.index("--role") + 1]
    ceiling = os.environ.get("FAKE_PANCODE_CEILING", "approver")
    granted = role if ROLE_RANK[role] <= ROLE_RANK[ceiling] else ceiling
    include_reply = os.environ.get("FAKE_PANCODE_REPLY") == "1"
    emit_events = os.environ.get("FAKE_PANCODE_EMIT_EVENTS") == "1"

    def out(obj: dict) -> None:
        print(json.dumps({"v": protocol, **obj}), flush=True)

    hello: dict = {"type": "hello", "clientId": "c1", "sessionId": args[2], "role": granted}
    if protocol >= 2:
        hello["manifest"] = {"commands": _commands_for(granted, include_reply)}
    control_file = os.environ.get("FAKE_PANCODE_CONTROL_FILE")
    control = Control(control_file, out) if control_file else None
    if control:
        hello["linkId"] = control.link
        hello.setdefault("manifest", {"commands": []})["commands"] += ["control.view", "control.handover"]
    out(hello)
    if control:
        control.join()
    out({"type": "replay", "blocks": [], "omitted": 0})
    out({"type": "talk.delta", "id": "stray", "text": "Never spoken."})
    if ack_file := os.environ.get("FAKE_PANCODE_ACK_FILE"):
        # Every attach replays the same pages, as PanCode does for pages whose ack it never got; one is expired.
        now = int(time.time() * 1000)
        for page_id, urgency, expires in (("pg-low", "low", 3_600_000), ("pg-normal", "normal", 3_600_000), ("pg-high", "high", 3_600_000), ("pg-old", "normal", -1)):
            out({"type": "page", "pageId": page_id, "text": f"I need you on {page_id}.", "urgency": urgency, "ts": now, "expiresAt": now + expires})
    out({"type": "status", "status": {"phase": "streaming"}})
    out({"type": "block", "block": {"kind": "tool", "name": "bash", "args": "ls", "viaGateway": False}})
    out({"type": "block", "block": {"kind": "response", "text": "Tests are running.", "reasoning": False, "model": "m"}})
    if not os.environ.get("FAKE_PANCODE_QUIET"):
        out({"type": "approval.open", "request": {"requestId": "r1", "tool": "bash", "actionClass": "git_destructive", "origin": {"kind": "main"}, "reason": "git reset --hard", "consequence": ["Discards local changes."]}})
    if protocol >= 2 and include_reply:
        out({"type": "question.open", "request": {"requestId": "q1", "questions": [{"question": "Which branch should I target?", "header": "Target", "options": [{"label": "main", "description": "Default branch"}, {"label": "dev", "description": "Integration branch"}], "allowFreeText": True, "multiSelect": False}]}})
    if protocol >= 2 and emit_events:
        out({"type": "event", "kind": "run.completed", "payload": {"runId": "run-1", "agentId": "worker-1", "outcome": "succeeded"}})
        out({"type": "event", "kind": "run.failed", "payload": {"runId": "run-2", "agentId": "worker-2", "reason": "timeout"}})
        out({"type": "event", "kind": "job.changed", "payload": {"jobId": "job-1", "state": "running"}})

    for line in sys.stdin:
        cmd = json.loads(line)
        t = cmd["type"]
        if cmd.get("v") != protocol:
            out({"type": "error", "code": "unsupported-version", "message": "version mismatch", "command": t})
            continue
        if control and t in (*HELD, "control.handover") and (why := control.refusal(cmd)):
            out({"type": "error", "code": "forbidden", "denialCode": "not-holder", "message": why, "command": t})
            continue
        if t == "control.handover":
            # As in PanCode, a handover takes effect a little later, and a client that has left by then loses it.
            def hand(target: str = cmd["targetLinkId"]) -> None:
                control.hand(target)
                control.publish()
                out({"type": "ok", "command": "control.handover", "detail": "handed over"})

            timer = threading.Timer(0.05, hand)
            timer.daemon = True
            timer.start()
        elif t == "brief" and protocol >= 2:
            out({"type": "brief", "text": "I'm running tests."})
        elif t == "ask" and protocol >= 2:
            if ROLE_RANK[granted] < ROLE_RANK["approver"]:
                out({"type": "error", "code": "forbidden", "message": "your role cannot ask", "command": "ask"})
            elif cmd["question"] == "fail":
                out({"type": "answer", "status": "failed", "reason": "side question failed"})
            else:
                out({"type": "answer", "status": "answered", "text": f"Answer: {cmd['question']}", "truncated": False})
        elif t == "interrupt" and protocol >= 2:
            out({"type": "ok", "command": "interrupt", "detail": "cancelled"} if granted == "pair" else {"type": "error", "code": "forbidden", "message": "your role cannot interrupt", "command": "interrupt"})
        elif t == "talk":
            # "hold" streams one clause and waits for talk.cancel; "card" opens a voice-approvable approval.
            tid, text = cmd["id"], cmd["text"]
            if text == "fail":
                out({"type": "error", "id": tid, "code": "talk-failed", "message": "talk failed"})
            elif text == "hold":
                out({"type": "talk.delta", "id": tid, "text": "Let me check."})
            else:
                if text == "card":
                    out({"type": "approval.open", "request": {"requestId": "r2", "tool": "dispatch", "actionClass": "dispatch", "target": "coder", "reason": "run the tests", "consequence": []}})
                clauses = ["All quiet.", "Tests pass."]
                for clause in clauses:
                    out({"type": "talk.delta", "id": tid, "text": clause})
                out({"type": "talk.done", "id": tid, "text": " ".join(clauses), "action": "answered"})
        elif t == "talk.cancel":
            out({"type": "talk.done", "id": cmd["id"], "text": "Let me check.", "action": "steered", "turnId": "turn-9"})
            out({"type": "status", "status": {"phase": "streaming"}})
            out({"type": "block", "block": {"kind": "response", "text": "The steered turn is done.", "reasoning": False, "model": "m"}})
            out({"type": "status", "status": {"phase": "idle"}})
        elif t == "say":
            if granted != "pair":
                out({"type": "error", "code": "forbidden", "message": "your role cannot say", "command": "say"})
            else:
                out({"type": "ok", "command": "say", "detail": "turn"})
                if cmd["text"] == "card":
                    out({"type": "approval.open", "request": {"requestId": "r2", "tool": "dispatch", "actionClass": "dispatch", "target": "coder", "reason": "run the tests", "consequence": []}})
                elif cmd["text"] == "run tests":
                    out({"type": "block", "block": {"kind": "response", "text": "All 8 tests passed.", "reasoning": False, "model": "m"}})
                    out({"type": "status", "status": {"phase": "idle"}})
                elif cmd["text"] == "downgrade" and protocol >= 2:
                    granted = "observer"
                    out({"type": "role", "role": granted, "manifest": {"commands": _commands_for(granted, include_reply)}})
                elif cmd["text"] == "close_me":
                    out({"type": "bye", "reason": "operator closed"})
                    break
        elif t in ("approve", "deny"):
            out({"type": "ok", "command": t, "detail": "answered", "requestId": cmd["requestId"]})
            out({"type": "approval.closed", "requestId": cmd["requestId"], "status": "granted" if t == "approve" else "denied"})
        elif t == "reply" and protocol >= 2:
            if include_reply and ROLE_RANK[granted] >= ROLE_RANK["approver"]:
                out({"type": "ok", "command": "reply", "detail": "answered", "requestId": cmd["requestId"]})
                out({"type": "question.closed", "requestId": cmd["requestId"], "status": "answered"})
            else:
                out({"type": "error", "code": "forbidden", "message": "reply not available", "command": "reply"})
        elif t == "page.ack":
            with open(ack_file, "a", encoding="utf-8") as f:
                f.write(cmd["pageId"] + "\n")
        elif t == "bye":
            out({"type": "bye", "reason": "client left"})
            break
    if control:
        control.leave()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
