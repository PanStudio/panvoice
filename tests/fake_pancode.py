#!/usr/bin/env python3
"""Fake `pancode session attach <id> --role R --json`: attach protocol v1 on stdio, host ceiling = approver."""
import json
import sys


def out(o):
    print(json.dumps({"v": 1, **o}), flush=True)


args = sys.argv[1:]
role = args[args.index("--role") + 1]
granted = role if role in ("observer", "approver") else "approver"
out({"type": "hello", "clientId": "c1", "sessionId": args[2], "role": granted})
out({"type": "replay", "blocks": [], "omitted": 0})
out({"type": "status", "status": {"phase": "streaming"}})
out({"type": "block", "block": {"kind": "tool", "name": "bash", "args": "ls", "viaGateway": False}})
out({"type": "block", "block": {"kind": "response", "text": "Tests are running.", "reasoning": False, "model": "m"}})
out({"type": "approval.open", "request": {"requestId": "r1", "tool": "bash", "actionClass": "git_destructive",
     "origin": {"kind": "main"}, "reason": "git reset --hard", "consequence": ["Discards local changes."]}})
for line in sys.stdin:
    cmd = json.loads(line)
    t = cmd["type"]
    if t == "say":
        out({"type": "error", "code": "role", "message": "your role cannot say", "command": "say"})
    elif t in ("approve", "deny"):
        out({"type": "ok", "command": t, "detail": "answered", "requestId": cmd["requestId"]})
        out({"type": "approval.closed", "requestId": cmd["requestId"], "status": "granted" if t == "approve" else "denied"})
    elif t == "bye":
        out({"type": "bye", "reason": "client left"})
        break
