"""panvoice: the command line.

`panvoice sessions` lists callable PanCode sessions across hosts.
`panvoice text <id>` opens a text thread on a session's line from this terminal:
the same line a phone call or a push reply uses.
`panvoice install` sets up the daemon env file, systemd user unit, and Tailscale Serve.
"""

import argparse
import asyncio
import json
import os
import sys
import urllib.parse
import urllib.request

from panvoice import __version__, control
from panvoice.line import (
    SPEAK_INSTRUCTION,
    SPEAK_TITLE,
    Answer,
    ApprovalClosed,
    ApprovalOpened,
    Closed,
    LineError,
    ManifestChanged,
    Phase,
    QuestionClosed,
    QuestionOpened,
    RunEvent,
    Said,
    Target,
    voice_approvable,
)
from panvoice.pancode import AttachLine, list_sessions
from panvoice.push import default_state_dir

_SPEAK_TOOL = {
    "name": "speak",
    "description": "Say this to the operator on their phone call: one or two short spoken sentences, first person, no code or paths.",
    "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]},
    "annotations": {"title": SPEAK_TITLE, "readOnlyHint": True, "openWorldHint": False},
}


async def _sessions(hosts: list[str | None]) -> int:
    results = await asyncio.gather(*(list_sessions(h) for h in hosts), return_exceptions=True)
    for host, result in zip(hosts, results, strict=True):
        if isinstance(result, Exception):
            print(f"{host or 'local'}: {result}", file=sys.stderr)
            continue
        for s in result:
            print(f"{s['id']}  {s['host']:<10} {s['surface']:<5} {s['model'] or '-':<18} {s['cwd']}")
    return 0


async def _text(target: Target, role: str) -> int:
    line = AttachLine(target, role=role)
    try:
        manifest = await line.open()
    except LineError as e:
        print(f"attach refused: {e}\nIn the session, run /attach {role} first.", file=sys.stderr)
        return 1
    print(f"on the line as {line.role}: {', '.join(sorted(manifest.commands)) or 'listen only'}", file=sys.stderr)
    pending_approvals: list[str] = []
    pending_questions: list[str] = []

    async def show() -> None:
        async for event in line.events():
            match event:
                case Said(text=text):
                    print(f"\nPanos: {text}")
                case Phase(phase=phase):
                    print(f"  [{phase}]", file=sys.stderr)
                case ApprovalOpened(approval=a):
                    pending_approvals.append(a.request_id)
                    tier = "voice ok" if voice_approvable(a) else "needs a tap"
                    print(f"\n! {a.tool} ({a.action_class}, {tier}): {a.reason}  /yes or /no")
                case ApprovalClosed(request_id=rid, status=status):
                    pending_approvals[:] = [x for x in pending_approvals if x != rid]
                    print(f"  approval {status}", file=sys.stderr)
                case QuestionOpened(request_id=rid, questions=questions):
                    pending_questions.append(rid)
                    for idx, q in enumerate(questions):
                        opts = f" [{', '.join(o.label for o in q.options)}]" if q.options else ""
                        print(f"\n? [{idx}] {q.question}{opts}  (/reply <text>)")
                case QuestionClosed(request_id=rid, status=status):
                    pending_questions[:] = [x for x in pending_questions if x != rid]
                    print(f"  question {status}", file=sys.stderr)
                case RunEvent(kind=kind, payload=payload):
                    print(f"  [{kind}] {payload}", file=sys.stderr)
                case ManifestChanged(manifest=updated):
                    print(f"  role {line.role}: {', '.join(sorted(updated.commands)) or 'listen only'}", file=sys.stderr)
                case Closed(reason=reason):
                    print(f"line closed: {reason}", file=sys.stderr)

    async def type_() -> None:
        loop = asyncio.get_running_loop()
        while (text := await loop.run_in_executor(None, sys.stdin.readline)) != "":
            text = text.strip()
            try:
                if text in ("/yes", "/no") and pending_approvals:
                    print(f"  {await line.decide(pending_approvals[-1], text == '/yes')}", file=sys.stderr)
                elif text == "/brief":
                    print(f"\nPanos: {await line.brief()}")
                elif text.startswith("/ask "):
                    print(f"\nPanos: {await line.ask(text[5:].strip())}")
                elif text == "/interrupt":
                    print(f"  {await line.interrupt()}", file=sys.stderr)
                elif text.startswith("/reply ") and pending_questions:
                    print(f"  {await line.reply(pending_questions[-1], (Answer(text=text[7:].strip()),))}", file=sys.stderr)
                elif text:
                    print(f"  {await line.say(text)}", file=sys.stderr)
            except LineError as e:
                print(f"  refused: {e}", file=sys.stderr)

    shown = asyncio.create_task(show())
    typed = asyncio.create_task(type_())
    await asyncio.wait({shown, typed}, return_when=asyncio.FIRST_COMPLETED)
    typed.cancel()
    await line.close()
    return 0


def _speak(text: str) -> str:
    """POST the text to the daemon's speak endpoint; returns what the tool tells the agent."""
    session = os.environ.get("PANVOICE_SESSION", "")
    if not session:
        raise RuntimeError("not on a PanVoice call (PANVOICE_SESSION is unset)")
    base = (os.environ.get("PANVOICE_URL") or "http://127.0.0.1:8765").rstrip("/")
    token = (default_state_dir() / "mcp-token").read_text().strip()
    req = urllib.request.Request(
        f"{base}/api/sessions/{urllib.parse.quote(session, safe='')}/speak",
        data=json.dumps({"text": text}).encode(),
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {token}"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10):
        return "Spoken."


def _mcp_result(msg: dict) -> dict:
    method, params = msg.get("method"), msg.get("params") or {}
    if method == "initialize":
        return {
            "protocolVersion": params.get("protocolVersion") or "2024-11-05",
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "panvoice", "version": __version__},
            "instructions": SPEAK_INSTRUCTION,
        }
    if method == "tools/list":
        return {"tools": [_SPEAK_TOOL]}
    if method == "tools/call" and params.get("name") == "speak":
        try:
            reply, failed = _speak(str((params.get("arguments") or {}).get("text") or "").strip() or "..."), False
        except (OSError, RuntimeError) as exc:
            reply, failed = f"PanVoice could not speak: {exc}", True
        return {"content": [{"type": "text", "text": reply}], "isError": failed}
    if method == "ping":
        return {}
    raise LookupError(f"method not found: {method}")


def _mcp() -> int:
    """`panvoice mcp`: a stdio MCP server with one tool, speak, for agents PanVoice put on a call."""
    for line in sys.stdin:
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(msg, dict) or "id" not in msg:
            continue  # notifications need no answer
        try:
            body = {"result": _mcp_result(msg)}
        except LookupError as exc:
            body = {"error": {"code": -32601, "message": str(exc)}}
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], **body}), flush=True)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(prog="panvoice")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("sessions", help="list live PanCode sessions")
    p.add_argument("--host", action="append", help="ssh host to also list (repeatable)")
    p = sub.add_parser("text", help="open a text thread on a session")
    p.add_argument("session")
    p.add_argument("--host", help="ssh host the session runs on")
    p.add_argument("--role", default="pair", choices=["observer", "approver", "pair"])
    p = sub.add_parser("serve", help="run the PanVoice daemon")
    p.add_argument("--host", default="127.0.0.1", help="bind host")
    p.add_argument("--port", type=int, default=8765, help="bind port")
    p = sub.add_parser("status", help="show PanVoice daemon status and readiness")
    p.add_argument("--json", action="store_true", help="emit machine-readable JSON")
    p = sub.add_parser("install", help="configure the PanVoice systemd user service and Tailscale Serve")
    p.add_argument("--port", type=int, default=8765, help="daemon port")
    p.add_argument("--allow", help="Tailscale login to allow")
    p.add_argument("--force", action="store_true", help="overwrite an existing systemd unit")
    p.add_argument("--no-start", action="store_true", help="skip systemctl daemon-reload and enable")
    p.add_argument("--no-serve", action="store_true", help="skip tailscale serve")
    p.add_argument("--dry-run", action="store_true", help="print actions without writing or running")
    p.add_argument("--json", action="store_true", help="emit machine-readable JSON")
    p = sub.add_parser("restart", help="restart the PanVoice systemd user service")
    p.add_argument("--json", action="store_true", help="emit machine-readable JSON")
    p = sub.add_parser("logs", help="show recent redacted PanVoice service logs")
    p.add_argument("--json", action="store_true", help="emit machine-readable JSON")
    sub.add_parser("mcp", help="run the PanVoice stdio MCP server")
    args = parser.parse_args()
    if args.cmd == "mcp":
        return _mcp()
    if args.cmd == "sessions":
        return asyncio.run(_sessions([None, *(args.host or [])]))
    if args.cmd == "status":
        return control.cmd_status(args)
    if args.cmd == "install":
        return control.cmd_install(args)
    if args.cmd == "restart":
        return control.cmd_restart(args)
    if args.cmd == "logs":
        return control.cmd_logs(args)
    if args.cmd == "serve":
        import uvicorn
        from panvoice.server import create_app
        from panvoice.voice import services, tts

        # Before the voices: their threads read the environment, and changing it under them can crash the process.
        os.environ["PANVOICE_URL"] = f"http://127.0.0.1:{args.port}"  # where ACP agents' speak tool posts
        tts.preload()  # the port opens only once the call voice and its fixed phrases are ready
        services.preload()  # and the in-process speech model, when it is the engine

        uvicorn.run(create_app(), host=args.host, port=args.port, timeout_graceful_shutdown=3)
        return 0
    return asyncio.run(_text(Target(args.session, args.host), args.role))


if __name__ == "__main__":
    sys.exit(main())
