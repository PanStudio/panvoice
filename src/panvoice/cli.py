"""panvoice: the command line.

`panvoice sessions` lists callable PanCode sessions across hosts.
`panvoice text <id>` opens a text thread on a session's line from this terminal:
the same line a phone call or a push reply uses.
`panvoice install` sets up the daemon env file, systemd user unit, and Tailscale Serve.
"""

import argparse
import asyncio
import getpass
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request
from pathlib import Path

from panvoice.line import (
    SPEAK_INSTRUCTION,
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

_DEFAULT_LEMONADE_URL = "http://127.0.0.1:13305/api/v1"
_SPEAK_TOOL = {
    "name": "speak",
    "description": "Say this to the operator on their phone call: one or two short spoken sentences, first person, no code or paths.",
    "inputSchema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]},
    "annotations": {"title": "Speak to the operator", "readOnlyHint": True, "openWorldHint": False},
}
_WSL_TAILSCALE = Path("/mnt/c/Program Files/Tailscale/tailscale.exe")


def _find_tailscale() -> str | None:
    return shutil.which("tailscale") or shutil.which("tailscale.exe") or (str(_WSL_TAILSCALE) if _WSL_TAILSCALE.is_file() else None)


def _tailscale_status(ts_bin: str) -> tuple[str | None, str | None]:
    proc = subprocess.run([ts_bin, "status", "--json"], capture_output=True, text=True, timeout=10)
    if proc.returncode != 0:
        return None, None
    data = json.loads(proc.stdout)
    self_info = data.get("Self") or {}
    login = (data.get("User") or {}).get(str(self_info.get("UserID", "")), {}).get("LoginName") or None
    return login, (self_info.get("DNSName") or "").rstrip(".") or None


def _serve_url(ts_bin: str, port: int, dns_name: str | None) -> str | None:
    proc = subprocess.run([ts_bin, "serve", "status", "--json"], capture_output=True, text=True, timeout=10)
    target = f"http://127.0.0.1:{port}"
    if proc.returncode == 0 and proc.stdout.strip():
        for host_port, cfg in ((json.loads(proc.stdout) or {}).get("Web") or {}).items():
            if any((h or {}).get("Proxy") == target for h in ((cfg or {}).get("Handlers") or {}).values()):
                return f"https://{host_port.removesuffix(':443')}"
    return f"https://{dns_name}" if dns_name else None


def _render_env(existing: str, updates: dict[str, str]) -> str:
    seen: set[str] = set()
    out: list[str] = []
    for line in existing.splitlines():
        k, sep, _ = line.partition("=")
        k = k.strip()
        if sep and k in updates and not k.startswith("#"):
            out.append(f"{k}={updates[k]}")
            seen.add(k)
        else:
            out.append(line)
    return "\n".join([*out, *(f"{k}={v}" for k, v in updates.items() if k not in seen)]) + "\n"


def _write_file(path: Path, text: str, mode: int, dir_mode: int | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if dir_mode is not None:
        os.chmod(path.parent, dir_mode)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
        os.replace(tmp, path)
    except Exception:
        Path(tmp).unlink(missing_ok=True)
        raise


def _preflight() -> None:
    print("Preflight:")
    for name, fix in (
        ("pancode", "install PanCode and add it to PATH"),
        ("claude-agent-acp", "npm install -g @zed-industries/claude-agent-acp"),
        ("codex-acp", "npm install -g @zed-industries/codex-acp"),
        ("opencode", "optional; install opencode for OpenCode ACP sessions"),
    ):
        found = shutil.which(name)
        print(f"  {name}: ok ({found})" if found else f"  {name}: missing ({fix})")
    lemonade = (os.environ.get("PANVOICE_LEMONADE_URL") or _DEFAULT_LEMONADE_URL).rstrip("/")
    try:
        urllib.request.urlopen(f"{lemonade}/models", timeout=2).close()
        print(f"  lemonade: ok ({lemonade})")
    except OSError:
        print(f"  lemonade: missing (start Lemonade at {lemonade} or set PANVOICE_LEMONADE_URL)")
    user = os.environ.get("USER") or getpass.getuser()
    linger = subprocess.run(["loginctl", "show-user", user, "-p", "Linger"], capture_output=True, text=True)
    print("  linger: ok (Linger=yes)" if linger.returncode == 0 and "Linger=yes" in linger.stdout else f"  linger: missing (run: loginctl enable-linger {user})")


def _run_checked(cmd: list[str]) -> int:
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        print(f"{shlex.join(cmd)} failed: {proc.stderr.strip()}", file=sys.stderr)
    return proc.returncode


def _install(args: argparse.Namespace) -> int:
    ts_bin = _find_tailscale()
    detected_login, dns_name = _tailscale_status(ts_bin) if ts_bin else (None, None)
    login = args.allow or detected_login
    if not login:
        print("Could not find tailscale or detect your tailnet login; pass --allow <login> or install Tailscale.", file=sys.stderr)
        return 1
    cfg = Path(os.environ.get("XDG_CONFIG_HOME") or (Path.home() / ".config"))
    env_path, unit_path = cfg / "panvoice" / "env", cfg / "systemd" / "user" / "panvoice.service"
    if unit_path.exists() and not args.force:
        print(f"Refusing to overwrite existing unit at {unit_path}; pass --force to replace it.", file=sys.stderr)
        return 1
    exe = os.path.abspath(sys.argv[0])  # the console script that is running, from a uv tool or a checkout venv
    env_text = _render_env(env_path.read_text(encoding="utf-8") if env_path.exists() else "", {"PANVOICE_ALLOW": login, "PATH": os.environ.get("PATH", "")})
    unit_text = (
        f"[Unit]\nDescription=PanVoice daemon\nAfter=network-online.target\n\n"
        f"[Service]\nType=simple\nEnvironmentFile={env_path}\nExecStart={exe} serve --port {args.port}\n"
        f"Restart=on-failure\nRestartSec=2\nKillMode=control-group\nUMask=0077\n\n"
        f"[Install]\nWantedBy=default.target\n"
    )
    sys_cmds = (["systemctl", "--user", "daemon-reload"], ["systemctl", "--user", "enable", "--now", "panvoice.service"])
    serve_cmd = [ts_bin or "tailscale", "serve", "--bg", f"http://127.0.0.1:{args.port}"]
    if args.dry_run:
        print(f"[dry-run] write {env_path} (0600)\n[dry-run] write {unit_path} (0644)")
        for cmd in (() if args.no_start else sys_cmds) + (() if args.no_serve else (serve_cmd,)):
            print(f"[dry-run] run: {shlex.join(cmd)}")
        if not args.no_serve and dns_name:
            print(f"[dry-run] url: https://{dns_name}")
        _preflight()
        return 0
    _write_file(env_path, env_text, 0o600, dir_mode=0o700)
    _write_file(unit_path, unit_text, 0o644)
    print(f"Wrote {env_path}\nWrote {unit_path}")
    for cmd in () if args.no_start else sys_cmds:
        if rc := _run_checked(cmd):
            return rc
    _preflight()
    if not args.no_serve:
        if not ts_bin:
            print("Tailscale CLI not found; skipped tailscale serve.", file=sys.stderr)
            return 1
        if rc := _run_checked(serve_cmd):
            return rc
        if url := _serve_url(ts_bin, args.port, dns_name):
            print(f"Ready: {url}")
    return 0


async def _sessions(hosts: list[str | None]) -> int:
    results = await asyncio.gather(*(list_sessions(h) for h in hosts), return_exceptions=True)
    for host, result in zip(hosts, results):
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
            "serverInfo": {"name": "panvoice", "version": "0.1.0"},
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
    p = sub.add_parser("install", help="configure the PanVoice systemd user service and Tailscale Serve")
    p.add_argument("--port", type=int, default=8765, help="daemon port")
    p.add_argument("--allow", help="Tailscale login to allow")
    p.add_argument("--force", action="store_true", help="overwrite an existing systemd unit")
    p.add_argument("--no-start", action="store_true", help="skip systemctl daemon-reload and enable")
    p.add_argument("--no-serve", action="store_true", help="skip tailscale serve")
    p.add_argument("--dry-run", action="store_true", help="print actions without writing or running")
    sub.add_parser("mcp", help="run the PanVoice stdio MCP server")
    args = parser.parse_args()
    if args.cmd == "mcp":
        return _mcp()
    if args.cmd == "sessions":
        return asyncio.run(_sessions([None, *(args.host or [])]))
    if args.cmd == "install":
        return _install(args)
    if args.cmd == "serve":
        import uvicorn
        from panvoice.server import create_app
        from panvoice.voice import services, tts

        tts.preload()  # the port opens only once the call voice and its fixed phrases are ready
        services.preload()  # and the in-process speech model, when it is the engine

        os.environ["PANVOICE_URL"] = f"http://127.0.0.1:{args.port}"  # where ACP agents' speak tool posts
        uvicorn.run(create_app(), host=args.host, port=args.port, timeout_graceful_shutdown=3)
        return 0
    return asyncio.run(_text(Target(args.session, args.host), args.role))


if __name__ == "__main__":
    sys.exit(main())
