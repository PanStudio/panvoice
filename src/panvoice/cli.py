"""panvoice: the command line.

`panvoice sessions` lists callable PanCode sessions across hosts.
`panvoice text <id>` opens a text thread on a session's line from this terminal:
the same line a phone call or a push reply uses.
"""

import argparse
import asyncio
import sys

from panvoice.line import (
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
                    if rid in pending_approvals:
                        pending_approvals.remove(rid)
                    print(f"  approval {status}", file=sys.stderr)
                case QuestionOpened(request_id=rid, questions=questions):
                    pending_questions.append(rid)
                    for idx, q in enumerate(questions):
                        opts = f" [{', '.join(o.label for o in q.options)}]" if q.options else ""
                        print(f"\n? [{idx}] {q.question}{opts}  (/reply <text>)")
                case QuestionClosed(request_id=rid, status=status):
                    if rid in pending_questions:
                        pending_questions.remove(rid)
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
    args = parser.parse_args()
    if args.cmd == "sessions":
        return asyncio.run(_sessions([None, *(args.host or [])]))
    if args.cmd == "serve":
        import uvicorn
        from panvoice.server import create_app

        uvicorn.run(
            create_app(),
            host=args.host,
            port=args.port,
            timeout_graceful_shutdown=3,
        )
        return 0
    return asyncio.run(_text(Target(args.session, args.host), args.role))


if __name__ == "__main__":
    sys.exit(main())
