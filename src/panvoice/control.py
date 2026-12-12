"""Machine-readable status and lifecycle control for the PanVoice daemon."""

from __future__ import annotations

import argparse
import getpass
import json
import os
import re
import shlex
import shutil
import socket
import subprocess
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from panvoice import __version__
from panvoice.push import default_state_dir, write_private_file

_SCHEMA_VERSION = 1
_UNIT_NAME = "panvoice.service"
_DEFAULT_PORT = 8765
_DEFAULT_LEMONADE_URL = "http://127.0.0.1:13305/api/v1"
_WSL_TAILSCALE = Path("/mnt/c/Program Files/Tailscale/tailscale.exe")
_SUBPROCESS_TIMEOUT = 10.0
_ACTION_TIMEOUT = 15.0
_REACHABLE_TIMEOUT = 0.5
_LOGS_LIMIT = 50
_JOURNAL_FIELDS = (
    "__REALTIME_TIMESTAMP,PRIORITY,SYSLOG_IDENTIFIER,CODE_FUNC,MESSAGE_ID,UNIT,USER_UNIT,MESSAGE"
)
_DAEMON_STATES = frozenset(
    {"active", "inactive", "failed", "activating", "deactivating", "unknown", "not-installed"}
)
_PRIORITIES = {
    "0": "emerg",
    "1": "alert",
    "2": "crit",
    "3": "err",
    "4": "warn",
    "5": "notice",
    "6": "info",
    "7": "debug",
}
_MESSAGE_ID_SUMMARIES = {
    "7d4958e842da4a758f6c1cdc7b36dcc5": "service starting",
    "39f53479d3a045ac8e11786248231fbf": "service started",
    "be02cf6855d2428ba40df7e9d022f03d": "service failed",
    "de5b426a63be47a7b6ac3eaac82e2f6f": "service stopping",
    "9d1aaa27d60140bd96365438aad20286": "service stopped",
    "d34d037fff1847e6ae669a370e694725": "service reloading",
    "7b05ebc668384222baa8881179cfda54": "service reloaded",
    "5eb03494b6584870a536b337290809b3": "service restart scheduled",
}
_LIFECYCLE_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"Starting (?:PanVoice daemon|panvoice\.service(?: - PanVoice daemon)?)\.{0,3}"), "service starting"),
    (re.compile(r"Started (?:PanVoice daemon|panvoice\.service(?: - PanVoice daemon)?)\.?"), "service started"),
    (re.compile(r"Stopping (?:PanVoice daemon|panvoice\.service(?: - PanVoice daemon)?)\.{0,3}"), "service stopping"),
    (re.compile(r"Stopped (?:PanVoice daemon|panvoice\.service(?: - PanVoice daemon)?)\.?"), "service stopped"),
    (re.compile(r"Reloading (?:PanVoice daemon|panvoice\.service(?: - PanVoice daemon)?)\.{0,3}"), "service reloading"),
    (re.compile(r"Reloaded (?:PanVoice daemon|panvoice\.service(?: - PanVoice daemon)?)\.?"), "service reloaded"),
    (re.compile(r"panvoice\.service: Deactivated successfully\."), "service deactivated"),
    (
        re.compile(r"panvoice\.service: Main process exited, code=[a-zA-Z0-9_-]+, status=[0-9A-Za-z/_-]+"),
        "service exited",
    ),
    (re.compile(r"panvoice\.service: Failed with result '[a-zA-Z0-9_-]+'\."), "service failed"),
    (
        re.compile(r"panvoice\.service: Scheduled restart job, restart counter is at \d+\."),
        "service restart scheduled",
    ),
    (
        re.compile(r"panvoice\.service: Consumed [0-9.]+(?:us|ms|s|min|h) CPU time(?:, [0-9.]+[A-Z]+ memory peak)?\."),
        "service resources summary",
    ),
    (re.compile(r"(?:INFO:\s+)?Started server process \[\d+\]"), "server process started"),
    (re.compile(r"(?:INFO:\s+)?Waiting for application startup\."), "server starting"),
    (re.compile(r"(?:INFO:\s+)?Application startup complete\."), "server ready"),
    (
        re.compile(r"(?:INFO:\s+)?Uvicorn running on http://(?:127\.0\.0\.1|localhost|\[::1\]):\d+ \(Press CTRL\+C to quit\)"),
        "server listening",
    ),
    (re.compile(r"(?:INFO:\s+)?Shutting down"), "server shutting down"),
    (re.compile(r"(?:INFO:\s+)?Waiting for application shutdown\."), "server shutting down"),
    (re.compile(r"(?:INFO:\s+)?Application shutdown complete\."), "server stopped"),
    (re.compile(r"(?:INFO:\s+)?Finished server process \[\d+\]"), "server process exited"),
)


def _envelope(ok: bool, error: str | None = None, **extra: Any) -> dict[str, Any]:
    return {"v": _SCHEMA_VERSION, "ok": ok, "version": __version__, "error": error, **extra}


def _emit_json(payload: dict[str, Any]) -> int:
    print(json.dumps(payload))
    return 0 if payload["ok"] else 1


def _clean_error(text: str, limit: int = 200) -> str:
    first = next((line.strip() for line in text.splitlines() if line.strip()), "")
    compact = " ".join(first.split())
    return compact[:limit] if len(compact) > limit else compact


def _is_file(path: Path) -> bool:
    try:
        return path.is_file()
    except OSError:
        return False


def _path_exists(path: Path) -> bool:
    try:
        return path.exists() or path.is_symlink()
    except OSError:
        return False


def _config_paths() -> tuple[Path, Path]:
    cfg = Path(os.environ.get("XDG_CONFIG_HOME") or (Path.home() / ".config"))
    return cfg / "panvoice" / "env", cfg / "systemd" / "user" / _UNIT_NAME


def _find_tailscale() -> str | None:
    return (
        shutil.which("tailscale")
        or shutil.which("tailscale.exe")
        or (str(_WSL_TAILSCALE) if _is_file(_WSL_TAILSCALE) else None)
    )


def _run_cmd(cmd: list[str], timeout: float = _SUBPROCESS_TIMEOUT) -> tuple[int | None, str, str, str | None]:
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    except FileNotFoundError:
        return None, "", "", f"{cmd[0]} not found"
    except PermissionError:
        return None, "", "", f"{cmd[0]} is not executable"
    except subprocess.TimeoutExpired:
        return None, "", "", f"{shlex.join(cmd)} timed out"
    except OSError as exc:
        return None, "", "", f"{cmd[0]} failed: {_clean_error(str(exc))}"
    return proc.returncode, proc.stdout, proc.stderr, None


def _tailscale_status(ts_bin: str) -> tuple[str | None, str | None]:
    rc, stdout, _stderr, err = _run_cmd([ts_bin, "status", "--json"], timeout=_SUBPROCESS_TIMEOUT)
    if err is not None or rc != 0 or not stdout.strip():
        return None, None
    try:
        data = json.loads(stdout)
    except ValueError:
        return None, None
    if not isinstance(data, dict):
        return None, None
    self_info = data.get("Self")
    if not isinstance(self_info, dict):
        self_info = {}
    users = data.get("User")
    user_entry = users.get(str(self_info.get("UserID", ""))) if isinstance(users, dict) else None
    login = user_entry.get("LoginName") if isinstance(user_entry, dict) else None
    dns_raw = self_info.get("DNSName")
    dns_name = dns_raw.rstrip(".") if isinstance(dns_raw, str) and dns_raw.rstrip(".") else None
    return (login if isinstance(login, str) and login else None), dns_name


def _proxy_matches_port(proxy: object, port: int) -> bool:
    if not isinstance(proxy, str):
        return False
    try:
        parsed = urllib.parse.urlparse(proxy.strip())
    except ValueError:
        return False
    return (
        parsed.scheme == "http"
        and parsed.hostname in {"127.0.0.1", "localhost", "::1"}
        and parsed.port == port
        and parsed.path in {"", "/"}
        and not parsed.query
        and not parsed.fragment
    )


def _verified_serve_url(ts_bin: str | None, port: int) -> str | None:
    if not ts_bin:
        return None
    rc, stdout, _stderr, err = _run_cmd([ts_bin, "serve", "status", "--json"], timeout=_SUBPROCESS_TIMEOUT)
    if err is not None or rc != 0 or not stdout.strip():
        return None
    try:
        data = json.loads(stdout)
    except ValueError:
        return None
    if not isinstance(data, dict):
        return None
    web = data.get("Web")
    if not isinstance(web, dict):
        return None
    for host_port, cfg in web.items():
        if not isinstance(host_port, str) or not host_port.strip() or not isinstance(cfg, dict):
            continue
        handlers = cfg.get("Handlers")
        if not isinstance(handlers, dict):
            continue
        root = handlers.get("/")
        if isinstance(root, dict) and _proxy_matches_port(root.get("Proxy"), port):
            return f"https://{host_port.strip().removesuffix(':443')}"
    return None


def _unit_port(unit_path: Path) -> int:
    if not _is_file(unit_path):
        return _DEFAULT_PORT
    try:
        raw_text = unit_path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return _DEFAULT_PORT
    lines: list[str] = []
    pending = ""
    for raw_line in raw_text.splitlines():
        stripped = raw_line.strip()
        if not pending and (not stripped or stripped.startswith(("#", ";"))):
            continue
        if stripped.endswith("\\"):
            pending += stripped[:-1] + " "
        else:
            lines.append((pending + stripped).strip())
            pending = ""
    if pending:
        lines.append(pending.strip())

    in_service = False
    for line in lines:
        if line.startswith("[") and line.endswith("]"):
            in_service = line == "[Service]"
            continue
        if not in_service:
            continue
        key, sep, value = line.partition("=")
        if not sep or key.strip() != "ExecStart" or not value.strip():
            continue
        try:
            tokens = shlex.split(value.strip())
        except ValueError:
            continue
        for idx, tok in enumerate(tokens):
            raw_port: str | None = None
            if tok == "--port" and idx + 1 < len(tokens):
                raw_port = tokens[idx + 1]
            elif tok.startswith("--port="):
                raw_port = tok.split("=", 1)[1]
            if raw_port is None:
                continue
            try:
                port = int(raw_port)
            except ValueError:
                continue
            if 1 <= port <= 65535:
                return port
    return _DEFAULT_PORT


def _daemon_state(systemctl_bin: str | None, unit_present: bool) -> str:
    if systemctl_bin is None:
        return "unknown" if unit_present else "not-installed"
    _rc, stdout, _stderr, err = _run_cmd([systemctl_bin, "--user", "is-active", _UNIT_NAME], timeout=_SUBPROCESS_TIMEOUT)
    if err is not None:
        return "unknown" if unit_present else "not-installed"
    first = next((line.strip().lower() for line in stdout.splitlines() if line.strip()), "")
    if first == "reloading":
        first = "activating"
    if first == "not-found":
        return "not-installed"
    if first == "inactive":
        return "inactive" if unit_present else "not-installed"
    if first in _DAEMON_STATES:
        return first
    return "unknown" if unit_present else "not-installed"


def _port_reachable(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=_REACHABLE_TIMEOUT):
            return True
    except OSError:
        return False


def _load_watched() -> list[dict[str, str | None]]:
    watched_path = default_state_dir() / "watched.json"
    if not _is_file(watched_path):
        return []
    try:
        raw = json.loads(watched_path.read_text(encoding="utf-8", errors="replace"))
    except (OSError, ValueError):
        return []
    if not isinstance(raw, list):
        return []
    seen: set[tuple[str, str | None]] = set()
    items: list[dict[str, str | None]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        raw_session = item.get("session")
        if not isinstance(raw_session, str) or not raw_session.strip():
            continue
        session = raw_session.strip()
        raw_host = item.get("host")
        host = (
            raw_host.strip()
            if isinstance(raw_host, str) and raw_host.strip() and raw_host.strip() != "local"
            else None
        )
        key = (session, host)
        if key in seen:
            continue
        seen.add(key)
        items.append({"session": session, "host": host})
    return items


def _missing_deps(systemctl_bin: str | None, journalctl_bin: str | None, ts_bin: str | None) -> list[str]:
    missing: list[str] = []
    if systemctl_bin is None:
        missing.append("systemctl")
    if journalctl_bin is None:
        missing.append("journalctl")
    if ts_bin is None:
        missing.append("tailscale")
    pancode_cmd = os.environ.get("PANVOICE_PANCODE") or "pancode"
    if shutil.which(pancode_cmd) is None:
        missing.append("pancode")
    return missing


def _available_actions(
    unit_exists: bool,
    configured: bool,
    daemon: str,
    systemctl_bin: str | None,
    journalctl_bin: str | None,
    ts_bin: str | None,
) -> list[str]:
    actions: list[str] = []
    if not unit_exists and systemctl_bin is not None and ts_bin is not None:
        actions.append("install")
    if configured and systemctl_bin is not None:
        actions.append("restart")
    if journalctl_bin is not None and (unit_exists or daemon != "not-installed"):
        actions.append("logs")
    return actions


def _unready_reason_next(
    *,
    unit_present: bool,
    env_present: bool,
    configured: bool,
    daemon: str,
    reachable: bool,
    url: str | None,
    port: int,
    systemctl_bin: str | None,
    ts_bin: str | None,
) -> tuple[str | None, str | None]:
    if not configured:
        if not unit_present and not env_present:
            missing_req = [name for name, found in (("systemctl", systemctl_bin), ("tailscale", ts_bin)) if not found]
            if missing_req:
                joined = ", ".join(missing_req)
                return f"PanVoice is not configured and missing {joined}.", f"Install {joined}, then run panvoice install."
            return "PanVoice service is not installed.", "Run panvoice install."
        if not unit_present:
            return "Systemd user unit panvoice.service is missing.", "Run panvoice install."
        return "PanVoice environment file is missing.", "Run panvoice install --force to recreate config and unit."
    if daemon != "active":
        if daemon == "unknown" and systemctl_bin is None:
            return "systemctl is not available to check panvoice.service.", "Ensure systemd user services are available."
        if daemon == "unknown":
            return "Could not query panvoice.service state via systemd.", "Verify systemd user manager is running, then run panvoice restart."
        if daemon == "activating":
            return "PanVoice daemon is still starting.", "Wait a moment and check panvoice status again."
        if daemon == "deactivating":
            return "PanVoice daemon is stopping.", "Run panvoice restart once stopped."
        if daemon == "failed":
            return "PanVoice daemon failed.", "Check panvoice logs, then run panvoice restart."
        if daemon == "not-installed":
            return "PanVoice systemd user unit is not loaded.", "Run panvoice install --force or systemctl --user daemon-reload."
        return "PanVoice daemon is inactive.", "Run panvoice restart."
    if not reachable:
        return f"PanVoice daemon is active but not listening on 127.0.0.1:{port}.", "Check panvoice logs or run panvoice restart."
    if url is None:
        if ts_bin is None:
            return "Tailscale CLI is not available to verify the HTTPS Serve rule.", f"Install Tailscale and run tailscale serve --bg http://127.0.0.1:{port}."
        return f"No verified Tailscale Serve root proxy for 127.0.0.1:{port}.", f"Run tailscale serve --bg http://127.0.0.1:{port}."
    return None, None


def collect_status() -> dict[str, Any]:
    env_path, unit_path = _config_paths()
    unit_present = _is_file(unit_path)
    unit_exists = _path_exists(unit_path)
    env_present = _is_file(env_path)
    configured = unit_present and env_present
    port = _unit_port(unit_path)

    systemctl_bin = shutil.which("systemctl")
    journalctl_bin = shutil.which("journalctl")
    ts_bin = _find_tailscale()

    daemon = _daemon_state(systemctl_bin, unit_present)
    reachable = _port_reachable(port) if daemon == "active" else False
    url = _verified_serve_url(ts_bin, port)
    ready = daemon == "active" and configured and reachable and url is not None
    watched = _load_watched()
    missing = _missing_deps(systemctl_bin, journalctl_bin, ts_bin)
    actions = _available_actions(unit_exists, configured, daemon, systemctl_bin, journalctl_bin, ts_bin)
    reason, next_step = (
        (None, None)
        if ready
        else _unready_reason_next(
            unit_present=unit_present,
            env_present=env_present,
            configured=configured,
            daemon=daemon,
            reachable=reachable,
            url=url,
            port=port,
            systemctl_bin=systemctl_bin,
            ts_bin=ts_bin,
        )
    )
    return _envelope(
        True,
        None,
        installed=True,
        daemon=daemon,
        configured=configured,
        reachable=reachable,
        ready=ready,
        url=url,
        watched=watched,
        missing=missing,
        actions=actions,
        reason=reason,
        next=next_step,
    )


def cmd_status(args: argparse.Namespace) -> int:
    payload = collect_status()
    if args.json:
        return _emit_json(payload)
    flags = [
        "configured" if payload["configured"] else "unconfigured",
        "reachable" if payload["reachable"] else "unreachable",
        "ready" if payload["ready"] else "not ready",
    ]
    print(f"PanVoice {payload['version']}")
    print(f"daemon: {payload['daemon']} ({', '.join(flags)})")
    print(f"url: {payload['url'] or 'none'}")
    watched = payload["watched"]
    if watched:
        labels = ", ".join(f"{w['session']}@{w['host']}" if w["host"] else w["session"] for w in watched)
        print(f"watched: {len(watched)} ({labels})")
    else:
        print("watched: 0")
    print(f"missing: {', '.join(payload['missing']) or 'none'}")
    print(f"actions: {', '.join(payload['actions']) or 'none'}")
    if payload["reason"]:
        print(f"reason: {payload['reason']}")
    if payload["next"]:
        print(f"next: {payload['next']}")
    return 0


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


def _preflight() -> None:
    print("Preflight:")
    for name, fix in (
        ("pancode", "install PanCode and add it to PATH"),
        ("claude-agent-acp", "npm install -g @agentclientprotocol/claude-agent-acp"),
        ("codex-acp", "npm install -g @agentclientprotocol/codex-acp"),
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
    rc, stdout, _stderr, err = _run_cmd(["loginctl", "show-user", user, "-p", "Linger"], timeout=_SUBPROCESS_TIMEOUT)
    print(
        "  linger: ok (Linger=yes)"
        if err is None and rc == 0 and "Linger=yes" in stdout
        else f"  linger: missing (run: loginctl enable-linger {user})"
    )


def _run_checked(cmd: list[str]) -> str | None:
    rc, _stdout, stderr, err = _run_cmd(cmd, timeout=_ACTION_TIMEOUT)
    if err is not None:
        return err
    if rc != 0:
        detail = _clean_error(stderr)
        return f"{shlex.join(cmd)} failed: {detail}" if detail else f"{shlex.join(cmd)} failed (exit {rc})"
    return None


def cmd_install(args: argparse.Namespace) -> int:
    dry_run = bool(args.dry_run)
    json_mode = bool(args.json)

    def fail(msg: str) -> int:
        if json_mode:
            return _emit_json(_envelope(False, msg, dry_run=dry_run, url=None))
        print(msg, file=sys.stderr)
        return 1

    if not (1 <= args.port <= 65535):
        return fail(f"Invalid port: {args.port}; expected 1-65535.")

    ts_bin = _find_tailscale()
    detected_login, dns_name = _tailscale_status(ts_bin) if ts_bin else (None, None)
    login = args.allow or detected_login
    if not login:
        return fail("Could not find tailscale or detect your tailnet login; pass --allow <login> or install Tailscale.")

    env_path, unit_path = _config_paths()
    if _path_exists(unit_path) and not args.force:
        return fail(f"Refusing to overwrite existing unit at {unit_path}; pass --force to replace it.")

    exe = os.path.abspath(sys.argv[0])  # the console script that is running, from a uv tool or a checkout venv
    existing_env = ""
    if _is_file(env_path):
        try:
            existing_env = env_path.read_text(encoding="utf-8", errors="replace")
        except OSError as exc:
            return fail(f"Could not read existing env file: {_clean_error(str(exc))}")

    env_text = _render_env(existing_env, {"PANVOICE_ALLOW": login, "PATH": os.environ.get("PATH", "")})
    unit_text = (
        f"[Unit]\nDescription=PanVoice daemon\n\n"
        f"[Service]\nType=simple\nEnvironmentFile={env_path}\nExecStart={exe} serve --port {args.port}\n"
        f"Restart=on-failure\nRestartSec=2\nKillMode=control-group\nUMask=0077\n\n"
        f"[Install]\nWantedBy=default.target\n"
    )
    sys_cmds = (
        ["systemctl", "--user", "daemon-reload"],
        ["systemctl", "--user", "enable", "--now", _UNIT_NAME],
    )
    serve_cmd = [ts_bin or "tailscale", "serve", "--bg", f"http://127.0.0.1:{args.port}"]

    if dry_run:
        if json_mode:
            return _emit_json(_envelope(True, None, dry_run=True, url=None))
        print(f"[dry-run] write {env_path} (0600)\n[dry-run] write {unit_path} (0644)")
        for cmd in (() if args.no_start else sys_cmds) + (() if args.no_serve else (serve_cmd,)):
            print(f"[dry-run] run: {shlex.join(cmd)}")
        if not args.no_serve and dns_name:
            print(f"[dry-run] url: https://{dns_name}")
        _preflight()
        return 0

    try:
        write_private_file(env_path, env_text.encode("utf-8"))
        unit_path.parent.mkdir(parents=True, exist_ok=True)
        unit_path.write_text(unit_text, encoding="utf-8")
    except OSError as exc:
        return fail(f"Failed to write PanVoice configuration: {_clean_error(str(exc))}")

    if not json_mode:
        print(f"Wrote {env_path}\nWrote {unit_path}")

    for cmd in () if args.no_start else sys_cmds:
        if err := _run_checked(cmd):
            return fail(err)

    if not json_mode:
        _preflight()

    url: str | None = None
    if not args.no_serve:
        if not ts_bin:
            return fail("Tailscale CLI not found; skipped tailscale serve.")
        if err := _run_checked(serve_cmd):
            return fail(err)
        url = _verified_serve_url(ts_bin, args.port)
        if not json_mode and url:
            print(f"Ready: {url}")

    if json_mode:
        return _emit_json(_envelope(True, None, dry_run=False, url=url))
    return 0


def cmd_restart(args: argparse.Namespace) -> int:
    cmd = ["systemctl", "--user", "restart", _UNIT_NAME]
    err = _run_checked(cmd)
    if args.json:
        return _emit_json(_envelope(err is None, err))
    if err is not None:
        print(err, file=sys.stderr)
        return 1
    print(f"Restarted {_UNIT_NAME}.")
    return 0


def _format_journal_timestamp(raw: object) -> str | None:
    if not isinstance(raw, (str, int)):
        return None
    try:
        usec = int(raw)
    except ValueError:
        return None
    if usec < 0:
        return None
    try:
        dt = datetime.fromtimestamp(usec / 1_000_000, tz=timezone.utc)
    except (OSError, OverflowError, ValueError):
        return None
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _summarize_journal_line(raw_line: str) -> str | None:
    stripped = raw_line.strip()
    if not stripped:
        return None
    try:
        entry = json.loads(stripped)
    except ValueError:
        return "[redacted]"
    if not isinstance(entry, dict):
        return "[redacted]"

    ts = _format_journal_timestamp(entry.get("__REALTIME_TIMESTAMP"))
    prio = _PRIORITIES.get(str(entry.get("PRIORITY", "")).strip(), "unknown")

    summary: str | None = None
    msg_id = entry.get("MESSAGE_ID")
    if isinstance(msg_id, str):
        summary = _MESSAGE_ID_SUMMARIES.get(msg_id.strip().lower())
    if summary is None:
        msg = entry.get("MESSAGE")
        if isinstance(msg, str):
            text = msg.strip()
            for pattern, label in _LIFECYCLE_PATTERNS:
                if pattern.fullmatch(text):
                    summary = label
                    break
    if summary is None:
        summary = "[redacted]"
    return f"{ts} [{prio}] {summary}" if ts else f"[{prio}] {summary}"


def cmd_logs(args: argparse.Namespace) -> int:
    cmd = [
        "journalctl",
        "--user",
        "-u",
        _UNIT_NAME,
        "--no-pager",
        "-n",
        str(_LOGS_LIMIT),
        "-o",
        "json",
        f"--output-fields={_JOURNAL_FIELDS}",
    ]
    rc, stdout, stderr, err = _run_cmd(cmd, timeout=_SUBPROCESS_TIMEOUT)
    if err is not None:
        if args.json:
            return _emit_json(_envelope(False, err, lines=[]))
        print(err, file=sys.stderr)
        return 1
    if rc != 0:
        detail = _clean_error(stderr)
        msg = (
            f"journalctl --user -u {_UNIT_NAME} failed: {detail}"
            if detail
            else f"journalctl --user -u {_UNIT_NAME} failed (exit {rc})"
        )
        if args.json:
            return _emit_json(_envelope(False, msg, lines=[]))
        print(msg, file=sys.stderr)
        return 1

    lines: list[str] = []
    for raw_line in stdout.splitlines():
        item = _summarize_journal_line(raw_line)
        if item is not None:
            lines.append(item)
    lines = lines[-_LOGS_LIMIT:]

    if args.json:
        return _emit_json(_envelope(True, None, lines=lines))
    if not lines:
        print(f"No logs for {_UNIT_NAME}.")
    else:
        for line in lines:
            print(line)
    return 0
