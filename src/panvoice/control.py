"""Machine-readable status and lifecycle control for the PanVoice daemon."""

from __future__ import annotations

import argparse
from contextlib import suppress
from datetime import datetime, timezone
import getpass
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import socket
import subprocess
import sys
from typing import Any
import urllib.request

from panvoice import __version__
from panvoice.agents import ACP_AGENTS, AGENTS, missing_runtime, runtime_path
from panvoice.pancode import find_pancode_bin, sanitize_path
from panvoice.push import default_state_dir, write_private_file

_SCHEMA_VERSION = 1
_UNIT = "panvoice.service"
_DEFAULT_PORT = 8765
_HTTPS_PORTS = (443, 8443)  # the two PanCode's GUI also picks from, in the same order
_DEFAULT_LEMONADE_URL = "http://127.0.0.1:13305/api/v1"
_WSL_TAILSCALE = Path("/mnt/c/Program Files/Tailscale/tailscale.exe")
_TIMEOUT, _ACTION_TIMEOUT, _REACHABLE_TIMEOUT, _LOGS_LIMIT = 10.0, 15.0, 0.5, 50
_JOURNAL_FIELDS = "__REALTIME_TIMESTAMP,PRIORITY,MESSAGE"
_DAEMON_STATES = frozenset({"active", "inactive", "failed", "activating", "deactivating", "unknown", "not-installed"})
_PRIORITIES = {"0": "emerg", "1": "alert", "2": "crit", "3": "err", "4": "warn", "5": "notice", "6": "info", "7": "debug"}
_HOST_PORT_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?(?::(\d{1,5}))?$")
_UNIT_PORT_RE = re.compile(r"^ExecStart\s*=.*?--port(?:=|\s+)(\d+)\b", re.MULTILINE)
_LIFECYCLE = tuple(
    (re.compile(pat), summary)
    for pat, summary in (
        (r"Starting (?:PanVoice daemon|panvoice\.service(?: - PanVoice daemon)?)\.{0,3}", "service starting"),
        (r"Started (?:PanVoice daemon|panvoice\.service(?: - PanVoice daemon)?)\.?", "service started"),
        (r"Stopping (?:PanVoice daemon|panvoice\.service(?: - PanVoice daemon)?)\.{0,3}", "service stopping"),
        (r"(?:Stopped (?:PanVoice daemon|panvoice\.service(?: - PanVoice daemon)?)\.?|panvoice\.service: Deactivated successfully\.)", "service stopped"),
        (r"panvoice\.service: Failed with result '[a-zA-Z0-9_-]+'\.", "service failed"),
        (r"panvoice\.service: Main process exited, code=[a-zA-Z0-9_-]+, status=[0-9A-Za-z/_-]+", "service exited"),
        (r"(?:INFO:\s+)?Started server process \[\d+\]", "server process started"),
        (r"(?:INFO:\s+)?Finished server process \[\d+\]", "server process exited"),
        (r"(?:INFO:\s+)?Waiting for application startup\.", "server starting"),
        (r"(?:INFO:\s+)?Application startup complete\.", "server ready"),
        (r"(?:INFO:\s+)?Uvicorn running on http://(?:127\.0\.0\.1|localhost|\[::1\]):\d+ \(Press CTRL\+C to quit\)", "server listening"),
        (r"(?:INFO:\s+)?(?:Shutting down|Waiting for application shutdown\.)", "server shutting down"),
        (r"(?:INFO:\s+)?Application shutdown complete\.", "server stopped"),
    )
)


def _emit(json_mode: bool, ok: bool, error: str | None = None, text: str = "", **extra: Any) -> int:
    if json_mode:
        print(json.dumps({"v": _SCHEMA_VERSION, "ok": ok, "version": __version__, "error": error, **extra}))
        return 0 if ok else 1
    if not ok:
        print(error or "command failed", file=sys.stderr)
        return 1
    if text:
        print(text)
    return 0


def _config_paths() -> tuple[Path, Path]:
    cfg = Path(os.environ.get("XDG_CONFIG_HOME") or (Path.home() / ".config"))
    return cfg / "panvoice" / "env", cfg / "systemd" / "user" / _UNIT


def _check_path(path: Path, is_file: bool = True) -> bool:
    with suppress(OSError):
        return path.is_file() if is_file else (path.exists() or path.is_symlink())
    return False


def _find_tailscale() -> str | None:
    return shutil.which("tailscale") or shutil.which("tailscale.exe") or (str(_WSL_TAILSCALE) if _check_path(_WSL_TAILSCALE) else None)


def _run(cmd: list[str], label: str, timeout: float = _TIMEOUT) -> tuple[int | None, str, str | None]:
    tool = Path(cmd[0]).name
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
    except FileNotFoundError:
        return None, "", f"{tool} not found"
    except subprocess.TimeoutExpired:
        return None, "", f"{label} timed out"
    except OSError:
        return None, "", f"{label} failed to run"
    return (0, proc.stdout, None) if proc.returncode == 0 else (proc.returncode, proc.stdout, f"{label} failed (exit {proc.returncode})")


def _run_json(cmd: list[str], label: str) -> dict[str, Any] | None:
    rc, stdout, _err = _run(cmd, label)
    with suppress(ValueError):
        if rc == 0 and stdout.strip() and isinstance(data := json.loads(stdout), dict):
            return data
    return None


def _tailscale_status(ts_bin: str) -> tuple[str | None, str | None]:
    data = _run_json([ts_bin, "status", "--json"], "tailscale status") or {}
    self_info = data.get("Self") if isinstance(data.get("Self"), dict) else {}
    users = data.get("User") if isinstance(data.get("User"), dict) else {}
    user_entry = users.get(str(self_info.get("UserID", "")))
    login = user_entry.get("LoginName") if isinstance(user_entry, dict) else None
    dns = self_info.get("DNSName").rstrip(".") if isinstance(self_info.get("DNSName"), str) else ""
    return (login if isinstance(login, str) and login else None), (dns or None)


def _serve_config(ts_bin: str | None) -> dict[str, Any] | None:
    """`tailscale serve status --json`: {} when nothing is published, None when it cannot be read."""
    if not ts_bin:
        return None
    rc, stdout, _err = _run([ts_bin, "serve", "status", "--json"], "tailscale serve status")
    with suppress(ValueError):
        if rc == 0 and isinstance(data := json.loads(stdout.strip() or "{}"), dict):
            return data
    return None


def _root_proxy(cfg: Any) -> str | None:
    root = cfg["Handlers"].get("/") if isinstance(cfg, dict) and isinstance(cfg.get("Handlers"), dict) else None
    return root["Proxy"].strip() if isinstance(root, dict) and isinstance(root.get("Proxy"), str) else None


def _proxies_daemon(cfg: Any, port: int) -> bool:
    return _root_proxy(cfg) in {f"http://{h}:{port}{s}" for h in ("127.0.0.1", "localhost", "[::1]") for s in ("", "/")}


def _verified_serve_url(serve: dict[str, Any] | None, port: int) -> str | None:
    web = serve.get("Web") if serve and isinstance(serve.get("Web"), dict) else {}
    for host_port, cfg in web.items():
        hp = host_port.strip()
        match = _HOST_PORT_RE.fullmatch(hp)
        if not match or ".." in hp or (match.group(1) and not (1 <= int(match.group(1)) <= 65535)):
            continue
        if _proxies_daemon(cfg, port):
            return f"https://{hp.removesuffix(':443')}"
    return None


def _serve_listeners(serve: dict[str, Any], port: int) -> dict[int, str]:
    """HTTPS ports another app holds, each with what it serves. Foreground sessions keep theirs under their own id."""
    foreground = serve.get("Foreground") if isinstance(serve.get("Foreground"), dict) else {}
    held: dict[int, str] = {}
    for scope, persistent in ((serve, True), *((s, False) for s in foreground.values())):
        if not isinstance(scope, dict):
            continue
        web = scope.get("Web") if isinstance(scope.get("Web"), dict) else {}
        sites: dict[int, list[Any]] = {}
        for host_port, cfg in web.items():
            tail = host_port.rpartition(":")[2]
            sites.setdefault(int(tail) if tail.isdigit() else 443, []).append(cfg)
        tcp = scope.get("TCP") if isinstance(scope.get("TCP"), dict) else {}
        for number in {*sites, *(int(k) for k in tcp if k.isdigit())}:
            cfgs = sites.get(number, [])
            # Only PanVoice's own persistent rule may be published over; anything else on the port is another app's.
            if persistent and cfgs and all(_proxies_daemon(c, port) for c in cfgs):
                continue
            held[number] = next((p for c in cfgs if (p := _root_proxy(c))), "another listener")
    return held


def _serve_plan(ts_bin: str, port: int) -> tuple[list[str] | None, int, str]:
    """The serve command to run, its HTTPS port and, when there is no command, why."""
    if (serve := _serve_config(ts_bin)) is None:
        return None, 0, "Could not read tailscale serve status; check that Tailscale is running and signed in."
    held = _serve_listeners(serve, port)
    # A rule PanVoice already has keeps its port, so the phone's installed app keeps its address.
    url = _verified_serve_url(serve, port)
    current = [int(url.rpartition(":")[2]) if url.count(":") > 1 else 443] if url else []
    for https in dict.fromkeys((*current, *_HTTPS_PORTS)):
        if https not in held:
            return [ts_bin, "serve", "--bg", f"--https={https}", f"http://127.0.0.1:{port}"], https, ""
    busy = " and ".join(f"{p} ({held[p]})" for p in _HTTPS_PORTS)
    return None, 0, f"Tailscale HTTPS ports {busy} are held by other apps. Free one, then run panvoice install --force."


def _unit_port(unit_path: Path) -> int:
    with suppress(OSError):
        if (m := _UNIT_PORT_RE.search(unit_path.read_text(encoding="utf-8", errors="replace"))) and 1 <= (port := int(m.group(1))) <= 65535:
            return port
    return _DEFAULT_PORT


def _daemon_state(systemctl_bin: str | None, unit_present: bool) -> str:
    fallback = "unknown" if unit_present else "not-installed"
    rc, stdout, _err = _run([systemctl_bin, "--user", "is-active", _UNIT], f"systemctl is-active {_UNIT}") if systemctl_bin else (None, "", None)
    if rc is None:
        return fallback
    state = next((line.strip().lower() for line in stdout.splitlines() if line.strip()), "")
    if state == "reloading":
        return "activating"
    if state == "not-found" or (state == "inactive" and not unit_present):
        return "not-installed"
    return state if state in _DAEMON_STATES else fallback


def _load_watched() -> list[dict[str, str | None]]:
    items: list[dict[str, str | None]] = []
    seen: set[tuple[str, str | None]] = set()
    with suppress(OSError, ValueError):
        raw = json.loads((default_state_dir() / "watched.json").read_text(encoding="utf-8", errors="replace"))
        for item in raw if isinstance(raw, list) else ():
            if not isinstance(item, dict) or not isinstance(item.get("session"), str) or not (session := item["session"].strip()):
                continue
            raw_host = item.get("host")
            host = raw_host.strip() if isinstance(raw_host, str) and raw_host.strip() not in ("", "local") else None
            if (session, host) not in seen:
                seen.add((session, host))
                items.append({"session": session, "host": host})
    return items


def _missing_runtimes(env_path: Path) -> dict[str, str]:
    """What installed ACP adapters need and the service cannot find: interpreter name to the first agent's message."""
    env = dict(os.environ)
    with suppress(OSError):  # the service runs with its env file, not with this shell's PATH
        for line in env_path.read_text(encoding="utf-8", errors="replace").splitlines():
            key, sep, value = line.partition("=")
            if sep and not key.lstrip().startswith("#"):
                env[key.strip()] = value.strip().strip("\"'")
    path = os.pathsep.join([str(Path.home() / ".local" / "bin"), env.get("PATH", "")])
    found: dict[str, str] = {}
    for spec in ACP_AGENTS.values():
        if name := runtime_path(env.get(spec.env_override, "").strip() or spec.command[0], path)[1]:
            found.setdefault(name, missing_runtime(spec, name))
    return found


def cmd_status(args: argparse.Namespace) -> int:
    env_path, unit_path = _config_paths()
    unit_present, unit_exists, env_present = _check_path(unit_path), _check_path(unit_path, False), _check_path(env_path)
    configured, port = unit_present and env_present, _unit_port(unit_path)
    systemctl_bin, journalctl_bin, ts_bin = shutil.which("systemctl"), shutil.which("journalctl"), _find_tailscale()
    pancode_bin = find_pancode_bin()
    missing = [n for n, b in (("systemctl", systemctl_bin), ("journalctl", journalctl_bin), ("tailscale", ts_bin), ("pancode", pancode_bin)) if not b]
    runtimes = _missing_runtimes(env_path)
    missing += runtimes

    daemon = _daemon_state(systemctl_bin, unit_present)
    reachable = False
    if daemon == "active":
        with suppress(OSError):
            with socket.create_connection(("127.0.0.1", port), timeout=_REACHABLE_TIMEOUT):
                reachable = True
    url = _verified_serve_url(_serve_config(ts_bin), port)
    ready = daemon == "active" and configured and reachable and url is not None
    actions = [a for a, ok in (("install", not unit_exists and bool(systemctl_bin and ts_bin)), ("restart", configured and bool(systemctl_bin)), ("logs", bool(journalctl_bin) and (unit_exists or daemon != "not-installed"))) if ok]

    reason, next_step = None, None
    if not ready:
        if not configured:
            req = [n for n, b in (("systemctl", systemctl_bin), ("tailscale", ts_bin)) if not b]
            if not unit_present and not env_present and req:
                reason, next_step = f"PanVoice is not configured and missing {', '.join(req)}.", f"Install {', '.join(req)}, then run panvoice install."
            elif not unit_present:
                reason, next_step = "PanVoice service is not installed.", "Run panvoice install."
            else:
                reason, next_step = "PanVoice environment file is missing.", "Run panvoice install --force to recreate config and unit."
        elif daemon != "active":
            by_state = {
                "activating": ("PanVoice daemon is still starting.", "Wait a moment and check panvoice status again."),
                "deactivating": ("PanVoice daemon is stopping.", "Run panvoice restart once stopped."),
                "failed": ("PanVoice daemon failed.", "Check panvoice logs, then run panvoice restart."),
                "not-installed": ("PanVoice systemd user unit is not loaded.", "Run panvoice install --force or systemctl --user daemon-reload."),
                "unknown": (
                    ("systemctl is not available to check panvoice.service.", "Ensure systemd user services are available.")
                    if not systemctl_bin else ("Could not query panvoice.service state via systemd.", "Verify systemd user manager is running, then run panvoice restart.")
                ),
            }
            reason, next_step = by_state.get(daemon, ("PanVoice daemon is inactive.", "Run panvoice restart."))
        elif not reachable:
            reason, next_step = f"PanVoice daemon is active but not listening on 127.0.0.1:{port}.", "Check panvoice logs or run panvoice restart."
        elif not ts_bin:
            reason, next_step = "Tailscale CLI is not available to verify the HTTPS Serve rule.", f"Install Tailscale and run tailscale serve --bg http://127.0.0.1:{port}."
        else:
            # A Tailscale found outside PATH, as on WSL, is named in full so the command can be pasted.
            serve_cmd, _https, blocked = _serve_plan("tailscale" if shutil.which("tailscale") else ts_bin, port)
            reason = f"No verified Tailscale Serve root proxy for 127.0.0.1:{port}."
            next_step = f"Run {shlex.join(serve_cmd)}." if serve_cmd else blocked

    watched = _load_watched()
    flags = ", ".join(("configured" if configured else "unconfigured", "reachable" if reachable else "unreachable", "ready" if ready else "not ready"))
    watched_text = ", ".join(f"{w['session']}@{w['host']}" if w["host"] else w["session"] for w in watched)
    text = "\n".join([
        f"PanVoice {__version__}",
        f"daemon: {daemon} ({flags})",
        f"url: {url or 'none'}",
        f"watched: {len(watched)}" + (f" ({watched_text})" if watched_text else ""),
        f"missing: {', '.join(missing) or 'none'}",
        *runtimes.values(),
        f"actions: {', '.join(actions) or 'none'}",
        *(f"{k}: {v}" for k, v in (("reason", reason), ("next", next_step)) if v),
    ])
    return _emit(args.json, True, None, text, installed=True, daemon=daemon, configured=configured, reachable=reachable, ready=ready, url=url, watched=watched, missing=missing, actions=actions, reason=reason, next=next_step)


def _render_env(existing: str, updates: dict[str, str]) -> str:
    seen: set[str] = set()
    out: list[str] = []
    for line in existing.splitlines():
        k, sep, _ = line.partition("=")
        key = k.strip()
        if sep and key in updates and not key.startswith("#"):
            out.append(f"{key}={updates[key]}")
            seen.add(key)
        else:
            out.append(line)
    return "\n".join([*out, *(f"{k}={v}" for k, v in updates.items() if k not in seen)]) + "\n"


def _install_path(raw_path: str) -> str:
    clean = sanitize_path(raw_path)
    parts = [p for p in clean.split(os.pathsep) if p]
    local_bin = str(Path.home() / ".local" / "bin")
    if shutil.which("pancode", path=local_bin):
        local_norm = os.path.normpath(local_bin)
        parts = [local_bin, *(p for p in parts if os.path.normpath(os.path.expanduser(p)) != local_norm)]
    return os.pathsep.join(parts)


def _preflight() -> None:
    print("Preflight:")
    for spec in AGENTS:
        exe = spec.command[0]
        found = find_pancode_bin() if spec.id == "pancode" else shutil.which(os.environ.get(spec.env_override) or exe)
        print(f"  {exe}: ok ({found})" if found else f"  {exe}: missing ({spec.install_hint})")
    lemonade = (os.environ.get("PANVOICE_LEMONADE_URL") or _DEFAULT_LEMONADE_URL).rstrip("/")
    try:
        urllib.request.urlopen(f"{lemonade}/models", timeout=2).close()
        print(f"  lemonade: ok ({lemonade})")
    except OSError:
        print(f"  lemonade: missing (start Lemonade at {lemonade} or set PANVOICE_LEMONADE_URL)")
    user = os.environ.get("USER") or getpass.getuser()
    rc, stdout, _err = _run(["loginctl", "show-user", user, "-p", "Linger"], "loginctl show-user")
    print("  linger: ok (Linger=yes)" if rc == 0 and "Linger=yes" in stdout else f"  linger: missing (run: loginctl enable-linger {user})")


def cmd_install(args: argparse.Namespace) -> int:
    dry_run, json_mode = bool(args.dry_run), bool(args.json)
    fail = lambda msg: _emit(json_mode, False, msg, dry_run=dry_run, url=None)
    if not (1 <= args.port <= 65535):
        return fail(f"Invalid port: {args.port}; expected 1-65535.")
    ts_bin = _find_tailscale()
    detected_login, dns_name = _tailscale_status(ts_bin) if ts_bin and (not args.allow or not args.no_serve) else (None, None)
    login = args.allow or detected_login
    if not login:
        return fail("Could not find tailscale or detect your tailnet login; pass --allow <login> or install Tailscale.")
    env_path, unit_path = _config_paths()
    if _check_path(unit_path, False) and not args.force:
        return fail(f"Refusing to overwrite existing {_UNIT}; pass --force to replace it.")

    exe = os.path.abspath(sys.argv[0])
    # `restart` starts an inactive unit and reloads an already-running one after `--force` or an upgrade.
    sys_cmds = (
        (["systemctl", "--user", "daemon-reload"], "systemctl --user daemon-reload"),
        (["systemctl", "--user", "enable", _UNIT], f"systemctl --user enable {_UNIT}"),
        (["systemctl", "--user", "restart", _UNIT], f"systemctl --user restart {_UNIT}"),
    )
    serve_cmd, https, blocked = _serve_plan(ts_bin, args.port) if ts_bin and not args.no_serve else (None, 0, "tailscale not found")
    if not args.no_serve and serve_cmd is None:
        return fail(blocked)  # before anything is written, so a refused install changes nothing
    if dry_run:
        if json_mode:
            return _emit(True, True, dry_run=True, url=None)
        print(f"[dry-run] write {env_path} (0600)\n[dry-run] write {unit_path} (0644)")
        for cmd in (() if args.no_start else tuple(c for c, _ in sys_cmds)) + ((serve_cmd,) if serve_cmd else ()):
            print(f"[dry-run] run: {shlex.join(cmd)}")
        if not args.no_serve and dns_name:
            print(f"[dry-run] url: https://{dns_name}{'' if https == 443 else f':{https}'}")
        _preflight()
        return 0

    if not args.no_start and not shutil.which("systemctl"):
        return fail("systemctl not found")
    try:
        existing_env = env_path.read_text(encoding="utf-8", errors="replace") if _check_path(env_path) else ""
        env_updates = {"PANVOICE_ALLOW": login, "PATH": _install_path(os.environ.get("PATH", ""))}
        if pancode_override := os.environ.get("PANVOICE_PANCODE", "").strip():
            env_updates["PANVOICE_PANCODE"] = pancode_override
        env_text = _render_env(existing_env, env_updates)
        unit_text = f"[Unit]\nDescription=PanVoice daemon\n\n[Service]\nType=simple\nEnvironmentFile={env_path}\nExecStart={exe} serve --port {args.port}\nRestart=on-failure\nRestartSec=2\nKillMode=control-group\nUMask=0077\n\n[Install]\nWantedBy=default.target\n"
        write_private_file(env_path, env_text.encode("utf-8"))
        unit_path.parent.mkdir(parents=True, exist_ok=True)
        unit_path.write_text(unit_text, encoding="utf-8")
    except OSError:
        return fail("Failed to write PanVoice configuration.")

    if not json_mode:
        print(f"Wrote {env_path}\nWrote {unit_path}")
    for cmd, label in () if args.no_start else sys_cmds:
        if err := _run(cmd, label, _ACTION_TIMEOUT)[2]:
            return fail(err)
    if not json_mode:
        _preflight()
    url: str | None = None
    if serve_cmd:
        if err := _run(serve_cmd, "tailscale serve", _ACTION_TIMEOUT)[2]:
            return fail(err)
        url = _verified_serve_url(_serve_config(ts_bin), args.port)
        if not json_mode and url:
            print(f"Ready: {url}")
    return _emit(json_mode, True, dry_run=False, url=url)


def cmd_restart(args: argparse.Namespace) -> int:
    _rc, _out, err = _run(["systemctl", "--user", "restart", _UNIT], f"systemctl --user restart {_UNIT}", _ACTION_TIMEOUT)
    return _emit(args.json, err is None, err, f"Restarted {_UNIT}.")


def _summarize_journal_line(raw_line: str) -> str | None:
    if not (stripped := raw_line.strip()):
        return None
    try:
        entry = json.loads(stripped)
    except ValueError:
        return "[redacted]"
    if not isinstance(entry, dict):
        return "[redacted]"
    ts: str | None = None
    if isinstance(raw_ts := entry.get("__REALTIME_TIMESTAMP"), (str, int)):
        with suppress(OSError, OverflowError, ValueError):
            if (usec := int(raw_ts)) >= 0:
                ts = datetime.fromtimestamp(usec / 1_000_000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    prio = _PRIORITIES.get(str(entry.get("PRIORITY", "")).strip(), "unknown")
    msg = entry.get("MESSAGE")
    summary = next((label for pat, label in _LIFECYCLE if pat.fullmatch(msg.strip())), "[redacted]") if isinstance(msg, str) else "[redacted]"
    return f"{ts} [{prio}] {summary}" if ts else f"[{prio}] {summary}"


def cmd_logs(args: argparse.Namespace) -> int:
    cmd = ["journalctl", "--user", "-u", _UNIT, "--no-pager", "-n", str(_LOGS_LIMIT), "-o", "json", f"--output-fields={_JOURNAL_FIELDS}"]
    _rc, stdout, err = _run(cmd, f"journalctl --user -u {_UNIT}", _TIMEOUT)
    if err is not None:
        return _emit(args.json, False, err, lines=[])
    lines = [item for raw in stdout.splitlines() if (item := _summarize_journal_line(raw)) is not None][-_LOGS_LIMIT:]
    return _emit(args.json, True, None, "\n".join(lines) if lines else f"No logs for {_UNIT}.", lines=lines)
