import argparse
import json
import os
import shutil
from pathlib import Path

import pytest

from panvoice import control
from panvoice.pancode import command, find_pancode_bin, resolve_pancode_bin


def _exe(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    path.chmod(0o755)
    return path


def _env_map(path: Path) -> dict[str, str]:
    return dict(line.split("=", 1) for line in path.read_text(encoding="utf-8").splitlines() if "=" in line and not line.startswith("#"))


def test_install_strips_self_bin_prioritizes_launcher_and_honors_overrides(monkeypatch, tmp_path):
    home, cfg, state = tmp_path / "home", tmp_path / "cfg", tmp_path / "state"
    self_bin, sibling = home / ".local/state/pancode/self-bin/s1", home / ".local/state/pancode/self-binary"
    old_bin, launcher_bin = tmp_path / "old-bin", home / ".local/bin"
    _exe(self_bin / "pancode")
    _exe(old_bin / "pancode")
    launcher = _exe(launcher_bin / "pancode")
    sibling.mkdir(parents=True, exist_ok=True)
    for k, v in (("HOME", home), ("XDG_CONFIG_HOME", cfg), ("XDG_STATE_HOME", state), ("PATH", os.pathsep.join([str(self_bin), str(old_bin), str(sibling), str(launcher_bin)]))):
        monkeypatch.setenv(k, str(v))
    monkeypatch.delenv("PANVOICE_PANCODE", raising=False)
    monkeypatch.setattr(control, "_find_tailscale", lambda: None)
    monkeypatch.setattr(control, "_run", lambda *a, **k: (_ for _ in ()).throw(AssertionError("unexpected cmd")))
    monkeypatch.setattr(control, "_preflight", lambda: (_ for _ in ()).throw(AssertionError("unexpected preflight")))
    install = lambda force=False: control.cmd_install(argparse.Namespace(port=8765, allow="alice@example.com", force=force, no_start=True, no_serve=True, dry_run=False, json=True))
    assert install() == 0
    env_path = cfg / "panvoice" / "env"
    written = _env_map(env_path)
    assert "PANVOICE_PANCODE" not in written and written["PATH"].split(os.pathsep) == [str(launcher_bin), str(old_bin), str(sibling)]
    assert shutil.which("pancode", path=written["PATH"]) == str(launcher)
    assert find_pancode_bin() == str(launcher) and resolve_pancode_bin() == str(launcher)
    assert command(None, ["session", "list"]) == [str(launcher), "session", "list"]
    assert str(home) not in command("dragon", ["session", "list", "--json"])[-1]
    existing, caller = _exe(tmp_path / "existing/pancode"), _exe(tmp_path / "caller/pancode")
    env_path.write_text(f"# note\nKEEP=1\nPANVOICE_PANCODE={existing}\n", encoding="utf-8")
    assert install(force=True) == 0 and "# note" in env_path.read_text(encoding="utf-8")
    assert _env_map(env_path)["KEEP"] == "1" and _env_map(env_path)["PANVOICE_PANCODE"] == str(existing)
    monkeypatch.setenv("PANVOICE_PANCODE", str(caller))
    assert install(force=True) == 0 and _env_map(env_path)["PANVOICE_PANCODE"] == str(caller) and resolve_pancode_bin() == str(caller)


HOST = "box.tail1234.ts.net"
MINE, OTHER = "http://127.0.0.1:8765", "http://127.0.0.1:4343"


def _rule(https: int, proxy: str) -> dict:
    return {"TCP": {str(https): {"HTTPS": True}}, "Web": {f"{HOST}:{https}": {"Handlers": {"/": {"Proxy": proxy}}}}}


def _foreground(*rules: dict) -> dict:
    return {"Foreground": {f"session{i}": rule for i, rule in enumerate(rules)}}


@pytest.fixture
def tailnet(monkeypatch, tmp_path):
    """A stub Tailscale that refuses a port a foreground app holds, as the real one does, beside a stub systemctl."""
    state = {"serve": {}, "ran": []}

    def run(cmd, label, timeout=0):
        args = cmd[1:]
        if args[:3] == ["serve", "status", "--json"]:
            return 0, json.dumps(state["serve"]), None
        if args[:2] == ["status", "--json"]:
            return 0, json.dumps({"Self": {"UserID": 1, "DNSName": f"{HOST}."}, "User": {"1": {"LoginName": "alice@example.com"}}}), None
        if args[-1:] == ["is-active"] or "is-active" in args:
            return 0, "active\n", None
        state["ran"].append(args)
        if args[:2] == ["serve", "--bg"]:
            https = int(next((a.partition("=")[2] for a in args if a.startswith("--https=")), 443))
            if any(str(https) in s["TCP"] for s in state["serve"].get("Foreground", {}).values()):
                return 1, "", "tailscale serve failed (exit 1)"
            rule = _rule(https, args[-1])
            for key in ("TCP", "Web"):
                state["serve"].setdefault(key, {}).update(rule[key])
        return 0, "", None

    class Connection:
        __enter__ = __exit__ = lambda self, *_: None

    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "cfg"))
    monkeypatch.setenv("PANVOICE_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setattr(control, "_run", run)
    monkeypatch.setattr(control, "_find_tailscale", lambda: "/opt/tailscale")
    monkeypatch.setattr(control, "_preflight", lambda: None)
    monkeypatch.setattr(control.shutil, "which", lambda name, **_: None if name == "tailscale" else f"/usr/bin/{name}")
    monkeypatch.setattr(control.socket, "create_connection", lambda *a, **k: Connection())
    return state


def _install(**flags) -> int:
    return control.cmd_install(argparse.Namespace(**{"port": 8765, "allow": None, "force": False, "no_start": False, "no_serve": False, "dry_run": False, "json": True, **flags}))


@pytest.mark.parametrize(
    ("serve", "url"),
    [
        ({}, f"https://{HOST}"),
        (_foreground(_rule(443, OTHER)), f"https://{HOST}:8443"),
        (_rule(443, OTHER), f"https://{HOST}:8443"),
        ({"TCP": {"443": {"TCPForward": "127.0.0.1:22"}}}, f"https://{HOST}:8443"),
        # The rule PanVoice already has keeps its address, whichever port it is on.
        (_rule(443, MINE) | _foreground(_rule(8443, OTHER)), f"https://{HOST}"),
        (_rule(8443, MINE), f"https://{HOST}:8443"),
    ],
)
def test_install_publishes_beside_other_tailscale_apps(tailnet, capsys, serve, url):
    tailnet["serve"] = json.loads(json.dumps(serve))
    assert _install() == 0
    assert json.loads(capsys.readouterr().out)["url"] == url
    # What another app published is still there, unchanged.
    assert tailnet["serve"].get("Foreground") == serve.get("Foreground")
    for site, cfg in serve.get("Web", {}).items():
        assert tailnet["serve"]["Web"][site] == cfg


def test_busy_ports_stop_install_and_status_suggests_a_command_that_works(tailnet, capsys, tmp_path):
    status = lambda: (control.cmd_status(argparse.Namespace(json=True)), json.loads(capsys.readouterr().out))[1]

    tailnet["serve"] = _foreground(_rule(443, OTHER), _rule(8443, "http://127.0.0.1:9000"))
    assert _install() == 1
    error = json.loads(capsys.readouterr().out)["error"]
    assert "443 (http://127.0.0.1:4343)" in error and "8443 (http://127.0.0.1:9000)" in error
    assert tailnet["ran"] == [] and not (tmp_path / "cfg").exists()  # refused before anything changed

    tailnet["serve"] = _foreground(_rule(443, OTHER))
    assert _install(dry_run=True, json=False) == 0
    shown = capsys.readouterr().out
    assert "--https=8443" in shown and f"[dry-run] url: https://{HOST}:8443" in shown and tailnet["ran"] == []

    assert _install(no_serve=True) == 0
    capsys.readouterr()
    before = status()
    assert before["ready"] is False and before["next"] == "Run /opt/tailscale serve --bg --https=8443 http://127.0.0.1:8765."
    control._run(before["next"].removeprefix("Run ").removesuffix(".").split(), "next")
    after = status()
    assert after["ready"] is True and after["url"] == f"https://{HOST}:8443"

    tailnet["serve"] = _foreground(_rule(443, OTHER), _rule(8443, OTHER))
    assert "are held by other apps" in status()["next"]
