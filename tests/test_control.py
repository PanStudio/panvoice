import argparse
import os
import shutil
from pathlib import Path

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
