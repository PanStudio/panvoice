import argparse
import os
import shutil
import stat
from pathlib import Path

from panvoice import control
from panvoice.pancode import command, find_pancode_bin, resolve_pancode_bin, sanitize_path


def _make_exe(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    path.chmod(0o755)
    return path


def _parse_env(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in text.splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            k, _, v = line.partition("=")
            out[k.strip()] = v
    return out


def _install(monkeypatch, *, force: bool = False) -> tuple[int, Path, Path]:
    monkeypatch.setattr(control, "_find_tailscale", lambda: None)
    monkeypatch.setattr(control, "_run", lambda *a, **kw: (_ for _ in ()).throw(AssertionError("unexpected subprocess")))
    monkeypatch.setattr(control, "_preflight", lambda: (_ for _ in ()).throw(AssertionError("unexpected preflight")))
    args = argparse.Namespace(
        port=8765,
        allow="alice@example.com",
        force=force,
        no_start=True,
        no_serve=True,
        dry_run=False,
        json=True,
    )
    rc = control.cmd_install(args)
    env_path, unit_path = control._config_paths()
    return rc, env_path, unit_path


def test_install_strips_self_bin_prioritizes_launcher_and_keeps_remote_ssh_portable(monkeypatch, tmp_path):
    home = tmp_path / "home"
    cfg = tmp_path / "xdg-config"
    state = tmp_path / "xdg-state"

    self_bin_root = home / ".local" / "state" / "pancode" / "self-bin"
    self_bin_sess = self_bin_root / "sess-123"
    xdg_self_bin = state / "pancode" / "self-bin" / "sess-456"
    sibling_bin = home / ".local" / "state" / "pancode" / "self-binary"
    old_bin = tmp_path / "old-bin"
    launcher_bin = home / ".local" / "bin"
    extra_bin = tmp_path / "extra-bin"

    _make_exe(self_bin_sess / "pancode")
    _make_exe(old_bin / "pancode")
    launcher = _make_exe(launcher_bin / "pancode")
    for d in (xdg_self_bin, sibling_bin, extra_bin):
        d.mkdir(parents=True, exist_ok=True)

    # Put self-bin and an older pancode ahead of ~/.local/bin, plus sibling self-binary.
    raw_path = os.pathsep.join([
        str(self_bin_sess),
        f"{self_bin_root}/",
        str(xdg_self_bin),
        str(old_bin),
        str(sibling_bin),
        str(launcher_bin),
        str(extra_bin),
    ])
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(cfg))
    monkeypatch.setenv("XDG_STATE_HOME", str(state))
    monkeypatch.setenv("PATH", raw_path)
    monkeypatch.delenv("PANVOICE_PANCODE", raising=False)

    rc, env_path, unit_path = _install(monkeypatch)
    assert rc == 0
    assert unit_path.is_file()
    assert stat.S_IMODE(env_path.stat().st_mode) == 0o600

    env_map = _parse_env(env_path.read_text(encoding="utf-8"))
    assert env_map["PANVOICE_ALLOW"] == "alice@example.com"
    assert "PANVOICE_PANCODE" not in env_map

    written_parts = env_map["PATH"].split(os.pathsep)
    assert written_parts == [str(launcher_bin), str(old_bin), str(sibling_bin), str(extra_bin)]
    assert shutil.which("pancode", path=env_map["PATH"]) == str(launcher)
    assert find_pancode_bin() == str(launcher)
    assert resolve_pancode_bin() == str(launcher)
    assert command(None, ["session", "list"]) == [str(launcher), "session", "list"]

    # Remote SSH must not have the local default absolute path baked in.
    remote = command("dragon", ["session", "list", "--json"])
    assert remote == ["ssh", "-T", "-o", "BatchMode=yes", "dragon", 'PATH="$HOME/.local/bin:$PATH" exec pancode session list --json']
    assert str(home) not in remote[-1]


def test_install_preserves_unrelated_config_and_override_precedence(monkeypatch, tmp_path):
    home = tmp_path / "home"
    cfg = tmp_path / "xdg-config"
    launcher = _make_exe(home / ".local" / "bin" / "pancode")
    existing_override = _make_exe(tmp_path / "existing" / "pancode")
    caller_override = _make_exe(tmp_path / "caller" / "pancode")
    self_bin = home / ".local" / "state" / "pancode" / "self-bin" / "s1"
    self_bin.mkdir(parents=True, exist_ok=True)
    keep_bin = tmp_path / "keep-bin"
    keep_bin.mkdir(parents=True, exist_ok=True)

    env_path = cfg / "panvoice" / "env"
    env_path.parent.mkdir(parents=True, exist_ok=True)
    env_path.write_text(
        "# keep comment\n"
        "PANVOICE_LEMONADE_URL=http://127.0.0.1:9999/api/v1\n"
        f"PANVOICE_PANCODE={existing_override}\n"
        "PANVOICE_ALLOW=old@example.com\n"
        f"PATH={self_bin}:{keep_bin}\n",
        encoding="utf-8",
    )

    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(cfg))
    monkeypatch.delenv("XDG_STATE_HOME", raising=False)
    monkeypatch.setenv("PATH", os.pathsep.join([str(self_bin), str(keep_bin)]))
    monkeypatch.delenv("PANVOICE_PANCODE", raising=False)

    # Unset in caller: preserve existing explicit override and unrelated keys/comments.
    rc, written_env, _ = _install(monkeypatch, force=True)
    assert rc == 0
    text = written_env.read_text(encoding="utf-8")
    assert "# keep comment" in text
    env_map = _parse_env(text)
    assert env_map["PANVOICE_LEMONADE_URL"] == "http://127.0.0.1:9999/api/v1"
    assert env_map["PANVOICE_PANCODE"] == str(existing_override)
    assert env_map["PANVOICE_ALLOW"] == "alice@example.com"
    assert env_map["PATH"] == os.pathsep.join([str(launcher.parent), str(keep_bin)])

    # Explicit caller override wins over existing env and launcher.
    monkeypatch.setenv("PANVOICE_PANCODE", str(caller_override))
    assert find_pancode_bin() == str(caller_override)
    assert resolve_pancode_bin() == str(caller_override)
    rc, written_env, _ = _install(monkeypatch, force=True)
    assert rc == 0
    env_map = _parse_env(written_env.read_text(encoding="utf-8"))
    assert env_map["PANVOICE_PANCODE"] == str(caller_override)
    assert env_map["PANVOICE_LEMONADE_URL"] == "http://127.0.0.1:9999/api/v1"


def test_find_and_sanitize_ignore_only_self_bin_without_launcher(monkeypatch, tmp_path):
    home = tmp_path / "home"
    self_bin = home / ".local" / "state" / "pancode" / "self-bin" / "s1"
    sibling = home / ".local" / "state" / "pancode" / "self-binary"
    _make_exe(self_bin / "pancode")
    sibling.mkdir(parents=True, exist_ok=True)

    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("XDG_STATE_HOME", raising=False)
    monkeypatch.delenv("PANVOICE_PANCODE", raising=False)
    monkeypatch.setenv("PATH", os.pathsep.join([str(self_bin), str(sibling)]))

    assert sanitize_path(os.environ["PATH"]) == str(sibling)
    assert find_pancode_bin() is None
    assert resolve_pancode_bin() == "pancode"
