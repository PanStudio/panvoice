"""An npm adapter is a `#!/usr/bin/env node` script. The daemon runs it with the node it was installed beside, or says node is missing."""

import argparse
import json
import os
import sys
from pathlib import Path

import pytest

from panvoice import acp, control
from panvoice.line import LineError

FAKE_ACP = Path(__file__).parent / "fake_acp.py"


def _exe(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    path.chmod(0o755)
    return path


@pytest.fixture
def service(monkeypatch, tmp_path):
    """A daemon whose PATH holds only a link to the adapter, as npm and a systemd user service leave it."""
    prefix, bin_dir = tmp_path / "versions/v1", tmp_path / "bin"
    script = _exe(prefix / "lib/node_modules/@scope/claude-agent-acp/dist/index.js", "#!/usr/bin/env node\n")
    bin_dir.mkdir()
    (bin_dir / "claude-agent-acp").symlink_to(script)
    for k, v in (("HOME", tmp_path / "home"), ("XDG_CONFIG_HOME", tmp_path / "cfg"), ("PANVOICE_STATE_DIR", tmp_path / "state"), ("PATH", bin_dir)):
        monkeypatch.setenv(k, str(v))
    for k in ("PANVOICE_ACP_CLAUDE", "PANVOICE_ACP_CODEX"):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setattr(acp, "_LOCAL_BIN", str(tmp_path / "home/.local/bin"))
    return prefix


def _install_node(bin_dir: Path) -> Path:
    return _exe(bin_dir / "node", f'#!/bin/sh\nexec "{sys.executable}" "{FAKE_ACP}"\n')


@pytest.mark.asyncio
async def test_the_adapter_runs_with_the_node_it_was_installed_beside(service, tmp_path):
    _install_node(service / "bin")
    target = await acp.start_session("claude", str(tmp_path))
    try:
        assert acp.has_session(target.session_id)
    finally:
        await acp.close_all()


@pytest.mark.asyncio
async def test_a_missing_node_is_named_instead_of_exit_127(service, tmp_path):
    with pytest.raises(LineError, match="Claude Code needs node, and PanVoice cannot find it"):
        await acp.start_session("claude", str(tmp_path))
    # The app still lists the agent, so starting it shows why it cannot run.
    assert "claude" in [a["id"] for a in acp.list_installed_adapters()]


def _status(monkeypatch, capsys, as_json: bool):
    monkeypatch.setattr(control, "_run", lambda *a, **k: (None, "", "off"))
    assert control.cmd_status(argparse.Namespace(json=as_json)) == 0
    out = capsys.readouterr().out
    return json.loads(out) if as_json else out


def test_status_reports_missing_node_for_the_service_not_the_shell(service, monkeypatch, capsys, tmp_path):
    env_file = tmp_path / "cfg/panvoice/env"
    env_file.parent.mkdir(parents=True)
    env_file.write_text(f"PATH={os.environ['PATH']}\n", encoding="utf-8")
    # The shell that runs `panvoice status` has node; the service does not.
    _install_node(tmp_path / "shell-node")
    monkeypatch.setenv("PATH", os.pathsep.join([os.environ["PATH"], str(tmp_path / "shell-node")]))
    assert "node" in _status(monkeypatch, capsys, True)["missing"]
    text = _status(monkeypatch, capsys, False)
    assert "Claude Code needs node, and PanVoice cannot find it" in text and "Codex needs" not in text

    _install_node(service / "bin")
    assert "node" not in _status(monkeypatch, capsys, True)["missing"]
    assert "needs node" not in _status(monkeypatch, capsys, False)
