"""Claude Code and Codex sessions that were live when the daemon stopped are there again when it starts."""

import asyncio
import json
import os
import shutil
import signal
import sys
from pathlib import Path

import pytest

from panvoice import acp
from panvoice.push import PushService
from panvoice.server import WatchHub

FAKE_ACP = Path(__file__).parent / "fake_acp.py"


@pytest.fixture
def daemon(tmp_path, monkeypatch):
    """Start a hub as the daemon does; call it again after _stop for a restart."""
    adapter = tmp_path / "adapter"
    adapter.write_text(f'#!/bin/sh\nexec "{sys.executable}" "{FAKE_ACP}"\n')
    adapter.chmod(0o755)
    for k, v in (("PANVOICE_STATE_DIR", tmp_path / "state"), ("PANVOICE_ACP_CLAUDE", adapter), ("PANVOICE_PANCODE", tmp_path / "none")):
        monkeypatch.setenv(k, str(v))
    (tmp_path / "project").mkdir()

    async def start() -> WatchHub:
        hub = WatchHub(PushService(tmp_path / "state"))
        await hub.restore_agents()
        await hub.rewatch_once()
        return hub

    return start


async def _stop(hub: WatchHub) -> None:
    await hub.close()
    await acp.close_all()


@pytest.mark.asyncio
async def test_a_live_watched_session_is_back_after_a_restart(daemon, tmp_path):
    hub = await daemon()
    target = await acp.start_session("claude", str(tmp_path / "project"))
    acp._SESSIONS[target.session_id]._handle_update({"sessionUpdate": "session_info_update", "title": "Fix the parser"})
    await hub.watch(target.session_id)
    await _stop(hub)
    assert not acp.has_session(target.session_id)

    hub = await daemon()
    try:
        [session] = acp.list_active_sessions()
        assert (session["session_id"], session["agent"], session["title"]) == (target.session_id, "claude", "Fix the parser")
        assert hub.watched_info()[(None, target.session_id)]["callable"]
        assert await hub.say(target.session_id, "hello") == "sent"
    finally:
        await _stop(hub)


@pytest.mark.asyncio
async def test_systemd_stopping_the_adapter_with_the_daemon_does_not_end_the_session(daemon, tmp_path):
    hub = await daemon()
    target = await acp.start_session("claude", str(tmp_path / "project"))
    await hub.watch(target.session_id)
    os.killpg(acp._SESSIONS[target.session_id]._proc.pid, signal.SIGTERM)  # every process of the unit gets this at once
    async with asyncio.timeout(5):
        while acp.has_session(target.session_id):
            await asyncio.sleep(0.02)
    await _stop(hub)

    hub = await daemon()
    try:
        assert acp.has_session(target.session_id) and hub.watched_info()[(None, target.session_id)]["callable"]
    finally:
        await _stop(hub)


@pytest.mark.asyncio
async def test_an_ended_session_and_one_whose_agent_died_stay_gone(daemon, tmp_path, monkeypatch):
    monkeypatch.setattr(acp, "_EXIT_SETTLE", 0.05, raising=False)
    hub = await daemon()
    ended = await acp.start_session("claude", str(tmp_path / "project"))
    await hub.watch(ended.session_id)
    await acp.end_session(ended.session_id)
    died = await acp.start_session("claude", str(tmp_path / "project"))
    await hub.watch(died.session_id)
    os.killpg(acp._SESSIONS[died.session_id]._proc.pid, signal.SIGKILL)
    await asyncio.sleep(0.5)
    await _stop(hub)

    hub = await daemon()
    try:
        assert acp.list_active_sessions() == [] and hub.watched_info() == {}
    finally:
        await _stop(hub)


@pytest.mark.asyncio
async def test_a_session_that_cannot_be_resumed_leaves_the_inbox(daemon, tmp_path):
    hub = await daemon()
    target = await acp.start_session("claude", str(tmp_path / "project"))
    await hub.watch(target.session_id)
    await _stop(hub)
    shutil.rmtree(tmp_path / "project")

    hub = await daemon()
    try:
        assert acp.list_active_sessions() == [] and hub.watched_info() == {}
        assert json.loads((tmp_path / "state/watched.json").read_text()) == []
    finally:
        await _stop(hub)
