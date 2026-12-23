"""Tests for the ACP Line implementation, process registry, tiering, and /api/agents router."""

import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from panvoice import acp
from panvoice.line import Approval, ApprovalClosed, ApprovalOpened, Closed, LineError, Phase, RunEvent, Said, Target, voice_approvable

FAKE_ACP_CMD = [sys.executable, str(Path(__file__).parent / "fake_acp.py")]


def _init_git_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q"], cwd=path, check=True)
    return path


async def _collect_until(aiter, predicate, timeout: float = 5.0) -> list:
    items, deadline = [], time.monotonic() + timeout
    while (remaining := deadline - time.monotonic()) > 0:
        item = await asyncio.wait_for(anext(aiter), timeout=remaining)
        items.append(item)
        if predicate(item):
            return items
    raise TimeoutError(f"timed out collecting events; got {items!r}")


@pytest.mark.asyncio
async def test_protocol_mapping_fanout_brief_and_cancel(tmp_path):
    repo = _init_git_repo(tmp_path / "repo")
    target = await acp.start_session("claude", str(repo), command=FAKE_ACP_CMD)
    assert target == Target(session_id="fake-sess-1", host=None, agent="claude")

    line1, line2 = acp.open_line(target), acp.open_line(target)
    try:
        m1, m2 = await line1.open(), await line2.open()
        assert m1 == m2 and m1.commands == frozenset({"say", "brief", "interrupt", "decide"})
        with pytest.raises(LineError):
            await line1.ask("side question")
        with pytest.raises(LineError):
            await line1.reply("q1", ())

        ev1, ev2 = line1.events(), line2.events()
        assert await line1.say("hello world") == "sent"
        batch1 = await _collect_until(ev1, lambda e: e == Phase("idle"))
        assert batch1 == await _collect_until(ev2, lambda e: e == Phase("idle"))
        assert [e for e in batch1 if isinstance(e, Said)] == [Said(text="Echo (default): hello world.", kind="screen")]
        assert (batch1[-2].kind, batch1[-2].payload["stopReason"]) == ("run.completed", "end_turn")
        assert (summary := await line1.brief()).startswith("Idle for ") and "Echo" not in summary

        await line1.say("plan")
        plan_batch = await _collect_until(ev1, lambda e: e == Phase("idle"))
        await _collect_until(ev2, lambda e: e == Phase("idle"))
        phases = [e.phase for e in plan_batch if isinstance(e, Phase)]
        assert "planning" in phases and "tool:read" in phases
        assert [e for e in plan_batch if isinstance(e, Said)] == [Said(text="Plan complete. All files checked.", kind="screen")]

        await line1.say("fail")
        fail_batch = await _collect_until(ev1, lambda e: e == Phase("idle"))
        await _collect_until(ev2, lambda e: e == Phase("idle"))
        assert (fail_batch[-2].kind, fail_batch[-2].payload["stopReason"]) == ("run.failed", "refusal")

        await line1.say("slow")
        assert (await line1.brief()).startswith("Working for ")
        await asyncio.sleep(0.05)
        assert await line1.interrupt() == "cancelled"
        cancel_batch = await _collect_until(ev1, lambda e: e == Phase("idle"))
        await _collect_until(ev2, lambda e: e == Phase("idle"))
        # A turn the operator stopped is no outcome: nothing reports it as failed.
        assert not any(isinstance(e, RunEvent) for e in cancel_batch)

        await line1.close()
        assert await anext(ev1) == Closed("line closed")
        assert await line2.say("still alive") == "sent"
        alive = await _collect_until(ev2, lambda e: e == Phase("idle"))
        assert any(isinstance(e, Said) and "still alive" in e.text for e in alive)
    finally:
        await line1.close()
        await line2.close()
        assert await acp.end_session(target.session_id) is True

    with pytest.raises(LineError):
        acp.open_line(target)


@pytest.mark.asyncio
async def test_permission_tiering_and_codex_mode(monkeypatch, tmp_path):
    for acp_kind, expected_class, expected_voice in (
        ("read", "read", True), ("search", "unknown", False), ("fetch", "unknown", False),
        ("edit", "write", True), ("move", "write", True), ("execute", "unknown", False),
        ("delete", "destructive", False), ("think", "unknown", False),
        ("switch_mode", "unknown", False), ("other", "unknown", False), (None, "unknown", False),
    ):
        assert acp.map_action_class(acp_kind, paths=["/p/a.py"], cwd="/p") == expected_class
        assert voice_approvable(Approval("id", "tool", expected_class, "reason")) is expected_voice

    # ACP calls every shell command execute; one PanCode would hold for a tap is held here too, and so is an edit
    # outside the project. The card shows the command itself, as Codex sends it, and the description for speech.
    for command, expected in (
        ("pytest -q", "execute"), ("rm -rf build", "destructive"), ("git push --force", "git_destructive"),
        ("git reset --hard HEAD~1", "git_destructive"), ("sudo make install", "system_modify"), ("pip install x", "system_modify"),
    ):
        call = {"toolCall": {"toolCallId": "t", "kind": "execute", "title": "Run command", "rawInput": {"command": command, "description": "Do it"}}}
        assert acp._build_approval(1, call, set(), "/p") == Approval("t", "command", expected, command, ("Run the tests." if expected == "execute" else "Do it.",))
    for path, expected in (("/p/src/a.py", "write"), ("src/a.py", "write"), ("/etc/hosts", "system_modify"), ("../x", "system_modify")):
        edit = {"toolCall": {"toolCallId": "t", "name": "Write", "kind": "edit", "title": "Write a", "locations": [{"path": path}]}}
        assert acp._build_approval(1, edit, {"t"}, "/p") == Approval("t:2", "Write", expected, f"Write a: {path.removeprefix('/p/')}", (path,))

    repo = _init_git_repo(tmp_path / "repo")
    target = await acp.start_session("codex", str(repo), command=FAKE_ACP_CMD)
    line = acp.open_line(target)
    try:
        await line.open()
        events = line.events()
        # Codex starts in read-only mode (enforced by REQUIRED_MODES).
        await line.say("mode-check")
        batch = await _collect_until(events, lambda e: e == Phase("idle"))
        assert [e for e in batch if isinstance(e, Said)] == [Said(text="Echo (read-only): mode-check.", kind="screen")]

        for kind, expected_class, allow, expected_opt in (
            ("execute", "execute", True, "opt-allow-once"),
            ("delete", "destructive", False, "opt-reject-once"),
        ):
            await line.say(f"perm:{kind}")
            opened = (await _collect_until(events, lambda e: isinstance(e, ApprovalOpened)))[-1]
            assert opened.approval.action_class == expected_class and voice_approvable(opened.approval) is allow
            expected_status = "granted" if allow else "denied"
            assert await line.decide(opened.approval.request_id, allow) == expected_status
            post = await _collect_until(events, lambda e: e == Phase("idle"))
            assert [e for e in post if isinstance(e, ApprovalClosed)] == [ApprovalClosed(opened.approval.request_id, expected_status)]
            assert [e for e in post if isinstance(e, Said)] == [Said(text=f"Decision was {expected_opt}.", kind="screen")]
    finally:
        await line.close()
        await acp.end_session(target.session_id)

    # Failed required-mode switch ends the session with LineError.
    monkeypatch.setenv("FAKE_ACP_FAIL_SET_MODE", "1")
    with pytest.raises(LineError, match="mode switch refused"):
        await acp.start_session("codex", str(repo), command=FAKE_ACP_CMD)
    assert acp.list_active_sessions() == []


@pytest.mark.asyncio
async def test_router_endpoints_and_project_root_containment(monkeypatch, tmp_path):
    root = tmp_path / "projects"
    repo_old = _init_git_repo(root / "old-repo")
    repo_new = _init_git_repo(root / "nested" / "new-repo")
    repo_too_deep = _init_git_repo(root / "a" / "b" / "too-deep")
    outside = _init_git_repo(tmp_path / "outside-repo")

    old_ts = time.time() - 300
    for p in (repo_old, repo_old / ".git", repo_old / ".git" / "HEAD"):
        os.utime(p, (old_ts, old_ts))

    fake_script = tmp_path / "fake-claude"
    fake_script.write_text(f"#!/bin/sh\nexec {sys.executable} {Path(__file__).parent / 'fake_acp.py'}\n")
    fake_script.chmod(0o755)
    monkeypatch.setenv("PANVOICE_PROJECTS", str(root))
    monkeypatch.setenv("PANVOICE_ACP_CLAUDE", str(fake_script))

    app = FastAPI()
    app.include_router(acp.router)
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            assert "claude" in [a["id"] for a in (await client.get("/api/agents")).json()["adapters"]]
            paths = [p["path"] for p in (await client.get("/api/agents/projects")).json()["projects"]]
            assert paths == [str(repo_new.resolve()), str(repo_old.resolve())]
            assert str(repo_too_deep.resolve()) not in paths

            # Path outside configured root or traversal is rejected.
            assert (await client.get("/api/agents/history", params={"agent": "claude", "cwd": str(outside)})).status_code == 403
            assert (await client.post("/api/agents/sessions", json={"agent": "claude", "cwd": str(outside)})).status_code == 403
            assert (await client.post("/api/agents/sessions", json={"agent": "claude", "cwd": f"{root}/../outside-repo"})).status_code == 403

            hist = (await client.get("/api/agents/history", params={"agent": "claude", "cwd": str(repo_new)})).json()
            assert hist["supported"] is True and hist["sessions"][0]["session_id"] == "hist-1"

            started = (await client.post("/api/agents/sessions", json={"agent": "claude", "cwd": str(repo_new)})).json()
            assert started == {"session_id": "fake-sess-1", "host": None, "agent": "claude"}
            assert [s["session_id"] for s in acp.list_active_sessions()] == ["fake-sess-1"]
            assert (await client.delete(f"/api/agents/sessions/{started['session_id']}")).json()["ended"] is True
            resumed = await client.post("/api/agents/sessions", json={"agent": "claude", "cwd": str(repo_new), "resume": "hist-1"})
            assert resumed.json()["session_id"] == "hist-1"
    finally:
        await acp.close_all()
