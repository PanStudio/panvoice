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
from panvoice.line import (
    Approval,
    ApprovalClosed,
    ApprovalOpened,
    Closed,
    LineError,
    Phase,
    RunEvent,
    Said,
    Target,
    voice_approvable,
)

FAKE_ACP_CMD = [sys.executable, str(Path(__file__).parent / "fake_acp.py")]


def _init_git_repo(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "init", "-q"], cwd=path, check=True)
    return path


async def _collect_until(aiter, predicate, timeout: float = 5.0) -> list:
    items = []
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"timed out collecting events; got {items!r}")
        item = await asyncio.wait_for(anext(aiter), timeout=remaining)
        items.append(item)
        if predicate(item):
            return items


@pytest.mark.asyncio
async def test_protocol_mapping_fanout_brief_and_cancel(tmp_path):
    repo = _init_git_repo(tmp_path / "repo")
    target = await acp.start_session("claude", str(repo), command=FAKE_ACP_CMD)
    assert target == Target(session_id="fake-sess-1", host=None, agent="claude")

    line1 = acp.open_line(target)
    line2 = acp.open_line(target)
    try:
        m1 = await line1.open()
        m2 = await line2.open()
        assert m1 == m2
        assert m1.commands == frozenset({"say", "brief", "interrupt", "decide"})
        assert "ask" not in m1.commands
        assert "reply" not in m1.commands
        assert "screen" in m1.instruction.lower()
        assert "aloud" in m1.instruction.lower()

        with pytest.raises(LineError):
            await line1.ask("side question")
        with pytest.raises(LineError):
            await line1.reply("q1", ())

        ev1 = line1.events()
        ev2 = line2.events()

        # say returns immediately while the turn streams; chunks coalesce into one Said.
        ack = await line1.say("hello world")
        assert ack == "sent"

        batch1 = await _collect_until(ev1, lambda e: isinstance(e, RunEvent))
        batch2 = await _collect_until(ev2, lambda e: isinstance(e, RunEvent))
        assert batch1 == batch2
        said_events = [e for e in batch1 if isinstance(e, Said)]
        assert said_events == [Said(text="Echo (default): hello world.", kind="response")]
        assert batch1[-1] == RunEvent("run.completed", {"stop_reason": "end_turn"})

        # brief synthesizes locally with state, duration, and first sentence of last response.
        summary = await line1.brief()
        assert summary.startswith("Idle for ")
        assert "Echo (default): hello world." in summary

        # Plan updates and tool calls become Phase changes, never speech.
        await line1.say("plan")
        plan_batch = await _collect_until(ev1, lambda e: isinstance(e, RunEvent))
        await _collect_until(ev2, lambda e: isinstance(e, RunEvent))
        phases = [e.phase for e in plan_batch if isinstance(e, Phase)]
        assert "planning" in phases
        assert "tool:read" in phases
        assert [e for e in plan_batch if isinstance(e, Said)] == [
            Said(text="Plan complete. All files checked.", kind="response")
        ]

        # Refusal stopReason becomes run.failed.
        await line1.say("fail")
        fail_batch = await _collect_until(ev1, lambda e: isinstance(e, RunEvent))
        await _collect_until(ev2, lambda e: isinstance(e, RunEvent))
        assert fail_batch[-1] == RunEvent("run.failed", {"stop_reason": "refusal"})

        # interrupt sends session/cancel and completes with run.failed (stop_reason=cancelled).
        await line1.say("slow")
        assert (await line1.brief()).startswith("Working for ")
        await asyncio.sleep(0.05)
        assert await line1.interrupt() == "cancelled"
        cancel_batch = await _collect_until(ev1, lambda e: isinstance(e, RunEvent))
        await _collect_until(ev2, lambda e: isinstance(e, RunEvent))
        assert cancel_batch[-1] == RunEvent("run.failed", {"stop_reason": "cancelled"})

        # Closing one consumer leaves the shared process and second consumer alive.
        await line1.close()
        assert await anext(ev1) == Closed("line closed")
        assert await line2.say("still alive") == "sent"
        alive_batch = await _collect_until(ev2, lambda e: isinstance(e, RunEvent))
        assert any(isinstance(e, Said) and "still alive" in e.text for e in alive_batch)
    finally:
        await line1.close()
        await line2.close()
        assert await acp.end_session(target.session_id) is True

    # After ending the session, open_line rejects it and no process lingers.
    with pytest.raises(LineError):
        acp.open_line(target)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("acp_kind", "expected_class", "expected_voice"),
    [
        ("read", "read", True),
        ("search", "read", True),
        ("fetch", "read", True),
        ("edit", "write", True),
        ("move", "write", True),
        ("execute", "execute", True),
        ("delete", "destructive", False),
        ("think", "unknown", False),
        ("switch_mode", "unknown", False),
        ("other", "unknown", False),
        ("missing", "unknown", False),
    ],
)
async def test_permission_tiering_and_decide_options(tmp_path, acp_kind, expected_class, expected_voice):
    assert acp.map_action_class(None if acp_kind == "missing" else acp_kind) == expected_class
    assert voice_approvable(Approval("id", "tool", expected_class, "reason")) is expected_voice

    repo = _init_git_repo(tmp_path / f"repo-{acp_kind}")
    target = await acp.start_session("codex", str(repo), command=FAKE_ACP_CMD)
    line = acp.open_line(target)
    try:
        await line.open()
        events = line.events()

        allow = expected_voice
        await line.say(f"perm:{acp_kind}")
        pre = await _collect_until(events, lambda e: isinstance(e, ApprovalOpened))
        opened = pre[-1]
        assert isinstance(opened, ApprovalOpened)
        assert opened.approval.action_class == expected_class
        assert voice_approvable(opened.approval) is expected_voice

        status = await line.decide(opened.approval.request_id, allow)
        assert status == ("granted" if allow else "denied")

        post = await _collect_until(events, lambda e: isinstance(e, RunEvent))
        closed_events = [e for e in post if isinstance(e, ApprovalClosed)]
        assert closed_events == [ApprovalClosed(opened.approval.request_id, "granted" if allow else "denied")]

        expected_option = "opt-allow-once" if allow else "opt-reject-once"
        said_events = [e for e in post if isinstance(e, Said)]
        assert said_events == [Said(text=f"Decision was {expected_option}.", kind="response")]
        assert post[-1] == RunEvent("run.completed", {"stop_reason": "end_turn"})
    finally:
        await line.close()
        await acp.end_session(target.session_id)


@pytest.mark.asyncio
async def test_session_load_suppresses_replay_and_preserves_last_response(monkeypatch, tmp_path):
    monkeypatch.setenv("FAKE_ACP_LOAD_ONLY", "1")
    repo = _init_git_repo(tmp_path / "repo")
    target = await acp.start_session("codex", str(repo), resume="hist-1", command=FAKE_ACP_CMD)
    line = acp.open_line(target)
    try:
        await line.open()
        summary = await line.brief()
        assert "Latest historical reply." in summary
        assert "Old answer" not in summary
    finally:
        await line.close()
        await acp.end_session(target.session_id)


@pytest.mark.asyncio
async def test_router_endpoints_and_project_root_containment(monkeypatch, tmp_path):
    root = tmp_path / "projects"
    repo_old = _init_git_repo(root / "old-repo")
    repo_new = _init_git_repo(root / "nested" / "new-repo")
    repo_too_deep = _init_git_repo(root / "a" / "b" / "too-deep")
    outside = _init_git_repo(tmp_path / "outside-repo")

    # Make new-repo strictly newer than old-repo.
    old_ts = time.time() - 300
    os.utime(repo_old, (old_ts, old_ts))
    os.utime(repo_old / ".git", (old_ts, old_ts))
    os.utime(repo_old / ".git" / "HEAD", (old_ts, old_ts))

    fake_script = tmp_path / "fake-claude"
    fake_script.write_text(f"#!/bin/sh\nexec {sys.executable} {Path(__file__).parent / 'fake_acp.py'}\n")
    fake_script.chmod(0o755)

    monkeypatch.setenv("PANVOICE_PROJECTS", str(root))
    monkeypatch.setenv("PANVOICE_ACP_CLAUDE", str(fake_script))

    app = FastAPI()
    app.include_router(acp.router)

    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r_adapters = await client.get("/api/agents")
            assert r_adapters.status_code == 200
            ids = [a["id"] for a in r_adapters.json()["adapters"]]
            assert "claude" in ids

            r_projects = await client.get("/api/agents/projects")
            assert r_projects.status_code == 200
            paths = [p["path"] for p in r_projects.json()["projects"]]
            assert paths == [str(repo_new.resolve()), str(repo_old.resolve())]
            assert str(repo_too_deep.resolve()) not in paths

            # Path outside configured root is rejected for both history and session start.
            r_bad_hist = await client.get("/api/agents/history", params={"agent": "claude", "cwd": str(outside)})
            assert r_bad_hist.status_code == 403
            r_bad_start = await client.post("/api/agents/sessions", json={"agent": "claude", "cwd": str(outside)})
            assert r_bad_start.status_code == 403
            r_traversal = await client.post(
                "/api/agents/sessions",
                json={"agent": "claude", "cwd": f"{root}/../outside-repo"},
            )
            assert r_traversal.status_code == 403

            # History succeeds inside configured root.
            r_hist = await client.get("/api/agents/history", params={"agent": "claude", "cwd": str(repo_new)})
            assert r_hist.status_code == 200
            hist_body = r_hist.json()
            assert hist_body["supported"] is True
            assert hist_body["sessions"][0]["session_id"] == "hist-1"

            # Starting a session returns the Target JSON and registers the live session.
            r_start = await client.post("/api/agents/sessions", json={"agent": "claude", "cwd": str(repo_new)})
            assert r_start.status_code == 200
            started = r_start.json()
            assert started == {"session_id": "fake-sess-1", "host": None, "agent": "claude"}

            r_list = await client.get("/api/agents/sessions")
            assert r_list.status_code == 200
            assert len(r_list.json()["sessions"]) == 1

            # Ending the session removes it and stops the process.
            r_del = await client.delete(f"/api/agents/sessions/{started['session_id']}")
            assert r_del.status_code == 200
            assert r_del.json()["ended"] is True
    finally:
        await acp.close_all()
