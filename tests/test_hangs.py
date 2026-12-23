"""One session or machine that stops answering never holds up the others, and an answer never goes to the wrong question."""

import asyncio
import sys
import time
from pathlib import Path

import pytest

from panvoice import acp, pancode
from panvoice.line import LineError, Target
from panvoice.pancode import AttachLine, list_sessions
from panvoice.push import PushService
from panvoice.server import WatchHub

TESTS = Path(__file__).parent
FAKE_ACP = [sys.executable, str(TESTS / "fake_acp.py")]


def _script(path: Path, body: str) -> str:
    path.write_text(f"#!/bin/sh\n{body}\n")
    path.chmod(0o755)
    return str(path)


@pytest.fixture
def hub(tmp_path, monkeypatch):
    monkeypatch.setenv("PANVOICE_STATE_DIR", str(tmp_path / "state"))
    return WatchHub(PushService(tmp_path / "state"))


@pytest.mark.asyncio
async def test_an_attach_that_never_answers_does_not_hold_up_another_session(hub, tmp_path, monkeypatch):
    fake = f'exec "{sys.executable}" "{TESTS / "fake_pancode.py"}" "$@"'
    monkeypatch.setenv("PANVOICE_PANCODE", _script(tmp_path / "pancode", f'[ "$3" = hung ] && sleep 60\n{fake}'))
    stuck = asyncio.create_task(hub.watch("hung"))
    try:
        await asyncio.sleep(0.2)
        await asyncio.wait_for(hub.watch("fine"), 5)
        await asyncio.wait_for(hub.unwatch("fine"), 5)
        assert not stuck.done()
    finally:
        stuck.cancel()
        await asyncio.gather(stuck, return_exceptions=True)
        await hub.close()


@pytest.mark.asyncio
async def test_a_host_that_never_answers_ends_with_a_reason(tmp_path, monkeypatch):
    monkeypatch.setattr(pancode, "_CLI_TIMEOUT", 0.3, raising=False)
    monkeypatch.setattr(pancode, "_HELLO_TIMEOUT", 0.3, raising=False)
    silent = _script(tmp_path / "pancode", "sleep 60")
    start = time.monotonic()
    with pytest.raises(LineError, match="did not answer"):
        await asyncio.wait_for(list_sessions(pancode=silent), 5)
    line = AttachLine(Target("s1"), pancode=silent)
    with pytest.raises(LineError, match="did not answer"):
        await asyncio.wait_for(line.open(), 5)
    await asyncio.wait_for(line.close(), 5)
    assert time.monotonic() - start < 4


_ANSWERS_LATE = """
import json, sys, time
def out(d): print(json.dumps({"v": 2, **d}), flush=True)
out({"type": "hello", "role": "pair", "manifest": {"commands": ["say", "ask"]}})
for raw in sys.stdin:
    cmd = json.loads(raw)
    if cmd["type"] == "bye": break
    if cmd.get("text") == "never": continue
    time.sleep(0.2)
    if cmd["text"] == "one": out({"type": "error", "command": "say", "message": "one refused"})
    else: out({"type": "ok", "command": "say", "detail": cmd["text"] + " ok"})
"""


@pytest.fixture
def late(tmp_path) -> AttachLine:
    (tmp_path / "late.py").write_text(_ANSWERS_LATE)
    return AttachLine(Target("s1"), pancode=_script(tmp_path / "pancode", f'exec "{sys.executable}" "{tmp_path / "late.py"}"'))


@pytest.mark.asyncio
async def test_the_answer_to_an_abandoned_command_is_not_given_to_the_next_one(late):
    await late.open()
    try:
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(late.say("one"), 0.05)
        await asyncio.sleep(0.4)
        assert await asyncio.wait_for(late.say("two"), 5) == "two ok"
        assert await asyncio.wait_for(late.say("three"), 5) == "three ok"
    finally:
        await late.close()


@pytest.mark.asyncio
async def test_a_command_pancode_never_answers_ends_with_a_reason(late, monkeypatch):
    monkeypatch.setattr(pancode, "_REPLY_TIMEOUT", 0.2, raising=False)
    await late.open()
    try:
        with pytest.raises(LineError, match="did not answer"):
            await asyncio.wait_for(late.say("never"), 5)
    finally:
        await late.close()


@pytest.mark.asyncio
async def test_two_sessions_never_share_an_approval_id(hub, tmp_path):
    """Each agent numbers its own tool calls, so two can use one id; a tap on one card must not answer the other."""
    sessions = []
    try:
        for name in ("A", "B"):
            target = await acp.start_session("claude", str(tmp_path), command=FAKE_ACP)
            session = acp._SESSIONS.pop(target.session_id)  # the fake names every first session alike
            session.target = Target(name, agent="claude")
            acp._SESSIONS[name] = session
            sessions.append(session)
            await hub.watch(name)
            await session.say("perm:delete")
        async with asyncio.timeout(5):
            while len(hub.open_approval_events()) < 2:
                await asyncio.sleep(0.02)
        first, second = (next(iter(s._pending_perms)) for s in sessions)
        assert first != second
        await hub.decide(first, False)
        assert not sessions[0]._pending_perms and list(sessions[1]._pending_perms) == [second]
    finally:
        await acp.close_all()
        await hub.close()
