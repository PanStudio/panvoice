"""A caller can follow up while the agent is still writing, and is never left in a long silence."""

import asyncio
import sys
from pathlib import Path

import pytest

from panvoice import acp
from panvoice.line import Manifest, Phase, RunEvent, Said
from panvoice.voice import bridge
from test_approvals import _Call, _card

FAKE_ACP = [sys.executable, str(Path(__file__).parent / "fake_acp.py")]


async def _until_idle(events) -> list:
    seen = []
    async with asyncio.timeout(5):
        async for event in events:
            seen.append(event)
            if event == Phase("idle"):
                return seen


@pytest.mark.asyncio
async def test_what_is_said_during_a_turn_is_sent_when_it_ends(tmp_path):
    target = await acp.start_session("claude", str(tmp_path), command=FAKE_ACP)
    line = acp.open_line(target)
    try:
        await line.open()
        await line.say("perm:edit")
        async with asyncio.timeout(5):
            while not acp._SESSIONS[target.session_id]._pending_perms:
                await asyncio.sleep(0.01)
        assert await line.say("and then this") == "queued"
        assert await line.say("and that") == "queued"
        [request_id] = acp._SESSIONS[target.session_id]._pending_perms
        await line.decide(request_id, True)
        seen = await _until_idle(line.events())
        # One idle, after both turns: in between, the agent goes straight on to what was asked meanwhile.
        assert [e.text for e in seen if isinstance(e, Said)][-1] == "Echo (default): and then this\n\nand that."
        assert sum(isinstance(e, RunEvent) for e in seen) == 2
    finally:
        await acp.close_all()


@pytest.mark.asyncio
async def test_stop_drops_what_was_queued(tmp_path):
    target = await acp.start_session("claude", str(tmp_path), command=FAKE_ACP)
    line = acp.open_line(target)
    try:
        await line.open()
        await line.say("slow")
        await asyncio.sleep(0.05)
        assert await line.say("never sent") == "queued"
        await line.interrupt()
        seen = await _until_idle(line.events())
        assert not any("never sent" in e.text for e in seen if isinstance(e, Said))
        assert await line.say("hello") == "sent"
    finally:
        await acp.close_all()


def _calling(monkeypatch, result: str = "sent") -> _Call:
    monkeypatch.setattr(bridge, "_STILL_AFTER", 0.3, raising=False)
    call = _Call()

    async def say(_text: str) -> str:
        return result

    call.line.say = say
    call.bridge._manifest = Manifest(frozenset({"say", "decide"}))
    call.bridge.start()
    return call


@pytest.mark.asyncio
async def test_a_long_silence_is_broken_once(monkeypatch):
    call = _calling(monkeypatch)
    try:
        await asyncio.sleep(0.1)
        await call.opens(Phase("working"))
        await call.says("run the tests")
        await asyncio.sleep(1)
        assert call.said.count("Still working on it.") == 1
        await call.opens(Said("They pass.", "response"))
        assert call.said[-1] == "They pass."
    finally:
        await call.bridge.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize("ends", ["answered", "card"])
async def test_nothing_is_said_over_an_answer_or_an_open_card(monkeypatch, ends):
    call = _calling(monkeypatch)
    try:
        await asyncio.sleep(0.1)
        await call.opens(Phase("working"))
        await call.says("run the tests")
        # Words after a card would make the caller's next yes mean something else.
        await call.opens(Said("They pass.", "response") if ends == "answered" else _card("a", "Run the tests."))
        await asyncio.sleep(0.6)
        assert "Still working on it." not in call.said
    finally:
        await call.bridge.cleanup()


@pytest.mark.asyncio
async def test_the_caller_hears_that_a_request_waits_its_turn(monkeypatch):
    call = _calling(monkeypatch, "queued")
    try:
        await asyncio.sleep(0.1)
        await call.opens(Phase("working"))
        await call.says("run the tests")
        assert call.said[-1] == "I'll do that next. Say stop to drop everything."
        # Once the answer was spoken the agent is only writing it down, so the wait is short and not worth a word.
        await call.opens(Said("They pass.", "response"))
        await call.says("now run the linter")
        assert "next" not in call.said[-1]
    finally:
        await call.bridge.cleanup()
