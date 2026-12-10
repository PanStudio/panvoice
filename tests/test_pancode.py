from pathlib import Path

import pytest

from panvoice.line import (
    Approval,
    ApprovalClosed,
    ApprovalOpened,
    Closed,
    LineError,
    Manifest,
    Phase,
    Said,
    Target,
)
from panvoice.line import voice_approvable
from panvoice.pancode import AttachLine

FAKE_PANCODE = str(Path(__file__).parent / "fake_pancode.py")


async def _take(aiter, count: int) -> list:
    items = []
    async for item in aiter:
        items.append(item)
        if len(items) == count:
            break
    return items


@pytest.mark.asyncio
async def test_role_downgrade_and_capabilities():
    pair_line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    try:
        manifest = await pair_line.open()
        assert pair_line.role == "approver"
        assert manifest == Manifest(commands=frozenset({"decide"}))
    finally:
        await pair_line.close()

    observer_line = AttachLine(Target("s1"), role="observer", pancode=FAKE_PANCODE)
    try:
        manifest = await observer_line.open()
        assert observer_line.role == "observer"
        assert manifest == Manifest(commands=frozenset())
    finally:
        await observer_line.close()


@pytest.mark.asyncio
async def test_events_and_voice_tiering():
    line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    try:
        await line.open()
        events = await _take(line.events(), 3)
        assert events == [
            Phase("streaming"),
            Said(text="Tests are running.", kind="response"),
            ApprovalOpened(
                Approval(
                    request_id="r1",
                    tool="bash",
                    action_class="git_destructive",
                    reason="git reset --hard",
                    consequence=("Discards local changes.",),
                )
            ),
        ]
        assert not voice_approvable(events[2].approval)
    finally:
        await line.close()

    for action_class in ("read", "write", "execute", "dispatch"):
        assert voice_approvable(Approval("id", "tool", action_class, "reason"))
    for action_class in ("git_destructive", "network", "secret"):
        assert not voice_approvable(Approval("id", "tool", action_class, "reason"))


@pytest.mark.asyncio
@pytest.mark.parametrize(("allow", "expected_status"), [(True, "granted"), (False, "denied")])
async def test_decide_round_trip(allow: bool, expected_status: str):
    line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    try:
        await line.open()
        events = line.events()
        await _take(events, 3)

        detail = await line.decide("r1", allow)
        assert detail == "answered"

        closed = await anext(events)
        assert closed == ApprovalClosed(request_id="r1", status=expected_status)
    finally:
        await line.close()


@pytest.mark.asyncio
async def test_refused_say():
    line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    try:
        await line.open()
        with pytest.raises(LineError, match="your role cannot say"):
            await line.say("status update")
    finally:
        await line.close()


@pytest.mark.asyncio
async def test_close_ends_event_stream():
    line = AttachLine(Target("s1"), role="pair", pancode=FAKE_PANCODE)
    await line.open()
    events = line.events()
    await _take(events, 3)

    await line.close()
    remaining = [event async for event in events]
    assert remaining == [Closed("client left")]
    assert line._proc.returncode == 0
