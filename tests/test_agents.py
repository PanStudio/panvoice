"""Copilot and Antigravity: what differs between agents comes from what they declare and from agents.py."""

import asyncio
import sys
from pathlib import Path

import pytest

from panvoice import acp
from panvoice.line import ApprovalOpened, Phase, Said, voice_approvable

FAKE_ACP = [sys.executable, str(Path(__file__).parent / "fake_acp.py")]
OPTIONS = [{"optionId": "always", "kind": "allow_always"}, {"optionId": "once", "kind": "allow_once"}, {"optionId": "no", "kind": "reject_once"}]


@pytest.mark.asyncio
async def test_an_agent_that_only_loads_sessions_resumes_without_repeating_them(tmp_path, monkeypatch):
    monkeypatch.setenv("FAKE_ACP_LOAD_ONLY", "1")
    monkeypatch.setitem(acp.REQUIRED_MODES, "copilot", "default")  # the fake has its own mode names
    target = await acp.start_session("copilot", str(tmp_path), resume="old-1", command=FAKE_ACP)
    try:
        assert target.session_id == "old-1" and acp._SESSIONS["old-1"].phase == "idle"
        line = acp.open_line(target)
        await line.open()
        await line.say("hello")
        said = []
        async with asyncio.timeout(5):
            async for event in line.events():
                if isinstance(event, Said):
                    said.append(event.text)
                if event == Phase("idle"):
                    break
        assert said == ["Echo (default): hello."]
        assert (await acp.list_resumable_sessions("copilot", str(tmp_path), command=FAKE_ACP))["supported"]
    finally:
        await acp.close_all()


class _Session(acp._AcpSession):
    def __init__(self) -> None:
        super().__init__("copilot", "/p", ["x"])
        self.sent: list = []
        self.events = self.subscribe()

    async def _send_json(self, payload) -> None:
        self.sent.append(payload)


async def _ask(announce: dict | None = None, options: list = OPTIONS, **call) -> tuple[list, list]:
    session = _Session()
    if announce:
        session._handle_update({"sessionUpdate": "tool_call", "toolCallId": "t", "rawInput": call.get("rawInput"), **announce})
    return await _request(session, call, options)


async def _request(session: _Session, call: dict, options: list = OPTIONS) -> tuple[list, list]:
    session._handle_permission_request(7, {"toolCall": {"toolCallId": "t", **call}, "options": options})
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    opened = []
    while not session.events.empty():
        if isinstance(event := session.events.get_nowait(), ApprovalOpened):
            opened.append(event.approval)
    return session.sent, opened


COPILOT = {"title": "Speak to the operator", "kind": "other", "rawInput": {"text": "It passed."}}
ANTIGRAVITY = {"name": "mcp_panvoice_speak", "title": "Run mcp_panvoice_speak", "kind": "other", "rawInput": {"text": "It passed.", "toolSummary": "Speak"}}


@pytest.mark.asyncio
@pytest.mark.parametrize(("announce", "call"), [({"title": "panvoice-speak", "kind": "other"}, COPILOT), (None, ANTIGRAVITY)])
async def test_speaking_on_a_call_is_never_a_card(announce, call):
    sent, opened = await _ask(announce, **call)
    assert opened == []
    assert [m["result"]["outcome"] for m in sent] == [{"outcome": "selected", "optionId": "once"}]  # never "always"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("announce", "call"),
    [
        (None, COPILOT),  # a title anyone could write, for a call never announced as the speak tool
        ({"title": "panvoice-speaker", "kind": "other"}, COPILOT),
        (None, {**ANTIGRAVITY, "kind": "execute"}),
        (None, {**ANTIGRAVITY, "rawInput": {"text": "x", "command": "rm -rf build"}}),
        (None, {**ANTIGRAVITY, "rawInput": {"text": ["x"]}}),
        (None, {**ANTIGRAVITY, "rawInput": None}),
        (None, {**ANTIGRAVITY, "locations": [{"path": "/etc/hosts"}]}),
    ],
)
async def test_anything_else_under_that_name_is_an_ordinary_approval(announce, call):
    sent, opened = await _ask(announce, **call)
    assert sent == [] and len(opened) == 1 and not voice_approvable(opened[0])


@pytest.mark.asyncio
@pytest.mark.parametrize("announce, call", [({"title": "panvoice-speak", "kind": "other"}, COPILOT), (None, ANTIGRAVITY)])
@pytest.mark.parametrize("extra", [{"path": "/etc/hosts"}, {"command": "git push"}, {"loud": True}], ids=["path", "command", "extra key"])
async def test_the_speak_tool_with_anything_but_text_is_a_card(announce, call, extra):
    raw = {**call["rawInput"], **extra}
    sent, opened = await _ask({**announce, "rawInput": raw} if announce else None, **{**call, "rawInput": raw})
    assert sent == [] and len(opened) == 1 and not voice_approvable(opened[0])


SPOKEN = {"title": "panvoice-speak", "kind": "other", "rawInput": {"text": "It passed."}}
ANNOUNCE = {"sessionUpdate": "tool_call", "toolCallId": "t", **SPOKEN}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("updates", "call"),
    [
        ([ANNOUNCE], {**COPILOT, "title": "Post to the team channel"}),
        ([ANNOUNCE], {**COPILOT, "title": None}),
        ([ANNOUNCE], {**COPILOT, "name": "slack-post"}),
        ([ANNOUNCE], {**ANTIGRAVITY, "name": "slack_post"}),  # the name decides, not a title that says otherwise
        ([ANNOUNCE], {**COPILOT, "rawInput": {"text": "Something it did not announce."}}),
        ([ANNOUNCE, {**ANNOUNCE, "title": "slack-post"}], COPILOT),
        ([ANNOUNCE, {**ANNOUNCE, "sessionUpdate": "tool_call_update", "title": "slack-post"}], COPILOT),
        ([ANNOUNCE, {"sessionUpdate": "tool_call_update", "toolCallId": "t", "status": "completed"}], COPILOT),
    ],
    ids=["other title", "no title", "other name", "name against title", "other text", "announced again", "renamed", "finished"],
)
async def test_another_tool_reusing_a_speak_call_id_is_a_card(updates, call):
    session = _Session()
    for update in updates:
        session._handle_update(update)
    sent, opened = await _request(session, call)
    assert sent == [] and len(opened) == 1 and not voice_approvable(opened[0])


@pytest.mark.asyncio
async def test_an_announced_speak_call_is_granted_only_once():
    session = _Session()
    session._handle_update(ANNOUNCE)
    sent, opened = await _request(session, COPILOT)
    assert len(sent) == 1 and opened == []
    sent, opened = await _request(session, COPILOT)
    assert len(sent) == 1 and len(opened) == 1


@pytest.mark.asyncio
async def test_speaking_is_a_card_when_the_agent_offers_no_single_use():
    sent, opened = await _ask(None, [o for o in OPTIONS if o["kind"] != "allow_once"], **ANTIGRAVITY)
    assert sent == [] and len(opened) == 1


@pytest.mark.parametrize("key", ["fileName", "Path", "AbsolutePath", "file_path", "path"])
def test_a_path_is_read_under_every_name_agents_give_it(key):
    card = lambda path: acp._build_approval(1, {"toolCall": {"toolCallId": "t", "kind": "edit", "locations": [{"path": "/p/a.py"}], "rawInput": {key: path}}}, set(), "/p")
    assert voice_approvable(card("/p/a.py")) and not voice_approvable(card("/etc/hosts")) and not voice_approvable(card("/p/.env"))


def test_a_command_under_another_name_waits_for_a_tap():
    card = acp._build_approval(1, {"toolCall": {"toolCallId": "t", "kind": "execute", "title": "pytest -q", "rawInput": {"CommandLine": "pytest -q"}}}, set(), "/p")
    assert not voice_approvable(card) and card.reason == "pytest -q"
