import asyncio
import json
import os
import socket
import stat
from pathlib import Path

import httpx
import pytest
import uvicorn

from panvoice.push import PushService
from panvoice.server import WatchHub, create_app

FAKE_PANCODE = str(Path(__file__).parent / "fake_pancode.py")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.mark.asyncio
async def test_daemon_watch_sse_approval_say_and_push(monkeypatch, tmp_path):
    state_dir, refuse_file = tmp_path / "state", tmp_path / "refuse"
    for k, v in (
        ("PANVOICE_PANCODE", FAKE_PANCODE), ("PANVOICE_STATE_DIR", str(state_dir)),
        ("PANVOICE_ALLOW", "alice@example.com"), ("PANVOICE_REWATCH_SECS", "0.1"),
        ("FAKE_PANCODE_REPLY", "1"), ("FAKE_PANCODE_EMIT_EVENTS", "1"),
        ("FAKE_PANCODE_REFUSE_FILE", str(refuse_file)), ("FAKE_PANCODE_CEILING", "pair"), ("FAKE_PANCODE_TALK", "1"),
    ):
        monkeypatch.setenv(k, v)

    app = create_app()
    pushed: list[dict] = []
    monkeypatch.setattr(app.state.push, "send_background", pushed.append)

    port = _free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    srv_task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.02)

    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=10.0) as client:
            assert (await client.get("/api/push/key", headers={"Tailscale-User-Login": "mallory@example.com"})).status_code == 403
            assert (await client.get("/api/push/key")).status_code == 403
            allowed = await client.get("/api/push/key", headers={"Tailscale-User-Login": "alice@example.com"})
            assert allowed.status_code == 200 and allowed.json()["publicKey"]

            client.headers["Tailscale-User-Login"] = "alice@example.com"
            assert (await client.post("/api/offer", json={"sdp": "v=0", "type": "offer"})).status_code == 422
            sub = await client.post("/api/push/subscribe", json={"subscription": {"endpoint": "https://push.example/sub1", "keys": {"p256dh": "k", "auth": "a"}}})
            assert sub.status_code == 200 and sub.json() == {"ok": True}

            body = (await client.post("/api/watch", json={"session": "s1"})).json()
            assert body == {"session": "s1", "host": None, "role": "pair", "commands": ["ask", "brief", "decide", "interrupt", "reply", "say", "talk"], "notice": ""}

            watched_file = state_dir / "watched.json"
            assert stat.S_IMODE(os.stat(watched_file).st_mode) == 0o600
            assert json.loads(watched_file.read_text(encoding="utf-8"))[0]["session"] == "s1"

            for _ in range(40):
                if app.state.hub.open_approval_events() and app.state.hub.open_question_events() and len(pushed) >= 4:
                    break
                await asyncio.sleep(0.05)

            assert [p["kind"] for p in pushed] == ["approval", "question", "run.completed", "run.failed"]
            assert pushed[2]["quiet"] is True and pushed[3]["quiet"] is True

            received, typed = [], None
            async with client.stream("GET", "/api/events") as stream:
                assert stream.status_code == 200
                async for line in stream.aiter_lines():
                    if line.startswith("data: "):
                        received.append(json.loads(line[6:]))
                        if len(received) == 2:
                            # A typed reply goes over talk and streams back as one said event growing per clause.
                            typed = asyncio.create_task(client.post("/api/sessions/s1/say", json={"text": "hello"}))
                        if received[-1].get("text") == "All quiet. Tests pass.":
                            break
            assert (await typed).json() == {"detail": "answered"}
            said = [(e["text"], e["kind"]) for e in received[2:] if e["type"] == "said" and e.get("talk") == received[-1]["talk"]]
            assert said == [("All quiet.", "response"), ("All quiet. Tests pass.", "response")]
            ev = received[0]
            assert (ev["type"], ev["session"], ev["request_id"], ev["tool"], ev["action_class"], ev["voice_approvable"]) == (
                "approval", "s1", "r1", "bash", "git_destructive", False,
            )
            assert (received[1]["type"], received[1]["request_id"]) == ("question", "q1")

            assert (await client.post("/api/approvals/r1", json={"allow": True})).json() == {"detail": "answered"}
            assert (await client.post("/api/questions/q1", json={"answers": [{"options": ["main"], "text": ""}]})).json() == {"detail": "answered"}

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app, client=("100.64.0.9", 50000)), base_url="http://test") as rc:
            assert (await rc.get("/api/push/key")).status_code == 403
    finally:
        server.should_exit = True
        await srv_task

    # Rewatcher must not spawn attach while session is uncallable, then attaches once when callable.
    attach_log = tmp_path / "attach_spawns.log"
    monkeypatch.setenv("FAKE_PANCODE_ATTACH_COUNT_FILE", str(attach_log))
    refuse_file.write_text("closed", encoding="utf-8")
    app2 = create_app()
    async with app2.router.lifespan_context(app2):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app2, client=("127.0.0.1", 50000)),
            base_url="http://127.0.0.1",
            headers={"Tailscale-User-Login": "alice@example.com"},
        ) as client:
            await asyncio.sleep(0.35)
            assert not attach_log.exists(), "rewatcher spawned attach while session was uncallable"
            s_closed = (await client.get("/api/sessions")).json()["sessions"]
            assert any(s["id"] == "s1" and s["watched"] is True and s["callable"] is False for s in s_closed)

            refuse_file.unlink()
            for _ in range(30):
                if any(s["id"] == "s1" and s["callable"] is True for s in (await client.get("/api/sessions")).json()["sessions"]):
                    break
                await asyncio.sleep(0.05)
            else:
                pytest.fail("Persisted watched session did not automatically re-watch")
            assert len(attach_log.read_text(encoding="utf-8").splitlines()) == 1


@pytest.mark.asyncio
async def test_identity_rules_and_dev_bypass(monkeypatch, tmp_path, caplog):
    monkeypatch.setenv("PANVOICE_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.delenv("PANVOICE_ALLOW", raising=False)
    monkeypatch.delenv("PANVOICE_DEV", raising=False)

    app = create_app()
    with caplog.at_level("WARNING", logger="panvoice.server"):
        async with app.router.lifespan_context(app):
            assert any("PANVOICE_ALLOW" in r.message and "PANVOICE_DEV" in r.message for r in caplog.records)
            loopback = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
            remote = httpx.ASGITransport(app=app, client=("100.64.0.9", 50000))

            async with httpx.AsyncClient(transport=loopback, base_url="http://127.0.0.1") as client:
                r = await client.get("/api/push/key")
                assert r.status_code == 403 and "PANVOICE_ALLOW" in r.json()["detail"] and "PANVOICE_DEV" in r.json()["detail"]
                assert (await client.get("/api/push/key", headers={"Tailscale-User-Login": "alice@example.com"})).status_code == 403

            monkeypatch.setenv("PANVOICE_DEV", "1")
            async with httpx.AsyncClient(transport=loopback, base_url="http://127.0.0.1") as client:
                assert (await client.get("/api/push/key")).status_code == 200
                assert (await client.get("/api/push/key", headers={"Tailscale-User-Login": "mallory@example.com"})).status_code == 403
            async with httpx.AsyncClient(transport=remote, base_url="http://100.64.0.9") as rclient:
                assert (await rclient.get("/api/push/key")).status_code == 403

            monkeypatch.delenv("PANVOICE_DEV", raising=False)
            monkeypatch.setenv("PANVOICE_ALLOW", "alice@example.com")
            async with httpx.AsyncClient(transport=loopback, base_url="http://127.0.0.1") as client:
                assert (await client.get("/api/push/key")).status_code == 403
                assert (await client.get("/api/push/key", headers={"Tailscale-User-Login": "alice@example.com"})).status_code == 200
                assert (await client.get("/api/push/key", headers={"Tailscale-User-Login": "bob@example.com"})).status_code == 403

            # The 0600 MCP token opens only the speak endpoint, only from loopback, never under a Tailscale identity.
            token_file = tmp_path / "state" / "mcp-token"
            assert token_file.stat().st_mode & 0o777 == 0o600
            bearer = {"Authorization": f"Bearer {token_file.read_text()}"}
            speak = ("/api/sessions/acp-x/speak", {"text": "hi"})
            async with httpx.AsyncClient(transport=loopback, base_url="http://127.0.0.1") as client:
                assert (await client.post(speak[0], json=speak[1], headers=bearer)).status_code == 404  # past identity
                for wrong in (b"Bearer nope", "Bearer \xe9".encode("latin-1")):
                    assert (await client.post(speak[0], json=speak[1], headers={"Authorization": wrong})).status_code == 403
                assert (await client.get("/api/push/key", headers=bearer)).status_code == 403
                assert (await client.post("/api/approvals/r1", json={"allow": True}, headers=bearer)).status_code == 403
                mallory = {**bearer, "Tailscale-User-Login": "mallory@example.com"}
                assert (await client.post(speak[0], json=speak[1], headers=mallory)).status_code == 403
            async with httpx.AsyncClient(transport=remote, base_url="http://100.64.0.9") as rclient:
                assert (await rclient.post(speak[0], json=speak[1], headers=bearer)).status_code == 403


@pytest.mark.asyncio
async def test_pages_push_by_urgency_ack_and_no_double_push_after_restart(monkeypatch, tmp_path):
    acks = tmp_path / "acks"
    monkeypatch.setenv("PANVOICE_PANCODE", FAKE_PANCODE)
    monkeypatch.setenv("FAKE_PANCODE_ACK_FILE", str(acks))
    pushed: list[dict] = []

    async def notify(payload: dict) -> bool:
        pushed.append(payload)
        return True

    # The second hub is a daemon restart; the fake replays every page to it, as PanCode does for an ack it lost.
    for attach in (1, 2):
        hub = WatchHub(PushService(state_dir=tmp_path / "state"))
        monkeypatch.setattr(hub._push, "notify", notify)
        await hub.watch("s1")
        for _ in range(60):
            if acks.exists() and len(acks.read_text().split()) == 3 * attach:
                break
            await asyncio.sleep(0.05)
        await hub.close()

    assert sorted((p["page_id"], p["urgency"], p["quiet"]) for p in pushed) == [
        ("pg-high", "high", False), ("pg-low", "low", True), ("pg-normal", "normal", False),
    ]
    assert sorted(acks.read_text().split()) == sorted(["pg-high", "pg-low", "pg-normal"] * 2)
    assert stat.S_IMODE(os.stat(tmp_path / "state" / "pages.json").st_mode) == 0o600
    assert len(hub.open_page_events()) == 3
    assert sorted(hub.unheard_pages("s1", None)) == [(f"pg-{u}", f"I need you on pg-{u}.") for u in ("high", "low", "normal")]
    for page_id in ("pg-high", "pg-low", "pg-normal"):
        hub.heard(page_id)
    assert hub.unheard_pages("s1", None) == [] and hub.open_page_events() == []

    # While a call to the session is live, the call speaks a new page: it is recorded and acked, never pushed.
    pushed.clear()
    hub = WatchHub(PushService(state_dir=tmp_path / "live"))
    monkeypatch.setattr(hub._push, "notify", notify)
    hub.live_calls[(None, "s1")] += 1
    await hub.watch("s1")
    for _ in range(60):
        if len(acks.read_text().split()) == 9:
            break
        await asyncio.sleep(0.05)
    await hub.close()
    assert pushed == [] and len(acks.read_text().split()) == 9 and len(hub.open_page_events()) == 3
