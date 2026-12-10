import asyncio
import json
import socket
from pathlib import Path

import httpx
import pytest
import uvicorn

from panvoice.server import create_app

FAKE_PANCODE = str(Path(__file__).parent / "fake_pancode.py")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.mark.asyncio
async def test_daemon_watch_sse_approval_say_and_push(monkeypatch, tmp_path):
    monkeypatch.setenv("PANVOICE_PANCODE", FAKE_PANCODE)
    monkeypatch.setenv("PANVOICE_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("PANVOICE_ALLOW", "alice@example.com")

    app = create_app()
    port = _free_port()
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    srv_task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.02)

    try:
        async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", timeout=10.0) as client:
            # Identity checks
            denied = await client.get("/api/push/key", headers={"Tailscale-User-Login": "mallory@example.com"})
            assert denied.status_code == 403
            no_header = await client.get("/api/push/key")
            assert no_header.status_code == 403
            allowed = await client.get("/api/push/key", headers={"Tailscale-User-Login": "alice@example.com"})
            assert allowed.status_code == 200
            assert allowed.json()["publicKey"]

            # Authenticated client for remaining route checks
            client.headers["Tailscale-User-Login"] = "alice@example.com"
            sub = await client.post(
                "/api/push/subscribe",
                json={"subscription": {"endpoint": "https://push.example/sub1", "keys": {"p256dh": "k", "auth": "a"}}},
            )
            assert sub.status_code == 200
            assert sub.json() == {"ok": True}

            # Watch a session backed by fake_pancode (downgraded to approver)
            watched = await client.post("/api/watch", json={"session": "s1"})
            assert watched.status_code == 200
            body = watched.json()
            assert body["session"] == "s1"
            assert body["role"] == "approver"
            assert body["capabilities"] == ["decide"]

            # Give the pump task a moment to consume startup events from fake_pancode
            for _ in range(40):
                if app.state.hub.open_approval_events():
                    break
                await asyncio.sleep(0.05)

            # SSE delivers open approval snapshot with voice_approvable=False
            received = []
            async with client.stream("GET", "/api/events") as stream:
                assert stream.status_code == 200
                async for line in stream.aiter_lines():
                    if line.startswith("data: "):
                        received.append(json.loads(line[6:]))
                        break

            assert len(received) == 1
            ev = received[0]
            assert ev["type"] == "approval"
            assert ev["session"] == "s1"
            assert ev["request_id"] == "r1"
            assert ev["tool"] == "bash"
            assert ev["action_class"] == "git_destructive"
            assert ev["voice_approvable"] is False

            # Refused say maps LineError -> 409
            refused = await client.post("/api/sessions/s1/say", json={"text": "hello"})
            assert refused.status_code == 409
            assert "cannot say" in refused.json()["detail"]

            # Screen tap approval succeeds even for non-voice-approvable action class
            approved = await client.post("/api/approvals/r1", json={"allow": True})
            assert approved.status_code == 200
            assert approved.json() == {"detail": "answered"}

        # Non-loopback without Tailscale header is forbidden
        remote_transport = httpx.ASGITransport(app=app, client=("100.64.0.9", 50000))
        async with httpx.AsyncClient(transport=remote_transport, base_url="http://test") as remote_client:
            r = await remote_client.get("/api/push/key")
            assert r.status_code == 403
    finally:
        server.should_exit = True
        await srv_task


@pytest.mark.asyncio
async def test_identity_rules_and_dev_bypass(monkeypatch, tmp_path, caplog):
    monkeypatch.setenv("PANVOICE_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.delenv("PANVOICE_ALLOW", raising=False)
    monkeypatch.delenv("PANVOICE_DEV", raising=False)

    app = create_app()
    with caplog.at_level("WARNING", logger="panvoice.server"):
        async with app.router.lifespan_context(app):
            assert any("PANVOICE_ALLOW" in rec.message and "PANVOICE_DEV" in rec.message for rec in caplog.records)

            loopback = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
            remote = httpx.ASGITransport(app=app, client=("100.64.0.9", 50000))

            # Unconfigured: every request gets 403 naming which env var to set
            async with httpx.AsyncClient(transport=loopback, base_url="http://127.0.0.1") as client:
                r = await client.get("/api/push/key")
                assert r.status_code == 403
                assert "PANVOICE_ALLOW" in r.json()["detail"]
                assert "PANVOICE_DEV" in r.json()["detail"]

                r2 = await client.get("/api/push/key", headers={"Tailscale-User-Login": "alice@example.com"})
                assert r2.status_code == 403
                assert "PANVOICE_ALLOW" in r2.json()["detail"]

            # PANVOICE_DEV=1 allows headerless loopback only
            monkeypatch.setenv("PANVOICE_DEV", "1")
            async with httpx.AsyncClient(transport=loopback, base_url="http://127.0.0.1") as client:
                assert (await client.get("/api/push/key")).status_code == 200
                # Carrying an unallowed Tailscale-User-Login is still refused even in dev mode
                assert (
                    await client.get("/api/push/key", headers={"Tailscale-User-Login": "mallory@example.com"})
                ).status_code == 403
            async with httpx.AsyncClient(transport=remote, base_url="http://100.64.0.9") as rclient:
                assert (await rclient.get("/api/push/key")).status_code == 403

            # PANVOICE_ALLOW without PANVOICE_DEV refuses headerless loopback (tagged tailnet device)
            monkeypatch.delenv("PANVOICE_DEV", raising=False)
            monkeypatch.setenv("PANVOICE_ALLOW", "alice@example.com")
            async with httpx.AsyncClient(transport=loopback, base_url="http://127.0.0.1") as client:
                assert (await client.get("/api/push/key")).status_code == 403
                assert (
                    await client.get("/api/push/key", headers={"Tailscale-User-Login": "alice@example.com"})
                ).status_code == 200
                assert (
                    await client.get("/api/push/key", headers={"Tailscale-User-Login": "bob@example.com"})
                ).status_code == 403
