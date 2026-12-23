import stat

import httpx
import pytest

from panvoice.server import create_app


@pytest.mark.asyncio
async def test_voice_selector_keeps_one_voice_per_agent(monkeypatch, tmp_path):
    for k, v in (("PANVOICE_STATE_DIR", str(tmp_path)), ("PANVOICE_DEV", "1"), ("PANVOICE_TTS_VOICE", "Easton")):
        monkeypatch.setenv(k, v)
    transport = httpx.ASGITransport(app=create_app(), client=("127.0.0.1", 50000))
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
        choices = (await client.get("/api/voice")).json()
        assert len(choices["voices"]) == 10 and choices["voices"][4] == {"id": "Toby", "label": "Toby", "gender": "male", "accent": "British"}
        # The env voice replaces only PanCode's default, and a pick replaces that.
        assert choices["agents"] == {"pancode": "Easton", "claude": "Hadley", "codex": "Miles", "copilot": "Harper", "antigravity": "Easton"}
        picked = await client.put("/api/voice", json={"agent": "pancode", "voice": "Maeve"})
        assert picked.json()["agents"] == {"pancode": "Maeve", "claude": "Hadley", "codex": "Miles", "copilot": "Harper", "antigravity": "Easton"}
        assert stat.S_IMODE((tmp_path / "voice.json").stat().st_mode) == 0o600
        for bad in ({"agent": "pancode", "voice": "jane"}, {"agent": "opencode", "voice": "Toby"}):
            assert (await client.put("/api/voice", json=bad)).status_code == 422
        assert (await client.get("/api/voice/sample", params={"voice": "jane"})).status_code == 404
        assert (await client.get("/api/voice")).json()["agents"]["pancode"] == "Maeve"
