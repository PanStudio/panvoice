"""VAPID key management, subscription persistence, and async Web Push delivery."""

import asyncio
import json
import logging
import os
import tempfile
from pathlib import Path
from typing import Any

import aiohttp
from cryptography.hazmat.primitives import serialization
from py_vapid import Vapid
from py_vapid.utils import b64urlencode
from pywebpush import WebPushException, webpush_async

logger = logging.getLogger(__name__)

DEFAULT_STATE_DIR = Path.home() / ".local" / "state" / "panvoice"
DEFAULT_SUBJECT = "mailto:panvoice@localhost"


def _write_private_file(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
        os.replace(tmp_name, path)
        os.chmod(path, 0o600)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def _load_or_create_vapid(key_path: Path) -> Vapid:
    if key_path.exists():
        return Vapid.from_file(str(key_path))
    vapid = Vapid()
    vapid.generate_keys()
    _write_private_file(key_path, vapid.private_pem())
    return vapid


class PushService:
    def __init__(
        self,
        state_dir: Path | None = None,
        subject: str | None = None,
        timeout_seconds: float = 10.0,
    ) -> None:
        env_dir = os.environ.get("PANVOICE_STATE_DIR")
        self.state_dir = state_dir or (Path(env_dir) if env_dir else DEFAULT_STATE_DIR)
        self.subject = subject or os.environ.get("PANVOICE_VAPID_SUBJECT") or DEFAULT_SUBJECT
        self.timeout_seconds = timeout_seconds

        self._key_path = self.state_dir / "vapid.pem"
        self._subs_path = self.state_dir / "subscriptions.json"
        self._vapid = _load_or_create_vapid(self._key_path)
        self._public_key = b64urlencode(
            self._vapid.public_key.public_bytes(
                serialization.Encoding.X962,
                serialization.PublicFormat.UncompressedPoint,
            )
        )
        self._subscriptions: dict[str, dict[str, Any]] = self._load_subscriptions()
        self._session: aiohttp.ClientSession | None = None
        self._tasks: set[asyncio.Task[None]] = set()

    @property
    def public_key(self) -> str:
        return self._public_key

    @property
    def subscriptions(self) -> list[dict[str, Any]]:
        return list(self._subscriptions.values())

    def _load_subscriptions(self) -> dict[str, dict[str, Any]]:
        if not self._subs_path.exists():
            return {}
        try:
            raw = json.loads(self._subs_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            logger.warning("Failed to read push subscriptions from %s: %s", self._subs_path, exc)
            return {}
        if not isinstance(raw, list):
            return {}
        result: dict[str, dict[str, Any]] = {}
        for item in raw:
            if isinstance(item, dict) and isinstance(item.get("endpoint"), str):
                result[item["endpoint"]] = item
        return result

    def _save_subscriptions(self) -> None:
        encoded = json.dumps(list(self._subscriptions.values()), indent=2).encode("utf-8")
        _write_private_file(self._subs_path, encoded)

    def subscribe(self, subscription: dict[str, Any]) -> None:
        endpoint = subscription.get("endpoint")
        if not isinstance(endpoint, str) or not endpoint.startswith(("http://", "https://")):
            raise ValueError("subscription must include an http(s) endpoint")
        self._subscriptions[endpoint] = dict(subscription)
        self._save_subscriptions()

    def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    def send_background(self, payload: dict[str, Any]) -> None:
        if not self._subscriptions:
            return
        task = asyncio.create_task(self.notify(payload))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def notify(self, payload: dict[str, Any]) -> None:
        subs = list(self._subscriptions.items())
        if not subs:
            return
        body = json.dumps(payload)
        session = self._get_session()
        timeout = aiohttp.ClientTimeout(total=self.timeout_seconds)
        expired: list[str] = []

        async def _deliver(endpoint: str, sub: dict[str, Any]) -> None:
            try:
                await webpush_async(
                    subscription_info=sub,
                    data=body,
                    vapid_private_key=self._vapid,
                    vapid_claims={"sub": self.subject},
                    ttl=300,
                    timeout=timeout,
                    aiohttp_session=session,
                )
            except WebPushException as exc:
                if exc.status_code in (404, 410):
                    logger.info("Dropping expired push subscription %s (%s)", endpoint, exc.status_code)
                    expired.append(endpoint)
                else:
                    logger.warning("Web Push failed for %s: %s", endpoint, exc)
            except Exception as exc:
                logger.warning("Web Push error for %s: %s", endpoint, exc)

        await asyncio.gather(*(_deliver(ep, sub) for ep, sub in subs))

        if expired:
            changed = False
            for ep in expired:
                if self._subscriptions.pop(ep, None) is not None:
                    changed = True
            if changed:
                self._save_subscriptions()

    async def close(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()
        if self._session is not None and not self._session.closed:
            await self._session.close()
            self._session = None
