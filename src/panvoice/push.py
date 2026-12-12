"""VAPID key management, subscription persistence, and async Web Push delivery."""

import asyncio
from contextlib import suppress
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
PUSH_KINDS = frozenset({"approval", "question", "page", "run.completed", "run.failed"})


def _normalize_prefs(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ValueError("panvoice preferences must be an object")
    unknown = set(raw) - {"silent", "disabled"}
    if unknown:
        raise ValueError(f"unknown panvoice preference field(s): {', '.join(sorted(unknown))}")
    silent = raw.get("silent", False)
    if not isinstance(silent, bool):
        raise ValueError("panvoice.silent must be a boolean")
    disabled_raw = raw.get("disabled", [])
    if not isinstance(disabled_raw, list):
        raise ValueError("panvoice.disabled must be a list of notification kinds")
    disabled: list[str] = []
    for kind in disabled_raw:
        if not isinstance(kind, str) or kind not in PUSH_KINDS:
            raise ValueError(f"unsupported push notification kind: {kind!r}")
        if kind not in disabled:
            disabled.append(kind)
    return {"silent": silent, "disabled": disabled}


def _prefs_for(sub: dict[str, Any]) -> tuple[bool, frozenset[str]]:
    raw = sub.get("panvoice")
    if raw is None:
        return False, frozenset()
    try:
        prefs = _normalize_prefs(raw)
    except ValueError:
        return False, frozenset()
    return prefs["silent"], frozenset(prefs["disabled"])


def default_state_dir() -> Path:
    return Path(os.environ.get("PANVOICE_STATE_DIR") or DEFAULT_STATE_DIR)


def write_private_file(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write(data)
        os.replace(tmp_name, path)
    except Exception:
        with suppress(OSError):
            os.unlink(tmp_name)
        raise


class PushService:
    def __init__(
        self,
        state_dir: Path | None = None,
        subject: str | None = None,
        timeout_seconds: float = 10.0,
    ) -> None:
        self.state_dir = state_dir or default_state_dir()
        self.subject = subject or os.environ.get("PANVOICE_VAPID_SUBJECT") or DEFAULT_SUBJECT
        self.timeout_seconds = timeout_seconds

        key_path = self.state_dir / "vapid.pem"
        if key_path.exists():
            self._vapid = Vapid.from_file(str(key_path))
        else:
            self._vapid = Vapid()
            self._vapid.generate_keys()
            write_private_file(key_path, self._vapid.private_pem())

        self.public_key: str = b64urlencode(
            self._vapid.public_key.public_bytes(
                serialization.Encoding.X962,
                serialization.PublicFormat.UncompressedPoint,
            )
        )
        self._subs_path = self.state_dir / "subscriptions.json"
        self._subscriptions: dict[str, dict[str, Any]] = self._load_subscriptions()
        self._session: aiohttp.ClientSession | None = None
        self._tasks: set[asyncio.Task[None]] = set()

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
        return {
            item["endpoint"]: item
            for item in raw
            if isinstance(item, dict) and isinstance(item.get("endpoint"), str)
        }

    def _save_subscriptions(self) -> None:
        encoded = json.dumps(list(self._subscriptions.values()), indent=2).encode("utf-8")
        write_private_file(self._subs_path, encoded)

    def subscribe(self, subscription: dict[str, Any]) -> None:
        endpoint = subscription.get("endpoint")
        if not isinstance(endpoint, str) or not endpoint.startswith(("http://", "https://")):
            raise ValueError("subscription must include an http(s) endpoint")
        stored = dict(subscription)
        if "panvoice" in subscription:
            stored["panvoice"] = _normalize_prefs(subscription["panvoice"])
        self._subscriptions[endpoint] = stored
        self._save_subscriptions()

    def send_background(self, payload: dict[str, Any]) -> None:
        if not self._subscriptions:
            return
        task = asyncio.create_task(self.notify(payload))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def notify(self, payload: dict[str, Any]) -> bool:
        """Push to every eligible subscription; False only when eligible subscriptions exist and none accepted it."""
        subs = list(self._subscriptions.items())
        if not subs:
            return True
        kind = payload.get("kind")
        eligible: list[tuple[str, dict[str, Any], bool]] = []
        for ep, sub in subs:
            silent, disabled = _prefs_for(sub)
            if isinstance(kind, str) and kind in disabled:
                continue
            eligible.append((ep, sub, silent))
        if not eligible:
            return True

        base_body = json.dumps(payload)
        silent_body = json.dumps({**payload, "quiet": True}) if any(s for _, _, s in eligible) else base_body
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        session = self._session
        timeout = aiohttp.ClientTimeout(total=self.timeout_seconds)
        expired: list[str] = []
        accepted: list[str] = []

        async def _deliver(endpoint: str, sub: dict[str, Any], silent: bool) -> None:
            sub_info = {k: v for k, v in sub.items() if k != "panvoice"}
            try:
                await webpush_async(
                    subscription_info=sub_info,
                    data=silent_body if silent else base_body,
                    vapid_private_key=self._vapid,
                    vapid_claims={"sub": self.subject},
                    ttl=300,
                    timeout=timeout,
                    aiohttp_session=session,
                )
                accepted.append(endpoint)
            except WebPushException as exc:
                if exc.status_code in (404, 410):
                    logger.info("Dropping expired push subscription %s (%s)", endpoint, exc.status_code)
                    expired.append(endpoint)
                else:
                    logger.warning("Web Push failed for %s: %s", endpoint, exc)
            except Exception as exc:
                logger.warning("Web Push error for %s: %s", endpoint, exc)

        await asyncio.gather(*(_deliver(ep, sub, silent) for ep, sub, silent in eligible))

        if [ep for ep in expired if self._subscriptions.pop(ep, None) is not None]:
            self._save_subscriptions()
        return bool(accepted)

    async def close(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()
        if self._session is not None and not self._session.closed:
            await self._session.close()
            self._session = None
