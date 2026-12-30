from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import respx
from pydantic_settings import SettingsConfigDict

from threads_bot.config import Settings
from threads_bot.models import ReplyStatus
from threads_bot.storage import Storage
from threads_bot.threads_client import ThreadsClient
from threads_bot.token_manager import TokenManager


class _IsolatedSettings(Settings):
    model_config = SettingsConfigDict(env_file=None, extra="ignore")


def test_storage_atomic_claim_and_retry_limit(tmp_path: Path) -> None:
    storage = Storage(tmp_path / "bot.db")

    assert storage.claim_reply_for_processing(
        reply_id="r1",
        root_post_id="p1",
        parent_id="p1",
        author_username="alice",
        incoming_text="hello",
        max_attempts=2,
    )
    # Second concurrent claim must fail while PENDING.
    assert not storage.claim_reply_for_processing(
        reply_id="r1",
        root_post_id="p1",
        parent_id="p1",
        author_username="alice",
        incoming_text="hello",
        max_attempts=2,
    )

    storage.mark_failed("r1", error_message="temporary error")
    # Retry allowed (attempt 2 of 2).
    assert storage.claim_reply_for_processing(
        reply_id="r1",
        root_post_id="p1",
        parent_id="p1",
        author_username="alice",
        incoming_text="hello",
        max_attempts=2,
    )
    storage.mark_failed("r1", error_message="permanent error")
    # Exhausted max_attempts=2 -> cannot claim again.
    assert not storage.claim_reply_for_processing(
        reply_id="r1",
        root_post_id="p1",
        parent_id="p1",
        author_username="alice",
        incoming_text="hello",
        max_attempts=2,
    )

    rec = storage.get_reply("r1")
    assert rec is not None
    assert rec.status == ReplyStatus.FAILED
    assert rec.attempts == 2


async def test_token_manager_refreshes_when_eligible(tmp_path: Path) -> None:
    storage = Storage(tmp_path / "bot.db")
    now = datetime.now(UTC)
    storage.save_token(
        "old-long-token",
        obtained_at=now - timedelta(days=35),
        expires_at=now + timedelta(days=25),
    )

    settings = _IsolatedSettings(
        database_path=tmp_path / "bot.db",
        token_refresh_threshold_days=30,
    )

    with respx.mock(assert_all_called=True) as router:
        router.get("https://graph.threads.com/refresh_access_token").mock(
            return_value=httpx.Response(
                200,
                json={
                    "access_token": "fresh-long-token",
                    "token_type": "bearer",
                    "expires_in": 5184000,
                },
            )
        )
        async with ThreadsClient(
            api_base_url=settings.normalized_threads_api_url(),
            auth_base_url=settings.normalized_threads_auth_url(),
        ) as client:
            manager = TokenManager(settings=settings, storage=storage, threads_client=client)
            active = await manager.get_valid_token()

    assert active == "fresh-long-token"
    stored = storage.get_token()
    assert stored is not None
    assert stored.access_token == "fresh-long-token"
    assert stored.refreshed_at is not None


async def test_token_manager_skips_refresh_if_younger_than_24h(tmp_path: Path) -> None:
    storage = Storage(tmp_path / "bot.db")
    now = datetime.now(UTC)
    # Even if expires soon, Meta requires token to be >= 24h old before refresh.
    storage.save_token(
        "brand-new-token",
        obtained_at=now - timedelta(hours=2),
        expires_at=now + timedelta(days=10),
    )

    settings = _IsolatedSettings(
        database_path=tmp_path / "bot.db",
        token_refresh_threshold_days=30,
    )

    with respx.mock(assert_all_called=True):
        async with ThreadsClient(
            api_base_url=settings.normalized_threads_api_url(),
            auth_base_url=settings.normalized_threads_auth_url(),
        ) as client:
            manager = TokenManager(settings=settings, storage=storage, threads_client=client)
            active = await manager.get_valid_token()

    assert active == "brand-new-token"
