from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import respx
from pydantic import SecretStr
from pydantic_settings import SettingsConfigDict

from threads_bot.config import Settings
from threads_bot.llm_client import OpenRouterClient
from threads_bot.models import ReplyStatus
from threads_bot.storage import Storage
from threads_bot.threads_client import ThreadsClient
from threads_bot.token_manager import TokenManager
from threads_bot.worker import ThreadsReplyWorker


class _IsolatedSettings(Settings):
    model_config = SettingsConfigDict(env_file=None, extra="ignore")


def _make_settings(tmp_path: Path, *, dry_run: bool = False) -> Settings:
    return _IsolatedSettings(
        threads_access_token=SecretStr("valid-long-token"),
        openrouter_api_key=SecretStr("or-key"),
        openrouter_model="google/gemini-2.5-flash",
        dry_run=dry_run,
        reply_min_delay_seconds=0,
        reply_max_delay_seconds=0,
        container_poll_interval_seconds=1,
        container_poll_timeout_seconds=10,
        max_bot_replies_per_branch=2,
        database_path=tmp_path / "bot.db",
    )


def _mock_base_threads(router: respx.MockRouter, post_ts: str) -> None:
    router.get("https://graph.threads.com/v1.0/me").mock(
        return_value=httpx.Response(200, json={"id": "user_1", "username": "norayr"})
    )
    router.get("https://graph.threads.com/v1.0/me/threads_publishing_limit").mock(
        return_value=httpx.Response(
            200,
            json={
                "data": [
                    {
                        "quota_usage": 2,
                        "config": {"quota_total": 250, "quota_duration": 86400},
                        "reply_quota_usage": 5,
                        "reply_config": {"quota_total": 1000, "quota_duration": 86400},
                    }
                ]
            },
        )
    )
    router.get("https://graph.threads.com/v1.0/me/threads").mock(
        return_value=httpx.Response(
            200,
            json={
                "data": [
                    {
                        "id": "post_1",
                        "text": "Launching my new Python Threads bot!",
                        "timestamp": post_ts,
                        "media_type": "TEXT",
                    }
                ]
            },
        )
    )


async def test_worker_publishes_reply_and_skips_spam_and_already_answered(
    tmp_path: Path,
) -> None:
    settings = _make_settings(tmp_path, dry_run=False)
    storage = Storage(settings.database_path)
    now = datetime.now(UTC)
    recent_ts = (now - timedelta(minutes=10)).isoformat()
    earlier_ts = (now - timedelta(minutes=20)).isoformat()

    with respx.mock(assert_all_called=True) as router:
        _mock_base_threads(router, earlier_ts)
        router.get("https://graph.threads.com/v1.0/post_1/conversation").mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": [
                        # Comment already answered by post author -> must be skipped
                        {
                            "id": "c_old",
                            "text": "Cool!",
                            "username": "bob",
                            "timestamp": earlier_ts,
                            "replied_to": {"id": "post_1"},
                            "is_reply_owned_by_me": False,
                        },
                        {
                            "id": "c_my_reply",
                            "text": "Thanks Bob!",
                            "username": "norayr",
                            "timestamp": earlier_ts,
                            "replied_to": {"id": "c_old"},
                            "is_reply_owned_by_me": True,
                        },
                        # Spam comment -> LLM returns [SKIP]
                        {
                            "id": "c_spam",
                            "text": "FREE CRYPTO CLICK LINK",
                            "username": "spambot",
                            "timestamp": recent_ts,
                            "replied_to": {"id": "post_1"},
                            "is_reply_owned_by_me": False,
                        },
                        # Real question -> should be answered
                        {
                            "id": "c_question",
                            "text": "Does it use webhooks or polling?",
                            "username": "dev_jane",
                            "timestamp": (now - timedelta(minutes=5)).isoformat(),
                            "replied_to": {"id": "post_1"},
                            "is_reply_owned_by_me": False,
                        },
                    ]
                },
            )
        )

        # OpenRouter responses: first for c_spam, second for c_question
        router.post("https://openrouter.ai/api/v1/chat/completions").mock(
            side_effect=[
                httpx.Response(
                    200,
                    json={"choices": [{"message": {"content": "[SKIP] crypto spam"}}]},
                ),
                httpx.Response(
                    200,
                    json={
                        "choices": [
                            {
                                "message": {
                                    "content": (
                                        "Polling via /conversation so it works without App Review."
                                    )
                                }
                            }
                        ]
                    },
                ),
            ]
        )

        # Two-step publish: create container -> poll IN_PROGRESS then FINISHED -> publish
        router.post("https://graph.threads.com/v1.0/me/threads").mock(
            return_value=httpx.Response(200, json={"id": "container_99"})
        )
        router.get("https://graph.threads.com/v1.0/container_99").mock(
            side_effect=[
                httpx.Response(200, json={"id": "container_99", "status": "IN_PROGRESS"}),
                httpx.Response(200, json={"id": "container_99", "status": "FINISHED"}),
            ]
        )
        router.post("https://graph.threads.com/v1.0/me/threads_publish").mock(
            return_value=httpx.Response(200, json={"id": "published_555"})
        )

        async with (
            ThreadsClient(
                api_base_url=settings.normalized_threads_api_url(),
                auth_base_url=settings.normalized_threads_auth_url(),
            ) as threads,
            OpenRouterClient(
                api_key="or-key",
                model="google/gemini-2.5-flash",
                system_prompt="Be concise.",
            ) as llm,
        ):
            manager = TokenManager(settings=settings, storage=storage, threads_client=threads)
            worker = ThreadsReplyWorker(
                settings=settings,
                storage=storage,
                threads_client=threads,
                llm_client=llm,
                token_manager=manager,
            )
            stats = await worker.run_cycle(dry_run=False)

    assert stats.posts_scanned == 1
    assert stats.replies_published == 1
    assert stats.replies_skipped == 2
    assert stats.replies_failed == 0

    q_rec = storage.get_reply("c_question")
    assert q_rec is not None
    assert q_rec.status == ReplyStatus.PUBLISHED
    assert q_rec.container_id == "container_99"
    assert q_rec.published_reply_id == "published_555"

    spam_rec = storage.get_reply("c_spam")
    assert spam_rec is not None
    assert spam_rec.status == ReplyStatus.SKIPPED
    assert spam_rec.error_message == "crypto spam"

    old_rec = storage.get_reply("c_old")
    assert old_rec is not None
    assert old_rec.status == ReplyStatus.SKIPPED
    assert old_rec.error_message == "already_replied_in_threads"


async def test_worker_resumes_container_created_after_crash(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, dry_run=False)
    storage = Storage(settings.database_path)
    storage.claim_reply_for_processing(
        reply_id="c_interrupted",
        root_post_id="post_1",
        parent_id="post_1",
        author_username="alice",
        incoming_text="Hey!",
        max_attempts=3,
    )
    storage.mark_container_created(
        "c_interrupted",
        container_id="container_resume_1",
        reply_text="Hey Alice!",
    )

    now = datetime.now(UTC)
    ts = (now - timedelta(minutes=5)).isoformat()

    with respx.mock(assert_all_called=True) as router:
        _mock_base_threads(router, ts)
        router.get("https://graph.threads.com/v1.0/container_resume_1").mock(
            return_value=httpx.Response(
                200,
                json={"id": "container_resume_1", "status": "FINISHED"},
            )
        )
        router.post("https://graph.threads.com/v1.0/me/threads_publish").mock(
            return_value=httpx.Response(200, json={"id": "pub_resumed_1"})
        )
        router.get("https://graph.threads.com/v1.0/post_1/conversation").mock(
            return_value=httpx.Response(200, json={"data": []})
        )

        async with (
            ThreadsClient(
                api_base_url=settings.normalized_threads_api_url(),
                auth_base_url=settings.normalized_threads_auth_url(),
            ) as threads,
            OpenRouterClient(
                api_key="or-key",
                model="google/gemini-2.5-flash",
                system_prompt="Be concise.",
            ) as llm,
        ):
            manager = TokenManager(settings=settings, storage=storage, threads_client=threads)
            worker = ThreadsReplyWorker(
                settings=settings,
                storage=storage,
                threads_client=threads,
                llm_client=llm,
                token_manager=manager,
            )
            stats = await worker.run_cycle(dry_run=False)

    assert stats.containers_resumed == 1
    assert stats.replies_published == 1
    rec = storage.get_reply("c_interrupted")
    assert rec is not None
    assert rec.status == ReplyStatus.PUBLISHED
    assert rec.published_reply_id == "pub_resumed_1"


async def test_worker_enforces_max_branch_depth(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, dry_run=False)
    settings.max_bot_replies_per_branch = 1
    storage = Storage(settings.database_path)
    now = datetime.now(UTC)
    t1 = (now - timedelta(minutes=15)).isoformat()
    t2 = (now - timedelta(minutes=10)).isoformat()
    t3 = (now - timedelta(minutes=5)).isoformat()

    with respx.mock(assert_all_called=True) as router:
        _mock_base_threads(router, t1)
        router.get("https://graph.threads.com/v1.0/post_1/conversation").mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "c1",
                            "text": "First comment",
                            "username": "troll",
                            "timestamp": t1,
                            "replied_to": {"id": "post_1"},
                            "is_reply_owned_by_me": False,
                        },
                        {
                            "id": "c2",
                            "text": "My first answer",
                            "username": "norayr",
                            "timestamp": t2,
                            "replied_to": {"id": "c1"},
                            "is_reply_owned_by_me": True,
                        },
                        {
                            "id": "c3",
                            "text": "Keep arguing!",
                            "username": "troll",
                            "timestamp": t3,
                            "replied_to": {"id": "c2"},
                            "is_reply_owned_by_me": False,
                        },
                    ]
                },
            )
        )

        async with (
            ThreadsClient(
                api_base_url=settings.normalized_threads_api_url(),
                auth_base_url=settings.normalized_threads_auth_url(),
            ) as threads,
            OpenRouterClient(
                api_key="or-key",
                model="google/gemini-2.5-flash",
                system_prompt="Be concise.",
            ) as llm,
        ):
            manager = TokenManager(settings=settings, storage=storage, threads_client=threads)
            worker = ThreadsReplyWorker(
                settings=settings,
                storage=storage,
                threads_client=threads,
                llm_client=llm,
                token_manager=manager,
            )
            stats = await worker.run_cycle(dry_run=False)

    assert stats.replies_published == 0
    assert stats.replies_skipped == 2  # c1 (already answered) + c3 (max branch depth)
    c3_rec = storage.get_reply("c3")
    assert c3_rec is not None
    assert c3_rec.status == ReplyStatus.SKIPPED
    assert c3_rec.error_message == "max_branch_depth_1"


async def test_worker_dry_run_makes_no_mutations(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, dry_run=True)
    storage = Storage(settings.database_path)
    now = datetime.now(UTC)
    ts = (now - timedelta(minutes=5)).isoformat()

    with respx.mock(assert_all_called=True) as router:
        _mock_base_threads(router, ts)
        router.get("https://graph.threads.com/v1.0/post_1/conversation").mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "c_dry",
                            "text": "Nice post!",
                            "username": "kate",
                            "timestamp": ts,
                            "replied_to": {"id": "post_1"},
                            "is_reply_owned_by_me": False,
                        }
                    ]
                },
            )
        )
        router.post("https://openrouter.ai/api/v1/chat/completions").mock(
            return_value=httpx.Response(
                200,
                json={"choices": [{"message": {"content": "Appreciate it, Kate!"}}]},
            )
        )

        async with (
            ThreadsClient(
                api_base_url=settings.normalized_threads_api_url(),
                auth_base_url=settings.normalized_threads_auth_url(),
            ) as threads,
            OpenRouterClient(
                api_key="or-key",
                model="google/gemini-2.5-flash",
                system_prompt="Be concise.",
            ) as llm,
        ):
            manager = TokenManager(settings=settings, storage=storage, threads_client=threads)
            worker = ThreadsReplyWorker(
                settings=settings,
                storage=storage,
                threads_client=threads,
                llm_client=llm,
                token_manager=manager,
            )
            stats = await worker.run_cycle(dry_run=True)

    assert stats.replies_dry_run == 1
    assert stats.replies_published == 0
    assert storage.get_reply("c_dry") is None
