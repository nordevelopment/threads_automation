from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from pydantic import SecretStr, ValidationError
from pydantic_settings import SettingsConfigDict

from threads_bot.config import Settings
from threads_bot.llm_client import OpenRouterClient
from threads_bot.models import PostKind, ScheduledPostStatus, TelegramDraftStatus
from threads_bot.planner import ContentPlanner
from threads_bot.publisher import PostPublisher
from threads_bot.storage import Storage
from threads_bot.telegram_client import (
    TelegramBotClient,
    TelegramCallbackQuery,
    TelegramChat,
    TelegramMessage,
    TelegramUpdate,
)
from threads_bot.telegram_inbox import BTN_QUEUE, TelegramInboxRunner
from threads_bot.threads_client import ThreadsClient
from threads_bot.token_manager import TokenManager

ADMIN_CHAT_ID = 123456789
TG_TOKEN = "123456:TEST_TOKEN"
TG_BASE = f"https://api.telegram.org/bot{TG_TOKEN}"


class _IsolatedSettings(Settings):
    model_config = SettingsConfigDict(env_file=None, extra="ignore")


def _make_settings(tmp_path: Path, *, max_posts_per_day: int = 6) -> Settings:
    return _IsolatedSettings(
        threads_access_token=SecretStr("valid-long-token"),
        openrouter_api_key=SecretStr("or-key"),
        openrouter_model="google/gemini-2.5-flash",
        dry_run=False,
        timezone="Asia/Yerevan",
        posting_window_start_hour=9,
        posting_window_end_hour=22,
        max_posts_per_day=max_posts_per_day,
        min_post_interval_minutes=65,
        min_publish_cooldown_minutes=0,
        post_jitter_minutes=0,
        thread_chain_ratio=0.0,
        thread_part_delay_seconds=0,
        container_poll_interval_seconds=1,
        container_poll_timeout_seconds=10,
        database_path=tmp_path / "bot.db",
        queue_preview_path=tmp_path / "queue_preview.md",
        content_dir=tmp_path / "content",
        telegram_bot_token=SecretStr(TG_TOKEN),
        telegram_admin_chat_id=ADMIN_CHAT_ID,
        telegram_poll_timeout_seconds=5,
    )


def _mock_tg_api(router: respx.MockRouter) -> dict[str, list[dict[str, Any]]]:
    calls: dict[str, list[dict[str, Any]]] = {
        "sendMessage": [],
        "editMessageText": [],
        "answerCallbackQuery": [],
    }
    msg_counter = 100

    def _on_send(request: httpx.Request) -> httpx.Response:
        nonlocal msg_counter
        msg_counter += 1
        body: dict[str, Any] = json.loads(request.content.decode("utf-8"))
        calls["sendMessage"].append(body)
        return httpx.Response(
            200,
            json={
                "ok": True,
                "result": {
                    "message_id": msg_counter,
                    "chat": {"id": body["chat_id"], "type": "private"},
                    "text": body["text"],
                },
            },
        )

    def _on_edit(request: httpx.Request) -> httpx.Response:
        body: dict[str, Any] = json.loads(request.content.decode("utf-8"))
        calls["editMessageText"].append(body)
        return httpx.Response(200, json={"ok": True, "result": True})

    def _on_answer(request: httpx.Request) -> httpx.Response:
        body: dict[str, Any] = json.loads(request.content.decode("utf-8"))
        calls["answerCallbackQuery"].append(body)
        return httpx.Response(200, json={"ok": True, "result": True})

    router.post(f"{TG_BASE}/sendMessage").mock(side_effect=_on_send)
    router.post(f"{TG_BASE}/editMessageText").mock(side_effect=_on_edit)
    router.post(f"{TG_BASE}/answerCallbackQuery").mock(side_effect=_on_answer)
    return calls


def test_settings_telegram_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    # Empty strings in environment normalize cleanly to None
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "")
    monkeypatch.setenv("TELEGRAM_ADMIN_CHAT_ID", "")
    s_empty = _IsolatedSettings()
    assert not s_empty.telegram_enabled()
    assert s_empty.telegram_bot_token is None
    assert s_empty.telegram_admin_chat_id is None

    # Token without admin chat ID must fail fast
    with pytest.raises(ValidationError, match="TELEGRAM_ADMIN_CHAT_ID"):
        _IsolatedSettings(telegram_bot_token=SecretStr(TG_TOKEN), telegram_admin_chat_id=None)

    s_ok = _IsolatedSettings(
        telegram_bot_token=SecretStr(TG_TOKEN),
        telegram_admin_chat_id=ADMIN_CHAT_ID,
    )
    assert s_ok.telegram_enabled()


def test_schedule_single_post_spills_to_tomorrow_when_today_full(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, max_posts_per_day=1)
    storage = Storage(settings.database_path)
    tz = settings.zoneinfo()
    fixed_now = datetime(2027, 1, 2, 10, 0, tzinfo=tz).astimezone(UTC)

    # Fill today's cap (1/1)
    storage.create_scheduled_post(
        topic_slug="crm_dev",
        source_type="ready",
        source_ref="existing",
        source_hash=None,
        kind=PostKind.SINGLE,
        angle="short_insight",
        language="ru",
        parts=["Уже запланированный пост на сегодня"],
        scheduled_at=datetime(2027, 1, 2, 12, 0, tzinfo=tz).astimezone(UTC),
    )

    llm = OpenRouterClient(api_key="or-key", model="test", system_prompt="", post_system_prompt="p")
    planner = ContentPlanner(settings=settings, storage=storage, llm_client=llm)
    slot = planner.find_next_available_slot(prefer_tomorrow=False, now_utc=fixed_now)
    assert slot.astimezone(tz).date() == datetime(2027, 1, 3, tzinfo=tz).date()
    assert slot.astimezone(tz).hour == 9


async def test_unauthorized_chat_is_ignored(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    storage = Storage(settings.database_path)
    with respx.mock(assert_all_called=False) as router:
        calls = _mock_tg_api(router)
        async with (
            ThreadsClient(
                api_base_url=settings.normalized_threads_api_url(),
                auth_base_url=settings.normalized_threads_auth_url(),
            ) as threads,
            OpenRouterClient(
                api_key="or-key",
                model="test",
                system_prompt="reply",
                post_system_prompt="post",
            ) as llm,
            TelegramBotClient(bot_token=TG_TOKEN) as tg,
        ):
            runner = TelegramInboxRunner(
                settings=settings,
                storage=storage,
                planner=ContentPlanner(settings=settings, storage=storage, llm_client=llm),
                publisher=PostPublisher(
                    settings=settings,
                    storage=storage,
                    threads_client=threads,
                    token_manager=TokenManager(
                        settings=settings, storage=storage, threads_client=threads
                    ),
                ),
                threads_client=threads,
                token_manager=TokenManager(
                    settings=settings, storage=storage, threads_client=threads
                ),
                tg_client=tg,
                publish_lock=asyncio.Lock(),
            )
            foreign_msg = TelegramUpdate(
                update_id=1,
                message=TelegramMessage(
                    message_id=10,
                    chat=TelegramChat(id=999999),
                    text="Посторонний текст",
                ),
            )
            foreign_cb = TelegramUpdate(
                update_id=2,
                callback_query=TelegramCallbackQuery(
                    id="cb1",
                    data="d:q:1",
                    message=TelegramMessage(
                        message_id=11,
                        chat=TelegramChat(id=999999),
                        text="hi",
                    ),
                ),
            )
            await runner.handle_update(foreign_msg)
            await runner.handle_update(foreign_cb)

    assert calls["sendMessage"] == []
    assert calls["editMessageText"] == []
    assert calls["answerCallbackQuery"] == []


async def test_ingest_thread_draft_and_schedule_tomorrow(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    storage = Storage(settings.database_path)
    with respx.mock(assert_all_called=False) as router:
        calls = _mock_tg_api(router)
        async with (
            ThreadsClient(
                api_base_url=settings.normalized_threads_api_url(),
                auth_base_url=settings.normalized_threads_auth_url(),
            ) as threads,
            OpenRouterClient(
                api_key="or-key",
                model="test",
                system_prompt="reply",
                post_system_prompt="post",
            ) as llm,
            TelegramBotClient(bot_token=TG_TOKEN) as tg,
        ):
            runner = TelegramInboxRunner(
                settings=settings,
                storage=storage,
                planner=ContentPlanner(settings=settings, storage=storage, llm_client=llm),
                publisher=PostPublisher(
                    settings=settings,
                    storage=storage,
                    threads_client=threads,
                    token_manager=TokenManager(
                        settings=settings, storage=storage, threads_client=threads
                    ),
                ),
                threads_client=threads,
                token_manager=TokenManager(
                    settings=settings, storage=storage, threads_client=threads
                ),
                tg_client=tg,
                publish_lock=asyncio.Lock(),
            )
            await runner.handle_update(
                TelegramUpdate(
                    update_id=10,
                    message=TelegramMessage(
                        message_id=50,
                        chat=TelegramChat(id=ADMIN_CHAT_ID),
                        text="Часть 1: хук про CRM\n---PART---\nЧасть 2: вывод без воды",
                    ),
                )
            )
            assert len(calls["sendMessage"]) == 1
            preview = calls["sendMessage"][0]["text"]
            assert "Черновик #1" in preview
            assert "2 ч." in preview

            # Click "Tomorrow" button
            await runner.handle_update(
                TelegramUpdate(
                    update_id=11,
                    callback_query=TelegramCallbackQuery(
                        id="cb-tomorrow",
                        data="d:t:1",
                        message=TelegramMessage(
                            message_id=101,
                            chat=TelegramChat(id=ADMIN_CHAT_ID),
                            text=preview,
                        ),
                    ),
                )
            )

    draft = storage.get_telegram_draft(1)
    assert draft is not None
    assert draft.status == TelegramDraftStatus.COMMITTED
    assert draft.scheduled_post_id == 1

    post = storage.get_scheduled_post(1)
    assert post is not None
    assert post.kind == PostKind.THREAD
    assert post.source_type == "telegram_ready"
    assert len(post.parts) == 2
    tz = settings.zoneinfo()
    expected_tomorrow = (datetime.now(UTC).astimezone(tz) + timedelta(days=1)).date()
    assert post.scheduled_at.astimezone(tz).date() == expected_tomorrow


async def test_ai_rewrite_and_immediate_publish(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    storage = Storage(settings.database_path)
    with respx.mock(assert_all_called=False) as router:
        calls = _mock_tg_api(router)
        router.post("https://openrouter.ai/api/v1/chat/completions").mock(
            side_effect=[
                httpx.Response(
                    200,
                    json={
                        "choices": [
                            {"message": {"content": "Вариант 1: живой пост про Битрикс и Excel."}}
                        ]
                    },
                ),
                httpx.Response(
                    200,
                    json={
                        "choices": [
                            {"message": {"content": "Вариант 2: еще жестче про костыли в CRM."}}
                        ]
                    },
                ),
            ]
        )
        router.post("https://graph.threads.com/v1.0/me/threads").mock(
            return_value=httpx.Response(200, json={"id": "cnt_901"})
        )
        router.get("https://graph.threads.com/v1.0/cnt_901").mock(
            return_value=httpx.Response(200, json={"id": "cnt_901", "status": "FINISHED"})
        )
        router.post("https://graph.threads.com/v1.0/me/threads_publish").mock(
            return_value=httpx.Response(200, json={"id": "pub_901"})
        )

        async with (
            ThreadsClient(
                api_base_url=settings.normalized_threads_api_url(),
                auth_base_url=settings.normalized_threads_auth_url(),
            ) as threads,
            OpenRouterClient(
                api_key="or-key",
                model="test",
                system_prompt="reply",
                post_system_prompt="post",
            ) as llm,
            TelegramBotClient(bot_token=TG_TOKEN) as tg,
        ):
            runner = TelegramInboxRunner(
                settings=settings,
                storage=storage,
                planner=ContentPlanner(settings=settings, storage=storage, llm_client=llm),
                publisher=PostPublisher(
                    settings=settings,
                    storage=storage,
                    threads_client=threads,
                    token_manager=TokenManager(
                        settings=settings, storage=storage, threads_client=threads
                    ),
                ),
                threads_client=threads,
                token_manager=TokenManager(
                    settings=settings, storage=storage, threads_client=threads
                ),
                tg_client=tg,
                publish_lock=asyncio.Lock(),
            )
            await runner.handle_update(
                TelegramUpdate(
                    update_id=20,
                    message=TelegramMessage(
                        message_id=60,
                        chat=TelegramChat(id=ADMIN_CHAT_ID),
                        text="идея: битрикс дорогой и сложный",
                    ),
                )
            )
            # First AI rewrite
            await runner.handle_update(
                TelegramUpdate(
                    update_id=21,
                    callback_query=TelegramCallbackQuery(
                        id="cb-ai-1",
                        data="d:ai:1",
                        message=TelegramMessage(
                            message_id=101,
                            chat=TelegramChat(id=ADMIN_CHAT_ID),
                            text="prev",
                        ),
                    ),
                )
            )
            d1 = storage.get_telegram_draft(1)
            assert d1 is not None
            assert d1.mode == "ai"
            assert d1.parts == ["Вариант 1: живой пост про Битрикс и Excel."]
            first_angle = d1.angle

            # Second AI rewrite ("Другой вариант")
            await runner.handle_update(
                TelegramUpdate(
                    update_id=22,
                    callback_query=TelegramCallbackQuery(
                        id="cb-ai-2",
                        data="d:ai:1",
                        message=TelegramMessage(
                            message_id=101,
                            chat=TelegramChat(id=ADMIN_CHAT_ID),
                            text="prev",
                        ),
                    ),
                )
            )
            d2 = storage.get_telegram_draft(1)
            assert d2 is not None
            assert d2.parts == ["Вариант 2: еще жестче про костыли в CRM."]
            assert d2.angle != first_angle

            # Publish immediately
            await runner.handle_update(
                TelegramUpdate(
                    update_id=23,
                    callback_query=TelegramCallbackQuery(
                        id="cb-now",
                        data="d:now:1",
                        message=TelegramMessage(
                            message_id=101,
                            chat=TelegramChat(id=ADMIN_CHAT_ID),
                            text="prev",
                        ),
                    ),
                )
            )

    post = storage.get_scheduled_post(1)
    assert post is not None
    assert post.status == ScheduledPostStatus.PUBLISHED
    assert post.published_part_ids == ["pub_901"]
    assert post.source_type == "telegram_ai"
    assert "опубликован в Threads" in calls["editMessageText"][-1]["text"]


async def test_queue_list_view_regen_and_delete(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    storage = Storage(settings.database_path)
    storage.create_scheduled_post(
        topic_slug="telegram_inbox",
        source_type="telegram_ready",
        source_ref="tg_draft_1",
        source_hash=None,
        source_text="Старый текст про CRM",
        kind=PostKind.SINGLE,
        angle="short_insight",
        language="ru",
        parts=["Старый текст про CRM"],
        scheduled_at=datetime.now(UTC) + timedelta(hours=3),
    )

    with respx.mock(assert_all_called=False) as router:
        calls = _mock_tg_api(router)
        router.post("https://openrouter.ai/api/v1/chat/completions").mock(
            return_value=httpx.Response(
                200,
                json={"choices": [{"message": {"content": "Обновленный свежий текст про CRM"}}]},
            )
        )
        async with (
            ThreadsClient(
                api_base_url=settings.normalized_threads_api_url(),
                auth_base_url=settings.normalized_threads_auth_url(),
            ) as threads,
            OpenRouterClient(
                api_key="or-key",
                model="test",
                system_prompt="reply",
                post_system_prompt="post",
            ) as llm,
            TelegramBotClient(bot_token=TG_TOKEN) as tg,
        ):
            runner = TelegramInboxRunner(
                settings=settings,
                storage=storage,
                planner=ContentPlanner(settings=settings, storage=storage, llm_client=llm),
                publisher=PostPublisher(
                    settings=settings,
                    storage=storage,
                    threads_client=threads,
                    token_manager=TokenManager(
                        settings=settings, storage=storage, threads_client=threads
                    ),
                ),
                threads_client=threads,
                token_manager=TokenManager(
                    settings=settings, storage=storage, threads_client=threads
                ),
                tg_client=tg,
                publish_lock=asyncio.Lock(),
            )
            await runner.handle_update(
                TelegramUpdate(
                    update_id=30,
                    message=TelegramMessage(
                        message_id=70,
                        chat=TelegramChat(id=ADMIN_CHAT_ID),
                        text=BTN_QUEUE,
                    ),
                )
            )
            assert "Очередь публикаций (1)" in calls["sendMessage"][0]["text"]

            # Regenerate post #1
            await runner.handle_update(
                TelegramUpdate(
                    update_id=31,
                    callback_query=TelegramCallbackQuery(
                        id="cb-regen",
                        data="q:regen:1",
                        message=TelegramMessage(
                            message_id=101,
                            chat=TelegramChat(id=ADMIN_CHAT_ID),
                            text="queue",
                        ),
                    ),
                )
            )
            regen_post = storage.get_scheduled_post(1)
            assert regen_post is not None
            assert regen_post.parts == ["Обновленный свежий текст про CRM"]

            # Delete post #1
            await runner.handle_update(
                TelegramUpdate(
                    update_id=32,
                    callback_query=TelegramCallbackQuery(
                        id="cb-del",
                        data="q:del:1",
                        message=TelegramMessage(
                            message_id=101,
                            chat=TelegramChat(id=ADMIN_CHAT_ID),
                            text="detail",
                        ),
                    ),
                )
            )
            del_post = storage.get_scheduled_post(1)
            assert del_post is not None
            assert del_post.status == ScheduledPostStatus.CANCELLED


async def test_run_forever_persists_offset_and_stops_cleanly(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    storage = Storage(settings.database_path)
    stop_event = asyncio.Event()

    with respx.mock(assert_all_called=False) as router:
        _mock_tg_api(router)
        router.post(f"{TG_BASE}/getMe").mock(
            return_value=httpx.Response(
                200,
                json={"ok": True, "result": {"id": 1, "is_bot": True, "username": "test_bot"}},
            )
        )
        poll_count = 0

        def _on_updates(_request: httpx.Request) -> httpx.Response:
            nonlocal poll_count
            poll_count += 1
            if poll_count == 1:
                return httpx.Response(
                    200,
                    json={
                        "ok": True,
                        "result": [
                            {
                                "update_id": 500,
                                "message": {
                                    "message_id": 88,
                                    "chat": {"id": ADMIN_CHAT_ID, "type": "private"},
                                    "text": "Тестовый пост из поллинга",
                                },
                            }
                        ],
                    },
                )
            stop_event.set()
            return httpx.Response(200, json={"ok": True, "result": []})

        router.post(f"{TG_BASE}/getUpdates").mock(side_effect=_on_updates)

        async with (
            ThreadsClient(
                api_base_url=settings.normalized_threads_api_url(),
                auth_base_url=settings.normalized_threads_auth_url(),
            ) as threads,
            OpenRouterClient(
                api_key="or-key",
                model="test",
                system_prompt="reply",
                post_system_prompt="post",
            ) as llm,
            TelegramBotClient(bot_token=TG_TOKEN) as tg,
        ):
            runner = TelegramInboxRunner(
                settings=settings,
                storage=storage,
                planner=ContentPlanner(settings=settings, storage=storage, llm_client=llm),
                publisher=PostPublisher(
                    settings=settings,
                    storage=storage,
                    threads_client=threads,
                    token_manager=TokenManager(
                        settings=settings, storage=storage, threads_client=threads
                    ),
                ),
                threads_client=threads,
                token_manager=TokenManager(
                    settings=settings, storage=storage, threads_client=threads
                ),
                tg_client=tg,
                publish_lock=asyncio.Lock(),
            )
            await runner.run_forever(stop_event)

    assert storage.get_kv("telegram_update_offset") == "501"
    assert storage.get_telegram_draft(1) is not None
