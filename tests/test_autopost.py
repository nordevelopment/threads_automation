from __future__ import annotations

import itertools
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
import respx
from pydantic import SecretStr
from pydantic_settings import SettingsConfigDict

from threads_bot.config import Settings
from threads_bot.content_loader import detect_text_language, load_topics
from threads_bot.llm_client import OpenRouterClient
from threads_bot.models import PostKind, ScheduledPostStatus
from threads_bot.planner import ContentPlanner, compute_schedule_slots
from threads_bot.publisher import PostPublisher
from threads_bot.storage import Storage
from threads_bot.threads_client import ThreadsClient
from threads_bot.token_manager import TokenManager


class _IsolatedSettings(Settings):
    model_config = SettingsConfigDict(env_file=None, extra="ignore")


def _make_settings(tmp_path: Path) -> Settings:
    return _IsolatedSettings(
        threads_access_token=SecretStr("valid-long-token"),
        openrouter_api_key=SecretStr("or-key"),
        openrouter_model="google/gemini-2.5-flash",
        dry_run=False,
        timezone="Asia/Yerevan",
        posting_window_start_hour=9,
        posting_window_end_hour=22,
        max_posts_per_day=6,
        min_post_interval_minutes=75,
        min_publish_cooldown_minutes=0,
        post_jitter_minutes=0,
        thread_chain_ratio=0.0,
        thread_part_delay_seconds=0,
        container_poll_interval_seconds=1,
        container_poll_timeout_seconds=10,
        database_path=tmp_path / "bot.db",
        queue_preview_path=tmp_path / "queue_preview.md",
        content_dir=tmp_path / "content",
    )


def _create_sample_content(content_dir: Path) -> None:
    crm = content_dir / "crm_dev"
    crm.mkdir(parents=True)
    (crm / "_topic.md").write_text(
        "---\nname: CRM Dev\nlanguage: ru\nenabled: true\nweight: 2\n---\nAbout CRM systems.\n",
        encoding="utf-8",
    )
    (crm / "ai_crm.md").write_text(
        "Кто уже внедрил ИИ в CRM? Что реально окупилось?",
        encoding="utf-8",
    )

    ai = content_dir / "ai_automation"
    ai.mkdir(parents=True)
    (ai / "_topic.md").write_text(
        "---\nname: AI Automation\nlanguage: en\nenabled: true\nweight: 1\n---\nLLM workers.\n",
        encoding="utf-8",
    )


def test_content_loader_reads_topics_and_detects_language(tmp_path: Path) -> None:
    _create_sample_content(tmp_path / "content")
    topics = load_topics(tmp_path / "content")
    assert [t.slug for t in topics] == ["ai_automation", "crm_dev"]

    crm = next(t for t in topics if t.slug == "crm_dev")
    assert crm.name == "CRM Dev"
    assert crm.language == "ru"
    assert crm.weight == 2
    assert len(crm.drafts) == 1
    assert detect_text_language(crm.drafts[0].content) == "ru"
    assert detect_text_language("Building a Python worker for Threads API") == "en"


def test_compute_schedule_slots_stays_in_window_and_respects_gap(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    target = date(2027, 1, 15)
    tz = settings.zoneinfo()
    now_utc = datetime(2027, 1, 14, 18, 0, tzinfo=UTC)

    existing = [datetime(2027, 1, 15, 11, 0, tzinfo=tz).astimezone(UTC)]
    slots = compute_schedule_slots(
        target_date=target,
        count=4,
        settings=settings,
        existing_times_utc=existing,
        now_utc=now_utc,
    )
    assert len(slots) == 4
    all_times = sorted([*existing, *slots])
    for slot in slots:
        local = slot.astimezone(tz)
        assert local.date() == target
        assert 9 <= local.hour < 22
    for prev, curr in itertools.pairwise(all_times):
        assert (curr - prev) >= timedelta(minutes=75)


async def test_planner_uses_draft_first_archives_it_and_parses_thread(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    settings.thread_chain_ratio = 1.0  # Force thread format on generated posts
    _create_sample_content(settings.content_dir)
    storage = Storage(settings.database_path)

    with respx.mock(assert_all_called=True) as router:
        router.post("https://openrouter.ai/api/v1/chat/completions").mock(
            side_effect=[
                httpx.Response(
                    200,
                    json={
                        "choices": [
                            {
                                "message": {
                                    "content": (
                                        "Кто реально внедрил ИИ в CRM?\n"
                                        "---PART---\n"
                                        "Интересно, что окупилось: звонки, скоринг или автоответы?"
                                    )
                                }
                            }
                        ]
                    },
                ),
                httpx.Response(
                    200,
                    json={
                        "choices": [
                            {
                                "message": {
                                    "content": (
                                        "Why custom Python workers beat fragile no-code flows.\n"
                                        "---PART---\n"
                                        "SQLite WAL + typed retries give you real crash recovery."
                                    )
                                }
                            }
                        ]
                    },
                ),
            ]
        )

        async with OpenRouterClient(
            api_key="or-key",
            model="google/gemini-2.5-flash",
            system_prompt="",
            post_system_prompt="Write concise developer Threads posts.",
        ) as llm:
            planner = ContentPlanner(settings=settings, storage=storage, llm_client=llm)
            created = await planner.plan_day(count=2, target_date=date(2027, 1, 20))

    assert len(created) == 2
    # First post must come from the fresh draft and archive it into _used/
    assert created[0].source_type == "draft"
    assert created[0].topic_slug == "crm_dev"
    assert created[0].kind == PostKind.THREAD
    assert len(created[0].parts) == 2
    assert not (settings.content_dir / "crm_dev" / "ai_crm.md").exists()
    assert (settings.content_dir / "crm_dev" / "_used" / "ai_crm.md").exists()

    # Second post comes from topic generation and preview file exists
    assert created[1].source_type == "topic"
    assert settings.queue_preview_path.exists()
    preview = settings.queue_preview_path.read_text(encoding="utf-8")
    assert "Кто реально внедрил ИИ в CRM?" in preview


async def test_regenerate_preserves_original_draft_and_extra_hint(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    _create_sample_content(settings.content_dir)
    storage = Storage(settings.database_path)

    captured_prompts: list[str] = []

    def _mock_or(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured_prompts.append(str(body["messages"][1]["content"]))
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "Кто реально вкрутил ИИ в CRM без боли?"}}]},
        )

    with respx.mock(assert_all_called=True) as router:
        router.post("https://openrouter.ai/api/v1/chat/completions").mock(side_effect=_mock_or)
        async with OpenRouterClient(
            api_key="or-key",
            model="google/gemini-2.5-flash",
            system_prompt="",
            post_system_prompt="Write lively Threads posts.",
        ) as llm:
            planner = ContentPlanner(settings=settings, storage=storage, llm_client=llm)
            created = await planner.plan_day(count=1, target_date=date(2027, 1, 20))
            updated = await planner.regenerate_post(
                created[0].id,
                extra_hint="more sarcasm, 2 lines max",
            )

    assert len(captured_prompts) == 2
    assert "Кто уже внедрил ИИ в CRM?" in captured_prompts[1]
    assert "more sarcasm, 2 lines max" in captured_prompts[1]
    assert updated.kind == PostKind.SINGLE


async def test_openrouter_reasoning_effort_payload() -> None:
    captured_bodies: list[dict[str, object]] = []

    def _capture(request: httpx.Request) -> httpx.Response:
        captured_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}]})

    with respx.mock(assert_all_called=True) as router:
        router.post("https://openrouter.ai/api/v1/chat/completions").mock(side_effect=_capture)
        async with (
            OpenRouterClient(
                api_key="k",
                model="openai/gpt-6-luna",
                system_prompt="s",
                reasoning_effort="none",
            ) as c_none,
            OpenRouterClient(
                api_key="k",
                model="openai/gpt-6-luna",
                system_prompt="s",
                reasoning_effort="off",
            ) as c_off,
        ):
            await c_none.generate_reply(root_post_text="p", conversation=[])
            await c_off.generate_reply(root_post_text="p", conversation=[])

    assert captured_bodies[0]["reasoning"] == {"effort": "none"}
    assert captured_bodies[1]["reasoning"] == {"enabled": False}


async def test_publisher_chains_two_part_thread_and_resumes_after_crash(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    storage = Storage(settings.database_path)
    past = datetime.now(UTC) - timedelta(minutes=5)

    # Post 1: fresh 2-part thread due now
    post1 = storage.create_scheduled_post(
        topic_slug="crm_dev",
        source_type="topic",
        source_ref="crm_dev",
        source_hash=None,
        kind=PostKind.THREAD,
        angle="mini_guide",
        language="ru",
        parts=["Часть 1: хук про CRM", "Часть 2: конкретный вывод"],
        scheduled_at=past,
    )

    # Post 2: crashed mid-thread (part 1 published, part 2 container already created)
    post2 = storage.create_scheduled_post(
        topic_slug="ai_automation",
        source_type="topic",
        source_ref="ai_automation",
        source_hash=None,
        kind=PostKind.THREAD,
        angle="short_insight",
        language="en",
        parts=["Part 1 already live", "Part 2 container created before crash"],
        scheduled_at=past,
    )
    storage.claim_scheduled_post(post2.id, max_attempts=3)
    storage.save_scheduled_post_part_published(post2.id, published_part_ids=["live_part_1"])
    storage.save_scheduled_post_container(post2.id, container_id="resumed_c2", part_index=1)

    created_payloads: list[dict[str, str]] = []

    def _capture_create(request: httpx.Request) -> httpx.Response:
        body = request.content.decode("utf-8")
        parsed = dict(pair.split("=", 1) for pair in body.split("&") if "=" in pair)
        created_payloads.append(parsed)
        idx = len(created_payloads)
        return httpx.Response(200, json={"id": f"c_p1_{idx}"})

    with respx.mock(assert_all_called=True) as router:
        router.get("https://graph.threads.com/v1.0/me/threads_publishing_limit").mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "quota_usage": 1,
                            "config": {"quota_total": 250, "quota_duration": 86400},
                            "reply_quota_usage": 0,
                            "reply_config": {"quota_total": 1000, "quota_duration": 86400},
                        }
                    ]
                },
            )
        )
        router.post("https://graph.threads.com/v1.0/me/threads").mock(side_effect=_capture_create)
        router.get("https://graph.threads.com/v1.0/c_p1_1").mock(
            return_value=httpx.Response(200, json={"id": "c_p1_1", "status": "FINISHED"})
        )
        router.get("https://graph.threads.com/v1.0/c_p1_2").mock(
            return_value=httpx.Response(200, json={"id": "c_p1_2", "status": "FINISHED"})
        )
        router.get("https://graph.threads.com/v1.0/resumed_c2").mock(
            return_value=httpx.Response(200, json={"id": "resumed_c2", "status": "FINISHED"})
        )
        router.post("https://graph.threads.com/v1.0/me/threads_publish").mock(
            side_effect=[
                httpx.Response(200, json={"id": "pub_1_root"}),
                httpx.Response(200, json={"id": "pub_1_part2"}),
                httpx.Response(200, json={"id": "pub_2_part2"}),
            ]
        )

        async with ThreadsClient(
            api_base_url=settings.normalized_threads_api_url(),
            auth_base_url=settings.normalized_threads_auth_url(),
        ) as threads:
            manager = TokenManager(settings=settings, storage=storage, threads_client=threads)
            publisher = PostPublisher(
                settings=settings,
                storage=storage,
                threads_client=threads,
                token_manager=manager,
            )
            stats = await publisher.publish_due(dry_run=False, max_per_run=5)

    assert stats.posts_published == 2
    assert stats.posts_failed == 0
    # Part 1 of post1 had no reply_to_id; part 2 chained onto pub_1_root;
    # post2 did NOT create any new container (resumed resumed_c2 directly).
    assert len(created_payloads) == 2
    assert "reply_to_id" not in created_payloads[0]
    assert created_payloads[1]["reply_to_id"] == "pub_1_root"

    done1 = storage.get_scheduled_post(post1.id)
    assert done1 is not None
    assert done1.status == ScheduledPostStatus.PUBLISHED
    assert done1.published_part_ids == ["pub_1_root", "pub_1_part2"]

    done2 = storage.get_scheduled_post(post2.id)
    assert done2 is not None
    assert done2.status == ScheduledPostStatus.PUBLISHED
    assert done2.published_part_ids == ["live_part_1", "pub_2_part2"]
    assert json.dumps(done2.published_part_ids) == '["live_part_1", "pub_2_part2"]'


async def test_planner_enqueues_ready_posts_verbatim_without_llm_calls(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    guides_dir = settings.content_dir / "guides"
    guides_dir.mkdir(parents=True)
    (guides_dir / "_topic.md").write_text(
        "---\nname: Guides\nlanguage: ru\nenabled: true\nweight: 2\n---\nGuides.\n",
        encoding="utf-8",
    )
    (guides_dir / "01_ready_single.md").write_text(
        "---\nready: true\nangle: opinion_take\nlanguage: ru\n---\n"
        "Готовый одиночный пост без переписывания.",
        encoding="utf-8",
    )
    (guides_dir / "02_ready_thread.md").write_text(
        "---\nready: true\nangle: mini_guide\nlanguage: ru\n---\n"
        "Первая часть готовой ветки.\n"
        "---PART---\n"
        "Вторая часть готовой ветки.",
        encoding="utf-8",
    )

    storage = Storage(settings.database_path)
    with respx.mock(assert_all_called=False) as router:
        route = router.post("https://openrouter.ai/api/v1/chat/completions").mock(
            return_value=httpx.Response(500, json={"error": "LLM must not be called"})
        )
        async with OpenRouterClient(
            api_key="or-key",
            model="google/gemini-2.5-flash",
            system_prompt="",
            post_system_prompt="Unused",
        ) as llm:
            planner = ContentPlanner(settings=settings, storage=storage, llm_client=llm)
            created = await planner.plan_day(count=2, target_date=date(2027, 1, 21))

    assert not route.called
    assert len(created) == 2
    assert created[0].source_type == "ready"
    assert created[0].kind == PostKind.SINGLE
    assert created[0].parts == ["Готовый одиночный пост без переписывания."]
    assert created[0].angle == "opinion_take"
    assert created[1].source_type == "ready"
    assert created[1].kind == PostKind.THREAD
    assert created[1].parts == ["Первая часть готовой ветки.", "Вторая часть готовой ветки."]
    assert (guides_dir / "_used" / "01_ready_single.md").exists()
    assert (guides_dir / "_used" / "02_ready_thread.md").exists()


async def test_publisher_enforces_min_cooldown_for_overdue_posts(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    settings.min_publish_cooldown_minutes = 10
    storage = Storage(settings.database_path)
    yesterday = datetime.now(UTC) - timedelta(days=1)

    p1 = storage.create_scheduled_post(
        topic_slug="guides",
        source_type="ready",
        source_ref="guides/p1.md",
        source_hash="h1",
        kind=PostKind.SINGLE,
        angle="opinion_take",
        language="ru",
        parts=["Вчерашний пост 1"],
        scheduled_at=yesterday,
    )
    p2 = storage.create_scheduled_post(
        topic_slug="guides",
        source_type="ready",
        source_ref="guides/p2.md",
        source_hash="h2",
        kind=PostKind.SINGLE,
        angle="short_insight",
        language="ru",
        parts=["Вчерашний пост 2"],
        scheduled_at=yesterday + timedelta(minutes=1),
    )

    with respx.mock(assert_all_called=True) as router:
        router.get("https://graph.threads.com/v1.0/me/threads_publishing_limit").mock(
            return_value=httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "quota_usage": 0,
                            "config": {"quota_total": 250, "quota_duration": 86400},
                            "reply_quota_usage": 0,
                            "reply_config": {"quota_total": 1000, "quota_duration": 86400},
                        }
                    ]
                },
            )
        )
        router.post("https://graph.threads.com/v1.0/me/threads").mock(
            return_value=httpx.Response(200, json={"id": "c_overdue_1"})
        )
        router.get("https://graph.threads.com/v1.0/c_overdue_1").mock(
            return_value=httpx.Response(200, json={"id": "c_overdue_1", "status": "FINISHED"})
        )
        router.post("https://graph.threads.com/v1.0/me/threads_publish").mock(
            return_value=httpx.Response(200, json={"id": "pub_overdue_1"})
        )

        async with ThreadsClient(
            api_base_url=settings.normalized_threads_api_url(),
            auth_base_url=settings.normalized_threads_auth_url(),
        ) as threads:
            manager = TokenManager(settings=settings, storage=storage, threads_client=threads)
            publisher = PostPublisher(
                settings=settings,
                storage=storage,
                threads_client=threads,
                token_manager=manager,
            )
            # First cycle publishes ONLY post 1 even though both are overdue from yesterday.
            first = await publisher.publish_due(dry_run=False, max_per_run=3)
            # Immediate second cycle publishes NOTHING because 10-min cooldown is active.
            second = await publisher.publish_due(dry_run=False, max_per_run=3)

    assert first.posts_published == 1
    assert second.posts_published == 0
    done_p1 = storage.get_scheduled_post(p1.id)
    done_p2 = storage.get_scheduled_post(p2.id)
    assert done_p1 is not None
    assert done_p1.status == ScheduledPostStatus.PUBLISHED
    assert done_p2 is not None
    assert done_p2.status == ScheduledPostStatus.QUEUED
