from __future__ import annotations

import argparse
import asyncio
import contextlib
import getpass
import logging
import signal
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from threads_bot.config import Settings
from threads_bot.content_loader import load_topics
from threads_bot.llm_client import OpenRouterClient
from threads_bot.models import ScheduledPostStatus
from threads_bot.planner import ContentPlanner
from threads_bot.publisher import PostPublisher
from threads_bot.storage import Storage
from threads_bot.telegram_client import TelegramBotClient
from threads_bot.telegram_inbox import TelegramInboxRunner
from threads_bot.threads_client import ThreadsAuthError, ThreadsClient
from threads_bot.token_manager import TokenManager
from threads_bot.worker import ThreadsReplyWorker

logger = logging.getLogger(__name__)


def _configure_logging(level_name: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level_name, logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    # Keep httpx from logging full request URLs (which may contain OAuth query params).
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def _read_prompt(path: Path, *, required: bool = True) -> str:
    if not path.exists():
        if required:
            msg = f"Prompt file not found: {path}"
            raise FileNotFoundError(msg)
        return ""
    return path.read_text(encoding="utf-8")


def _build_llm_client(
    settings: Settings,
    *,
    require_reply_prompt: bool = False,
    require_post_prompt: bool = False,
) -> OpenRouterClient:
    if settings.openrouter_api_key is None:
        raise ValueError("OPENROUTER_API_KEY must be set in .env")
    api_key = settings.openrouter_api_key.get_secret_value().strip()
    if not api_key:
        raise ValueError("OPENROUTER_API_KEY is empty")

    return OpenRouterClient(
        api_key=api_key,
        model=settings.openrouter_model,
        system_prompt=_read_prompt(settings.prompt_file_path, required=require_reply_prompt),
        post_system_prompt=_read_prompt(
            settings.post_prompt_file_path, required=require_post_prompt
        ),
        base_url=settings.normalized_openrouter_url(),
        site_url=settings.openrouter_site_url,
        app_name=settings.openrouter_app_name,
        temperature=settings.openrouter_temperature,
        max_tokens=settings.openrouter_max_tokens,
        post_max_tokens=settings.openrouter_post_max_tokens,
        reasoning_effort=settings.openrouter_reasoning_effort,
    )


async def _cmd_auth_exchange(settings: Settings, short_token: str | None) -> int:
    token_value = short_token
    if not token_value:
        token_value = getpass.getpass("Paste short-lived Threads OAuth token: ").strip()
    if not token_value:
        print("Error: empty token.", file=sys.stderr)
        return 1

    storage = Storage(settings.database_path)
    async with ThreadsClient(
        api_base_url=settings.normalized_threads_api_url(),
        auth_base_url=settings.normalized_threads_auth_url(),
    ) as threads:
        manager = TokenManager(settings=settings, storage=storage, threads_client=threads)
        stored = await manager.exchange_and_store(token_value)
        profile = await threads.get_me(stored.access_token)
        print(
            f"Saved 60-day token for @{profile.username} (id={profile.id}). "
            f"Expires at: {stored.expires_at.isoformat()}"
        )
    return 0


async def _cmd_token_status(settings: Settings) -> int:
    storage = Storage(settings.database_path)
    async with ThreadsClient(
        api_base_url=settings.normalized_threads_api_url(),
        auth_base_url=settings.normalized_threads_auth_url(),
    ) as threads:
        manager = TokenManager(settings=settings, storage=storage, threads_client=threads)
        stored = manager.load_or_bootstrap()
        profile = await threads.get_me(stored.access_token)
        limit = await threads.get_publishing_limit(stored.access_token)
        remaining_days = (stored.expires_at - datetime.now(UTC)).days
        refreshed_label = stored.refreshed_at.isoformat() if stored.refreshed_at else "never"
        print(f"Account:      @{profile.username} (id={profile.id})")
        print(f"Expires at:   {stored.expires_at.isoformat()} (~{remaining_days} days left)")
        print(f"Refreshed at: {refreshed_label}")
        print(
            f"Reply quota:  {limit.reply_quota_usage}/{limit.reply_quota_total} "
            f"({limit.reply_remaining} remaining)"
        )
        print(
            f"Post quota:   {limit.post_quota_usage}/{limit.post_quota_total} "
            f"({limit.post_remaining} remaining)"
        )
    return 0


async def _cmd_seed(settings: Settings) -> int:
    storage = Storage(settings.database_path)
    async with ThreadsClient(
        api_base_url=settings.normalized_threads_api_url(),
        auth_base_url=settings.normalized_threads_auth_url(),
    ) as threads:
        manager = TokenManager(settings=settings, storage=storage, threads_client=threads)
        worker = ThreadsReplyWorker(
            settings=settings,
            storage=storage,
            threads_client=threads,
            llm_client=None,
            token_manager=manager,
        )
        count = await worker.seed_existing_replies()
        print(f"Seeded {count} existing replies as skipped.")
    return 0


def _cmd_topics(settings: Settings) -> int:
    storage = Storage(settings.database_path)
    topics = load_topics(settings.content_dir)
    if not topics:
        print(f"No topic folders found in {settings.content_dir}")
        return 0

    print(f"Topics in {settings.content_dir}:")
    for topic in topics:
        fresh_ready = sum(
            1 for d in topic.drafts if d.is_ready and not storage.is_draft_used(d.content_hash)
        )
        fresh_drafts = sum(
            1 for d in topic.drafts if not d.is_ready and not storage.is_draft_used(d.content_hash)
        )
        status = "enabled" if topic.enabled else "disabled"
        print(
            f"- {topic.slug:<18} | {topic.name:<28} | lang={topic.language:<3} "
            f"| weight={topic.weight} | {status:<8} | ready={fresh_ready} drafts={fresh_drafts}"
        )
    return 0


async def _cmd_plan_day(
    settings: Settings,
    *,
    count: int | None,
    date_str: str | None,
    topic_filter: str | None,
    keep_drafts: bool,
) -> int:
    target_date: date | None = None
    if date_str:
        if date_str.lower() == "today":
            target_date = datetime.now(settings.zoneinfo()).date()
        elif date_str.lower() == "tomorrow":
            target_date = datetime.now(settings.zoneinfo()).date() + timedelta(days=1)
        else:
            target_date = date.fromisoformat(date_str)

    storage = Storage(settings.database_path)
    async with _build_llm_client(settings, require_post_prompt=True) as llm:
        planner = ContentPlanner(settings=settings, storage=storage, llm_client=llm)
        created = await planner.plan_day(
            count=count,
            target_date=target_date,
            topic_filter=topic_filter,
            archive_drafts=not keep_drafts,
        )

    tz = settings.zoneinfo()
    print(f"Planned {len(created)} post(s). Preview saved to: {settings.queue_preview_path}")
    for item in created:
        local_time = item.scheduled_at.astimezone(tz).strftime("%Y-%m-%d %H:%M")
        first_line = item.parts[0].splitlines()[0][:90] if item.parts else ""
        print(
            f"  #{item.id:<3} | {local_time} | {item.topic_slug:<16} "
            f"| {item.kind.value:<6} | {item.language} | {first_line}"
        )
    return 0


def _cmd_queue(settings: Settings, *, show_all: bool) -> int:
    storage = Storage(settings.database_path)
    tz = settings.zoneinfo()
    statuses = (
        None
        if show_all
        else [
            ScheduledPostStatus.QUEUED,
            ScheduledPostStatus.PUBLISHING,
            ScheduledPostStatus.FAILED,
        ]
    )
    items = storage.list_scheduled_posts(statuses=statuses, limit=40)

    # Refresh preview file even without OpenRouter credentials.
    dummy_llm = OpenRouterClient(api_key="unused", model="unused", system_prompt="")
    planner = ContentPlanner(settings=settings, storage=storage, llm_client=dummy_llm)
    preview_path = planner.render_queue_preview()

    if not items:
        print(f"Queue is empty. Preview: {preview_path}")
        return 0

    for item in items:
        local_time = item.scheduled_at.astimezone(tz).strftime("%Y-%m-%d %H:%M")
        print(
            f"\n=== #{item.id} | {local_time} | {item.topic_slug} | "
            f"{item.kind.value} | {item.language} | {item.status.value} "
            f"({item.source_type}: {item.source_ref or '-'}) ==="
        )
        for idx, part in enumerate(item.parts, start=1):
            if len(item.parts) > 1:
                print(f"[{idx}/{len(item.parts)}]")
            print(part)
        if item.error_message:
            print(f"ERROR: {item.error_message}")

    print(f"\nPreview file updated: {preview_path}")
    return 0


async def _cmd_queue_regen(
    settings: Settings,
    post_id: int,
    *,
    hint: str | None = None,
) -> int:
    storage = Storage(settings.database_path)
    async with _build_llm_client(settings, require_post_prompt=True) as llm:
        planner = ContentPlanner(settings=settings, storage=storage, llm_client=llm)
        updated = await planner.regenerate_post(post_id, extra_hint=hint)

    print(f"Regenerated post #{updated.id} (angle={updated.angle}, kind={updated.kind.value}):")
    for idx, part in enumerate(updated.parts, start=1):
        if len(updated.parts) > 1:
            print(f"[{idx}/{len(updated.parts)}]")
        print(part)
    print(f"Preview updated: {settings.queue_preview_path}")
    return 0


def _cmd_queue_cancel(settings: Settings, post_id: int) -> int:
    storage = Storage(settings.database_path)
    cancelled = storage.cancel_scheduled_post(post_id)
    dummy_llm = OpenRouterClient(api_key="unused", model="unused", system_prompt="")
    ContentPlanner(settings=settings, storage=storage, llm_client=dummy_llm).render_queue_preview()
    if not cancelled:
        print(f"Post #{post_id} not found or already published/cancelled.", file=sys.stderr)
        return 1
    print(f"Cancelled post #{post_id}. Preview updated: {settings.queue_preview_path}")
    return 0


async def _cmd_publish_due(
    settings: Settings,
    *,
    dry_run_override: bool | None,
    post_id: int | None,
) -> int:
    storage = Storage(settings.database_path)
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
        if post_id is not None:
            stats = await publisher.publish_single_now(post_id, dry_run=dry_run_override)
        else:
            stats = await publisher.publish_due(dry_run=dry_run_override)

    dummy_llm = OpenRouterClient(api_key="unused", model="unused", system_prompt="")
    ContentPlanner(settings=settings, storage=storage, llm_client=dummy_llm).render_queue_preview()
    print(stats.model_dump_json(indent=2))
    return 0


async def _maybe_auto_plan_today(
    settings: Settings,
    storage: Storage,
    planner: ContentPlanner,
) -> None:
    """When AUTO_PLAN_DAILY=true, generate a daily batch if today has zero active posts."""
    tz = settings.zoneinfo()
    now_local = datetime.now(UTC).astimezone(tz)
    if not (
        settings.posting_window_start_hour <= now_local.hour < settings.posting_window_end_hour
    ):
        return
    day_start = datetime(now_local.year, now_local.month, now_local.day, 0, 0, tzinfo=tz)
    day_end = day_start + timedelta(days=1)
    existing_count = storage.count_posts_in_window(
        start_utc=day_start.astimezone(UTC),
        end_utc=day_end.astimezone(UTC),
        statuses=[
            ScheduledPostStatus.QUEUED,
            ScheduledPostStatus.PUBLISHING,
            ScheduledPostStatus.PUBLISHED,
        ],
    )
    if existing_count == 0:
        logger.info("AUTO_PLAN_DAILY active and queue for today is empty; planning daily batch")
        await planner.plan_day(target_date=now_local.date())


async def _cmd_run(settings: Settings, *, daemon: bool, dry_run_override: bool | None) -> int:
    storage = Storage(settings.database_path)
    tg_enabled = daemon and settings.telegram_enabled()
    need_post_prompt = settings.auto_plan_daily or tg_enabled
    async with (
        ThreadsClient(
            api_base_url=settings.normalized_threads_api_url(),
            auth_base_url=settings.normalized_threads_auth_url(),
        ) as threads,
        _build_llm_client(
            settings,
            require_reply_prompt=settings.enable_auto_reply,
            require_post_prompt=need_post_prompt,
        ) as llm,
    ):
        manager = TokenManager(settings=settings, storage=storage, threads_client=threads)
        reply_worker = ThreadsReplyWorker(
            settings=settings,
            storage=storage,
            threads_client=threads,
            llm_client=llm,
            token_manager=manager,
        )
        publisher = PostPublisher(
            settings=settings,
            storage=storage,
            threads_client=threads,
            token_manager=manager,
        )
        planner = ContentPlanner(settings=settings, storage=storage, llm_client=llm)

        if not daemon:
            stats = await reply_worker.run_cycle(dry_run=dry_run_override)
            print(stats.model_dump_json(indent=2))
            return 0

        stop_event = asyncio.Event()
        publish_lock = asyncio.Lock()
        loop = asyncio.get_running_loop()

        def _handle_stop(*_: object) -> None:
            stop_event.set()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _handle_stop)
            except NotImplementedError:
                signal.signal(sig, _handle_stop)

        tg_client: TelegramBotClient | None = None
        tg_task: asyncio.Task[None] | None = None
        if tg_enabled and settings.telegram_bot_token is not None:
            tg_client = TelegramBotClient(
                bot_token=settings.telegram_bot_token.get_secret_value(),
                api_base_url=settings.normalized_telegram_api_url(),
            )
            inbox = TelegramInboxRunner(
                settings=settings,
                storage=storage,
                planner=planner,
                publisher=publisher,
                threads_client=threads,
                token_manager=manager,
                tg_client=tg_client,
                publish_lock=publish_lock,
                dry_run_override=dry_run_override,
            )
            tg_task = asyncio.create_task(inbox.run_forever(stop_event), name="telegram-inbox")

        interval = settings.poll_interval_seconds
        logger.info(
            "Unified daemon started (interval=%ds, auto_reply=%s, auto_post=%s, "
            "auto_plan=%s, telegram_inbox=%s)",
            interval,
            settings.enable_auto_reply,
            settings.enable_auto_post,
            settings.auto_plan_daily,
            tg_enabled,
        )
        try:
            while not stop_event.is_set():
                try:
                    if settings.enable_auto_reply:
                        await reply_worker.run_cycle(dry_run=dry_run_override)
                    if settings.enable_auto_post:
                        if settings.auto_plan_daily:
                            await _maybe_auto_plan_today(settings, storage, planner)
                        async with publish_lock:
                            pub_stats = await publisher.publish_due(dry_run=dry_run_override)
                        if pub_stats.posts_published > 0 or pub_stats.posts_failed > 0:
                            planner.render_queue_preview()
                except ThreadsAuthError:
                    logger.exception(
                        "Threads authentication failed. Stopping daemon until token is renewed."
                    )
                    raise
                except Exception:
                    logger.exception("Unhandled error in daemon tick; will retry next interval")

                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=float(interval))
                except TimeoutError:
                    continue
        finally:
            stop_event.set()
            if tg_task is not None:
                try:
                    await asyncio.wait_for(tg_task, timeout=10.0)
                except TimeoutError:
                    tg_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await tg_task
            if tg_client is not None:
                await tg_client.aclose()
        logger.info("Daemon stopped cleanly")
    return 0


def _add_mode_flags(cmd: argparse.ArgumentParser) -> None:
    mode_group = cmd.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--dry-run",
        action="store_true",
        help="Force dry-run mode (log actions without publishing)",
    )
    mode_group.add_argument(
        "--live",
        action="store_true",
        help="Force live publishing mode (overrides DRY_RUN=true in .env)",
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="threads-bot",
        description="Autonomous Threads auto-reply and auto-posting worker",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    exchange = sub.add_parser(
        "auth-exchange",
        help="Exchange a short-lived Threads OAuth token for a 60-day token and store it in SQLite",
    )
    exchange.add_argument(
        "--short-token",
        default=None,
        help="Short-lived token (omit to enter interactively without saving to shell history)",
    )

    sub.add_parser(
        "token-status",
        help="Show stored Threads token expiry, connected account, and 24h quotas",
    )
    sub.add_parser(
        "seed",
        help="Mark existing replies on recent posts as skipped before first live run",
    )

    run_once = sub.add_parser("run-once", help="Execute a single auto-reply poll cycle")
    _add_mode_flags(run_once)

    daemon = sub.add_parser(
        "daemon",
        help="Run continuous worker (auto-reply + scheduled auto-posting) until SIGINT/SIGTERM",
    )
    _add_mode_flags(daemon)

    sub.add_parser("topics", help="List topic folders and fresh draft counts in content/")

    plan = sub.add_parser(
        "plan-day",
        help="Generate a batch of scheduled posts for a day into SQLite and data/queue_preview.md",
    )
    plan.add_argument(
        "--count",
        type=int,
        default=None,
        help="How many posts to generate (defaults up to MAX_POSTS_PER_DAY)",
    )
    plan.add_argument(
        "--date",
        default="today",
        help="Target date: 'today', 'tomorrow', or YYYY-MM-DD",
    )
    plan.add_argument(
        "--topic",
        default=None,
        help="Optional topic folder slug to generate posts only for that category",
    )
    plan.add_argument(
        "--keep-drafts",
        action="store_true",
        help="Do not move consumed draft files to _used/ (still tracked by hash in SQLite)",
    )

    queue_cmd = sub.add_parser("queue", help="Inspect upcoming scheduled posts in the queue")
    queue_cmd.add_argument(
        "--all",
        action="store_true",
        help="Include published and cancelled posts as well",
    )

    regen = sub.add_parser("queue-regen", help="Regenerate a queued post with a fresh angle")
    regen.add_argument("post_id", type=int, help="Scheduled post ID to regenerate")
    regen.add_argument(
        "--hint",
        default=None,
        help="Optional extra instruction for regeneration (e.g. 'shorter and more sarcastic')",
    )

    cancel = sub.add_parser("queue-cancel", help="Cancel a queued post so it will not publish")
    cancel.add_argument("post_id", type=int, help="Scheduled post ID to cancel")

    pub = sub.add_parser(
        "publish-due",
        help="Publish scheduled posts that are due now (or a specific --post-id immediately)",
    )
    _add_mode_flags(pub)
    pub.add_argument(
        "--post-id",
        type=int,
        default=None,
        help="Publish a specific queued post ID right now",
    )

    return parser


def main(argv: list[str] | None = None) -> None:
    parser = _build_parser()
    args = parser.parse_args(argv)
    settings = Settings()
    _configure_logging(settings.log_level)

    dry_run_override: bool | None = None
    if getattr(args, "dry_run", False):
        dry_run_override = True
    elif getattr(args, "live", False):
        dry_run_override = False

    try:
        if args.command == "auth-exchange":
            code = asyncio.run(_cmd_auth_exchange(settings, args.short_token))
        elif args.command == "token-status":
            code = asyncio.run(_cmd_token_status(settings))
        elif args.command == "seed":
            code = asyncio.run(_cmd_seed(settings))
        elif args.command == "topics":
            code = _cmd_topics(settings)
        elif args.command == "plan-day":
            code = asyncio.run(
                _cmd_plan_day(
                    settings,
                    count=args.count,
                    date_str=args.date,
                    topic_filter=args.topic,
                    keep_drafts=args.keep_drafts,
                )
            )
        elif args.command == "queue":
            code = _cmd_queue(settings, show_all=args.all)
        elif args.command == "queue-regen":
            code = asyncio.run(_cmd_queue_regen(settings, args.post_id, hint=args.hint))
        elif args.command == "queue-cancel":
            code = _cmd_queue_cancel(settings, args.post_id)
        elif args.command == "publish-due":
            code = asyncio.run(
                _cmd_publish_due(
                    settings,
                    dry_run_override=dry_run_override,
                    post_id=args.post_id,
                )
            )
        elif args.command == "run-once":
            code = asyncio.run(_cmd_run(settings, daemon=False, dry_run_override=dry_run_override))
        elif args.command == "daemon":
            code = asyncio.run(_cmd_run(settings, daemon=True, dry_run_override=dry_run_override))
        else:
            parser.error(f"Unknown command: {args.command}")
    except KeyboardInterrupt:
        code = 130
    except Exception as exc:
        logging.getLogger(__name__).error("Fatal error: %s", exc)
        code = 1

    raise SystemExit(code)
