from __future__ import annotations

import argparse
import asyncio
import getpass
import logging
import signal
import sys
from datetime import UTC, datetime

from threads_bot.config import Settings
from threads_bot.llm_client import OpenRouterClient
from threads_bot.storage import Storage
from threads_bot.threads_client import ThreadsClient
from threads_bot.token_manager import TokenManager
from threads_bot.worker import ThreadsReplyWorker


def _configure_logging(level_name: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level_name, logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    # Keep httpx from logging full request URLs (which may contain OAuth query params).
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def _load_prompt(settings: Settings) -> str:
    if not settings.prompt_file_path.exists():
        msg = f"System prompt file not found: {settings.prompt_file_path}"
        raise FileNotFoundError(msg)
    return settings.prompt_file_path.read_text(encoding="utf-8")


def _build_llm_client(settings: Settings) -> OpenRouterClient:
    if settings.openrouter_api_key is None:
        raise ValueError("OPENROUTER_API_KEY must be set in .env")
    api_key = settings.openrouter_api_key.get_secret_value().strip()
    if not api_key:
        raise ValueError("OPENROUTER_API_KEY is empty")

    return OpenRouterClient(
        api_key=api_key,
        model=settings.openrouter_model,
        system_prompt=_load_prompt(settings),
        base_url=settings.normalized_openrouter_url(),
        site_url=settings.openrouter_site_url,
        app_name=settings.openrouter_app_name,
        temperature=settings.openrouter_temperature,
        max_tokens=settings.openrouter_max_tokens,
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
        print(f"Post quota:   {limit.post_quota_usage}/{limit.post_quota_total}")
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


async def _cmd_run(settings: Settings, *, daemon: bool, dry_run_override: bool | None) -> int:
    storage = Storage(settings.database_path)
    async with (
        ThreadsClient(
            api_base_url=settings.normalized_threads_api_url(),
            auth_base_url=settings.normalized_threads_auth_url(),
        ) as threads,
        _build_llm_client(settings) as llm,
    ):
        manager = TokenManager(settings=settings, storage=storage, threads_client=threads)
        worker = ThreadsReplyWorker(
            settings=settings,
            storage=storage,
            threads_client=threads,
            llm_client=llm,
            token_manager=manager,
        )

        if not daemon:
            stats = await worker.run_cycle(dry_run=dry_run_override)
            print(stats.model_dump_json(indent=2))
            return 0

        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()

        def _handle_stop(*_: object) -> None:
            stop_event.set()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _handle_stop)
            except NotImplementedError:
                signal.signal(sig, _handle_stop)

        await worker.run_daemon(stop_event=stop_event, dry_run=dry_run_override)
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="threads-bot",
        description="Autonomous Threads comment auto-reply worker",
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
        help="Show stored Threads token expiry, connected account, and 24h reply quota",
    )

    sub.add_parser(
        "seed",
        help="Mark existing replies on recent posts as skipped before first live run",
    )

    for name, help_text in (
        ("run-once", "Execute a single poll-and-reply cycle"),
        ("daemon", "Run continuous polling worker until SIGINT/SIGTERM"),
    ):
        cmd = sub.add_parser(name, help=help_text)
        mode_group = cmd.add_mutually_exclusive_group()
        mode_group.add_argument(
            "--dry-run",
            action="store_true",
            help="Force dry-run mode (log LLM replies without publishing)",
        )
        mode_group.add_argument(
            "--live",
            action="store_true",
            help="Force live publishing mode (overrides DRY_RUN=true in .env)",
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
