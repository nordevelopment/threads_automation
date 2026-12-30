from __future__ import annotations

import asyncio
import logging
import random
from collections import defaultdict
from datetime import UTC, datetime, timedelta

from pydantic import BaseModel

from threads_bot.config import Settings
from threads_bot.llm_client import OpenRouterClient, OpenRouterError
from threads_bot.models import (
    ContainerStatus,
    ConversationTurn,
    ProcessedReplyRecord,
    ReplyStatus,
    ThreadsPost,
    ThreadsReply,
)
from threads_bot.storage import Storage
from threads_bot.threads_client import ThreadsApiError, ThreadsAuthError, ThreadsClient
from threads_bot.token_manager import TokenManager

logger = logging.getLogger(__name__)


class CycleStats(BaseModel):
    posts_scanned: int = 0
    replies_seen: int = 0
    containers_resumed: int = 0
    replies_published: int = 0
    replies_dry_run: int = 0
    replies_skipped: int = 0
    replies_failed: int = 0


def is_own_reply(reply: ThreadsReply, my_username: str) -> bool:
    return reply.is_reply_owned_by_me or (
        reply.username is not None and reply.username.lower() == my_username.lower()
    )


def build_parent_chain(
    target: ThreadsReply,
    replies_by_id: dict[str, ThreadsReply],
    my_username: str,
    *,
    max_depth: int = 20,
) -> list[ConversationTurn]:
    """Walk `replied_to` links up to the root post and return chronological turns."""
    chain: list[ThreadsReply] = []
    seen: set[str] = set()
    current: ThreadsReply | None = target

    while current is not None and len(chain) < max_depth:
        if current.id in seen:
            break
        seen.add(current.id)
        chain.append(current)
        parent_id = current.replied_to.id if current.replied_to is not None else None
        current = replies_by_id.get(parent_id) if parent_id is not None else None

    chain.reverse()
    return [
        ConversationTurn(
            author=item.username or "user",
            is_post_author=is_own_reply(item, my_username),
            text=item.text,
        )
        for item in chain
    ]


def count_bot_replies_in_branch(
    target: ThreadsReply,
    replies_by_id: dict[str, ThreadsReply],
    my_username: str,
) -> int:
    """Count how many replies by the post author already exist along this reply's ancestry."""
    turns = build_parent_chain(target, replies_by_id, my_username)
    return sum(1 for turn in turns if turn.is_post_author)


def has_author_child_reply(
    reply_id: str,
    children_by_parent: dict[str, list[ThreadsReply]],
    my_username: str,
) -> bool:
    """Return True if the post author already replied directly to `reply_id` in Threads."""
    return any(is_own_reply(child, my_username) for child in children_by_parent.get(reply_id, []))


class ThreadsReplyWorker:
    """Polls own Threads posts, generates replies via OpenRouter, and publishes via 2-step API."""

    def __init__(
        self,
        *,
        settings: Settings,
        storage: Storage,
        threads_client: ThreadsClient,
        llm_client: OpenRouterClient | None,
        token_manager: TokenManager,
    ) -> None:
        self._settings = settings
        self._storage = storage
        self._threads = threads_client
        self._llm = llm_client
        self._tokens = token_manager

    async def seed_existing_replies(self) -> int:
        """Mark all existing comments on recent posts as skipped to prevent first-run spam."""
        token = await self._tokens.get_valid_token()
        profile = await self._threads.get_me(token)
        posts = await self._threads.get_my_posts(token, limit=self._settings.posts_lookback_limit)

        seeded = 0
        for post in posts:
            replies = await self._threads.get_conversation(token, post.id)
            for reply in replies:
                if is_own_reply(reply, profile.username):
                    continue
                if self._storage.get_reply(reply.id) is not None:
                    continue
                self._storage.mark_skipped(
                    reply_id=reply.id,
                    root_post_id=post.id,
                    parent_id=reply.replied_to.id if reply.replied_to else post.id,
                    author_username=reply.username,
                    incoming_text=reply.text,
                    reason="seeded_existing",
                )
                seeded += 1
        logger.info("Seeded %d existing replies across %d posts", seeded, len(posts))
        return seeded

    async def run_cycle(self, *, dry_run: bool | None = None) -> CycleStats:
        """Execute a single polling and reply-publishing pass."""
        is_dry_run = self._settings.dry_run if dry_run is None else dry_run
        stats = CycleStats()

        token = await self._tokens.get_valid_token()
        profile = await self._threads.get_me(token)
        logger.info("Starting cycle for @%s (dry_run=%s)", profile.username, is_dry_run)

        if not is_dry_run:
            stats.containers_resumed = await self._resume_pending_containers(token, stats)

        limit = await self._threads.get_publishing_limit(token)
        available_quota = limit.reply_remaining - self._settings.quota_safety_buffer
        logger.info(
            "Reply quota: used=%d/%d, remaining_after_buffer=%d",
            limit.reply_quota_usage,
            limit.reply_quota_total,
            max(0, available_quota),
        )
        if not is_dry_run and available_quota <= 0:
            logger.warning("Reply quota buffer reached; skipping new reply generation this cycle")
            return stats

        posts = await self._threads.get_my_posts(token, limit=self._settings.posts_lookback_limit)
        now = datetime.now(UTC)
        post_cutoff = now - timedelta(days=self._settings.posts_max_age_days)
        reply_cutoff = (
            now - timedelta(hours=self._settings.ignore_replies_older_than_hours)
            if self._settings.ignore_replies_older_than_hours > 0
            else None
        )

        budget = self._settings.max_replies_per_cycle
        if not is_dry_run:
            budget = min(budget, available_quota)

        for post in posts:
            if post.timestamp.astimezone(UTC) < post_cutoff:
                continue
            stats.posts_scanned += 1
            if self._replies_acted(stats) >= budget:
                break

            await self._process_post(
                token=token,
                my_username=profile.username,
                post=post,
                reply_cutoff=reply_cutoff,
                budget=budget,
                is_dry_run=is_dry_run,
                stats=stats,
            )

        logger.info("Cycle complete: %s", stats.model_dump())
        return stats

    async def run_daemon(
        self,
        *,
        stop_event: asyncio.Event,
        dry_run: bool | None = None,
    ) -> None:
        """Run polling cycles continuously until `stop_event` is set."""
        interval = self._settings.poll_interval_seconds
        logger.info("Daemon started (poll_interval=%ds)", interval)
        while not stop_event.is_set():
            try:
                await self.run_cycle(dry_run=dry_run)
            except ThreadsAuthError:
                logger.exception(
                    "Threads authentication failed. Stopping daemon until token is renewed."
                )
                raise
            except Exception:
                logger.exception("Unhandled error in polling cycle; will retry next interval")

            try:
                await asyncio.wait_for(stop_event.wait(), timeout=float(interval))
            except TimeoutError:
                continue
        logger.info("Daemon stopped cleanly")

    async def _process_post(
        self,
        *,
        token: str,
        my_username: str,
        post: ThreadsPost,
        reply_cutoff: datetime | None,
        budget: int,
        is_dry_run: bool,
        stats: CycleStats,
    ) -> None:
        try:
            replies = await self._threads.get_conversation(token, post.id)
        except ThreadsApiError:
            logger.exception("Failed to fetch conversation for post %s", post.id)
            return

        if not replies:
            return

        replies_by_id = {r.id: r for r in replies}
        children_by_parent: dict[str, list[ThreadsReply]] = defaultdict(list)
        for reply in replies:
            parent_id = reply.replied_to.id if reply.replied_to is not None else post.id
            children_by_parent[parent_id].append(reply)

        ordered = sorted(replies, key=lambda item: item.timestamp)
        for reply in ordered:
            if self._replies_acted(stats) >= budget:
                break
            stats.replies_seen += 1

            if is_own_reply(reply, my_username):
                continue

            if not reply.text.strip():
                continue

            if (reply.hide_status or "").upper() == "HIDDEN":
                continue

            if reply_cutoff is not None and reply.timestamp.astimezone(UTC) < reply_cutoff:
                continue

            existing = self._storage.get_reply(reply.id)
            if existing is not None and not (
                existing.status == ReplyStatus.FAILED
                and existing.attempts < self._settings.max_publish_attempts
            ):
                continue

            parent_id = reply.replied_to.id if reply.replied_to else post.id

            if has_author_child_reply(reply.id, children_by_parent, my_username):
                if not is_dry_run:
                    self._storage.mark_skipped(
                        reply_id=reply.id,
                        root_post_id=post.id,
                        parent_id=parent_id,
                        author_username=reply.username,
                        incoming_text=reply.text,
                        reason="already_replied_in_threads",
                    )
                stats.replies_skipped += 1
                continue

            branch_depth = count_bot_replies_in_branch(reply, replies_by_id, my_username)
            if branch_depth >= self._settings.max_bot_replies_per_branch:
                if not is_dry_run:
                    self._storage.mark_skipped(
                        reply_id=reply.id,
                        root_post_id=post.id,
                        parent_id=parent_id,
                        author_username=reply.username,
                        incoming_text=reply.text,
                        reason=f"max_branch_depth_{self._settings.max_bot_replies_per_branch}",
                    )
                stats.replies_skipped += 1
                continue

            await self._handle_candidate_reply(
                token=token,
                my_username=my_username,
                post=post,
                reply=reply,
                parent_id=parent_id,
                replies_by_id=replies_by_id,
                is_dry_run=is_dry_run,
                stats=stats,
            )

    async def _handle_candidate_reply(
        self,
        *,
        token: str,
        my_username: str,
        post: ThreadsPost,
        reply: ThreadsReply,
        parent_id: str,
        replies_by_id: dict[str, ThreadsReply],
        is_dry_run: bool,
        stats: CycleStats,
    ) -> None:
        if self._llm is None:
            raise RuntimeError("OpenRouter client is required to generate replies")

        conversation = build_parent_chain(reply, replies_by_id, my_username)

        if is_dry_run:
            try:
                decision = await self._llm.generate_reply(
                    root_post_text=post.text,
                    conversation=conversation,
                )
            except OpenRouterError:
                logger.exception("Dry-run LLM generation failed for reply %s", reply.id)
                stats.replies_failed += 1
                return

            if not decision.should_reply or not decision.reply_text:
                logger.info(
                    "[DRY-RUN] Would SKIP reply %s from @%s (%s): %r",
                    reply.id,
                    reply.username,
                    decision.skip_reason,
                    reply.text[:120],
                )
                stats.replies_skipped += 1
                return

            logger.info(
                "[DRY-RUN] Would REPLY to %s (@%s: %r) -> %r",
                reply.id,
                reply.username,
                reply.text[:120],
                decision.reply_text,
            )
            stats.replies_dry_run += 1
            return

        claimed = self._storage.claim_reply_for_processing(
            reply_id=reply.id,
            root_post_id=post.id,
            parent_id=parent_id,
            author_username=reply.username,
            incoming_text=reply.text,
            max_attempts=self._settings.max_publish_attempts,
        )
        if not claimed:
            return

        try:
            decision = await self._llm.generate_reply(
                root_post_text=post.text,
                conversation=conversation,
            )
        except OpenRouterError as exc:
            logger.exception("OpenRouter error for reply %s", reply.id)
            self._storage.mark_failed(reply.id, error_message=str(exc))
            stats.replies_failed += 1
            return

        if not decision.should_reply or not decision.reply_text:
            self._storage.mark_skipped(
                reply_id=reply.id,
                root_post_id=post.id,
                parent_id=parent_id,
                author_username=reply.username,
                incoming_text=reply.text,
                reason=decision.skip_reason or "model_skipped",
            )
            stats.replies_skipped += 1
            return

        try:
            container_id = await self._threads.create_reply_container(
                token,
                text=decision.reply_text,
                reply_to_id=reply.id,
            )
            self._storage.mark_container_created(
                reply.id,
                container_id=container_id,
                reply_text=decision.reply_text,
            )
            logger.info(
                "Created reply container %s for comment %s (@%s)",
                container_id,
                reply.id,
                reply.username,
            )
            published_id = await self._wait_and_publish_container(token, container_id)
            self._storage.mark_published(
                reply.id,
                published_reply_id=published_id,
                reply_text=decision.reply_text,
            )
            logger.info(
                "Published reply %s in response to %s (@%s)",
                published_id,
                reply.id,
                reply.username,
            )
            stats.replies_published += 1
        except ThreadsAuthError:
            self._storage.mark_failed(reply.id, error_message="Threads authentication error")
            stats.replies_failed += 1
            raise
        except ThreadsApiError as exc:
            logger.exception("Failed publishing reply to %s", reply.id)
            self._storage.mark_failed(reply.id, error_message=str(exc))
            stats.replies_failed += 1

    async def _resume_pending_containers(self, token: str, stats: CycleStats) -> int:
        """Finish publishing containers created before an unexpected process restart."""
        pending: list[ProcessedReplyRecord] = self._storage.list_by_status(
            ReplyStatus.CONTAINER_CREATED
        )
        resumed = 0
        for record in pending:
            if not record.container_id:
                self._storage.mark_failed(record.reply_id, error_message="Missing container_id")
                stats.replies_failed += 1
                continue
            try:
                published_id = await self._wait_and_publish_container(
                    token,
                    record.container_id,
                    initial_delay_seconds=0.0,
                )
                self._storage.mark_published(record.reply_id, published_reply_id=published_id)
                resumed += 1
                stats.replies_published += 1
                logger.info(
                    "Resumed and published container %s for reply %s -> %s",
                    record.container_id,
                    record.reply_id,
                    published_id,
                )
            except ThreadsAuthError:
                raise
            except ThreadsApiError as exc:
                logger.exception(
                    "Failed to resume container %s for reply %s",
                    record.container_id,
                    record.reply_id,
                )
                self._storage.mark_failed(record.reply_id, error_message=str(exc))
                stats.replies_failed += 1
        return resumed

    async def _wait_and_publish_container(
        self,
        token: str,
        container_id: str,
        *,
        initial_delay_seconds: float | None = None,
    ) -> str:
        delay = (
            initial_delay_seconds
            if initial_delay_seconds is not None
            else random.uniform(
                self._settings.reply_min_delay_seconds,
                self._settings.reply_max_delay_seconds,
            )
        )
        if delay > 0:
            logger.debug("Waiting %.1fs before checking container %s", delay, container_id)
            await asyncio.sleep(delay)

        deadline = asyncio.get_running_loop().time() + self._settings.container_poll_timeout_seconds
        while True:
            status_resp = await self._threads.get_container_status(token, container_id)
            if status_resp.status == ContainerStatus.PUBLISHED:
                return container_id
            if status_resp.status == ContainerStatus.FINISHED:
                return await self._threads.publish_container(token, creation_id=container_id)
            if status_resp.status in {ContainerStatus.ERROR, ContainerStatus.EXPIRED}:
                detail = status_resp.error_message or status_resp.status.value
                raise ThreadsApiError(
                    f"Container {container_id} failed with status {status_resp.status}: {detail}"
                )

            if asyncio.get_running_loop().time() >= deadline:
                raise ThreadsApiError(
                    f"Timed out waiting for container {container_id} to finish processing"
                )
            await asyncio.sleep(self._settings.container_poll_interval_seconds)

    @staticmethod
    def _replies_acted(stats: CycleStats) -> int:
        return stats.replies_published + stats.replies_dry_run
