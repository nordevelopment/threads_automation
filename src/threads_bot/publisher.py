from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta

from pydantic import BaseModel

from threads_bot.config import Settings
from threads_bot.models import ContainerStatus, ScheduledPostRecord, ScheduledPostStatus
from threads_bot.storage import Storage
from threads_bot.threads_client import ThreadsApiError, ThreadsAuthError, ThreadsClient
from threads_bot.token_manager import TokenManager

logger = logging.getLogger(__name__)


class PublishStats(BaseModel):
    due_found: int = 0
    posts_published: int = 0
    posts_dry_run: int = 0
    posts_failed: int = 0


class PostPublisher:
    """Publishes due scheduled posts (single or 2-3 part threads) with crash recovery."""

    def __init__(
        self,
        *,
        settings: Settings,
        storage: Storage,
        threads_client: ThreadsClient,
        token_manager: TokenManager,
    ) -> None:
        self._settings = settings
        self._storage = storage
        self._threads = threads_client
        self._tokens = token_manager

    async def publish_due(
        self,
        *,
        dry_run: bool | None = None,
        max_per_run: int = 3,
    ) -> PublishStats:
        """Publish scheduled posts whose `scheduled_at <= now`."""
        is_dry_run = self._settings.dry_run if dry_run is None else dry_run
        stats = PublishStats()

        now_utc = datetime.now(UTC)
        due = self._storage.list_due_posts(
            now_utc=now_utc,
            max_attempts=self._settings.max_publish_attempts,
        )
        stats.due_found = len(due)
        if not due:
            return stats

        cooldown_minutes = self._settings.min_publish_cooldown_minutes
        last_published_at = (
            self._storage.get_last_published_post_at() if cooldown_minutes > 0 else None
        )
        cooldown_active = False
        if cooldown_minutes > 0 and last_published_at is not None:
            elapsed = now_utc - last_published_at
            cooldown = timedelta(minutes=cooldown_minutes)
            if elapsed < cooldown:
                cooldown_active = True
                wait_left = int((cooldown - elapsed).total_seconds() // 60) + 1
                logger.info(
                    "Publish cooldown active (%dm min): last post was %ds ago; "
                    "waiting ~%dm before publishing next new post",
                    cooldown_minutes,
                    int(elapsed.total_seconds()),
                    wait_left,
                )

        selected: list[ScheduledPostRecord] = []
        new_selected = 0
        for record in due:
            if len(selected) >= max_per_run:
                break
            if record.status == ScheduledPostStatus.PUBLISHING:
                # Always resume an interrupted multi-part thread without waiting for cooldown.
                selected.append(record)
                continue
            if cooldown_minutes > 0:
                if cooldown_active or new_selected >= 1:
                    continue
                new_selected += 1
            selected.append(record)

        if not selected:
            return stats

        token = await self._tokens.get_valid_token()
        if not is_dry_run:
            limit = await self._threads.get_publishing_limit(token)
            remaining = limit.post_remaining - self._settings.post_quota_safety_buffer
            if remaining <= 0:
                logger.warning(
                    "Post quota safety buffer reached (%d/%d used); skipping publish",
                    limit.post_quota_usage,
                    limit.post_quota_total,
                )
                return stats

        for record in selected:
            await self._publish_record(token, record, is_dry_run=is_dry_run, stats=stats)

        return stats

    async def publish_single_now(
        self,
        post_id: int,
        *,
        dry_run: bool | None = None,
    ) -> PublishStats:
        """Publish a specific scheduled post immediately regardless of `scheduled_at`."""
        is_dry_run = self._settings.dry_run if dry_run is None else dry_run
        record = self._storage.get_scheduled_post(post_id)
        if record is None:
            raise ValueError(f"Scheduled post #{post_id} not found")

        stats = PublishStats(due_found=1)
        token = await self._tokens.get_valid_token()
        await self._publish_record(token, record, is_dry_run=is_dry_run, stats=stats)
        return stats

    async def _publish_record(
        self,
        token: str,
        record: ScheduledPostRecord,
        *,
        is_dry_run: bool,
        stats: PublishStats,
    ) -> None:
        if is_dry_run:
            logger.info(
                "[DRY-RUN] Would publish scheduled post #%d [%s | %s | %d part(s)]: %r",
                record.id,
                record.topic_slug,
                record.kind.value,
                len(record.parts),
                record.parts[0][:140] if record.parts else "",
            )
            stats.posts_dry_run += 1
            return

        claimed = self._storage.claim_scheduled_post(
            record.id,
            max_attempts=self._settings.max_publish_attempts,
        )
        if claimed is None:
            logger.info(
                "Scheduled post #%d could not be claimed (status=%s)",
                record.id,
                record.status,
            )
            return

        published_ids = list(claimed.published_part_ids)
        try:
            start_idx = len(published_ids)
            for idx in range(start_idx, len(claimed.parts)):
                part_text = claimed.parts[idx]
                reply_to_id = published_ids[-1] if idx > 0 else None

                if (
                    claimed.pending_container_id is not None
                    and claimed.pending_part_index == idx
                ):
                    container_id = claimed.pending_container_id
                    logger.info(
                        "Resuming container %s for post #%d part %d/%d",
                        container_id,
                        claimed.id,
                        idx + 1,
                        len(claimed.parts),
                    )
                else:
                    container_id = await self._threads.create_text_container(
                        token,
                        text=part_text,
                        reply_to_id=reply_to_id,
                    )
                    self._storage.save_scheduled_post_container(
                        claimed.id,
                        container_id=container_id,
                        part_index=idx,
                    )
                    logger.info(
                        "Created container %s for post #%d part %d/%d",
                        container_id,
                        claimed.id,
                        idx + 1,
                        len(claimed.parts),
                    )

                part_pub_id = await self._wait_and_publish(token, container_id)
                published_ids.append(part_pub_id)
                self._storage.save_scheduled_post_part_published(
                    claimed.id,
                    published_part_ids=published_ids,
                )
                logger.info(
                    "Published post #%d part %d/%d -> Threads ID %s",
                    claimed.id,
                    idx + 1,
                    len(claimed.parts),
                    part_pub_id,
                )

                # Brief pause before chaining the next reply in a multi-part thread.
                if idx + 1 < len(claimed.parts) and self._settings.thread_part_delay_seconds > 0:
                    await asyncio.sleep(self._settings.thread_part_delay_seconds)

            self._storage.mark_scheduled_post_published(
                claimed.id,
                published_part_ids=published_ids,
            )
            stats.posts_published += 1
        except ThreadsAuthError:
            self._storage.mark_scheduled_post_failed(
                claimed.id,
                error_message="Threads authentication error",
            )
            stats.posts_failed += 1
            raise
        except ThreadsApiError as exc:
            logger.exception("Failed publishing scheduled post #%d", claimed.id)
            self._storage.mark_scheduled_post_failed(claimed.id, error_message=str(exc))
            stats.posts_failed += 1

    async def _wait_and_publish(self, token: str, container_id: str) -> str:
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
                    f"Container {container_id} failed ({status_resp.status}): {detail}"
                )

            if asyncio.get_running_loop().time() >= deadline:
                raise ThreadsApiError(
                    f"Timed out waiting for container {container_id} to finish"
                )
            await asyncio.sleep(self._settings.container_poll_interval_seconds)
