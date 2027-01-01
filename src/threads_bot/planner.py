from __future__ import annotations

import logging
import random
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from threads_bot.config import Settings
from threads_bot.content_loader import archive_draft_file, detect_text_language, load_topics
from threads_bot.llm_client import OpenRouterClient
from threads_bot.models import (
    GeneratedPost,
    PostAngle,
    PostKind,
    ScheduledPostRecord,
    ScheduledPostStatus,
    TopicCategory,
    TopicDraft,
)
from threads_bot.storage import Storage
from threads_bot.text_utils import sanitize_reply_text, truncate_for_threads

logger = logging.getLogger(__name__)

_ACTIVE_DAY_STATUSES = [
    ScheduledPostStatus.QUEUED,
    ScheduledPostStatus.PUBLISHING,
    ScheduledPostStatus.PUBLISHED,
]


def compute_schedule_slots(
    *,
    target_date: date,
    count: int,
    settings: Settings,
    existing_times_utc: list[datetime],
    now_utc: datetime | None = None,
) -> list[datetime]:
    """Compute jittered UTC publishing slots inside the active local-time window."""
    if count <= 0:
        return []

    tz = settings.zoneinfo()
    now_local = (now_utc or datetime.now(UTC)).astimezone(tz)
    window_start = datetime(
        target_date.year,
        target_date.month,
        target_date.day,
        settings.posting_window_start_hour,
        0,
        tzinfo=tz,
    )
    window_end = datetime(
        target_date.year,
        target_date.month,
        target_date.day,
        settings.posting_window_end_hour,
        0,
        tzinfo=tz,
    )

    effective_start = window_start
    if target_date == now_local.date():
        earliest_today = now_local + timedelta(minutes=10)
        if earliest_today > effective_start:
            effective_start = earliest_today

    if effective_start >= window_end:
        return []

    existing_local = sorted(dt.astimezone(tz) for dt in existing_times_utc)
    min_gap = timedelta(minutes=settings.min_post_interval_minutes)
    jitter_max = settings.post_jitter_minutes

    available_minutes = (window_end - effective_start).total_seconds() / 60.0
    if available_minutes < 1:
        return []

    step_minutes = max(
        float(settings.min_post_interval_minutes),
        available_minutes / max(count, 1),
    )

    slots: list[datetime] = []
    cursor = effective_start
    occupied = list(existing_local)

    for _ in range(count):
        # Advance cursor until it respects min_gap from all existing/already-picked slots.
        while True:
            conflict = next((t for t in occupied if abs(t - cursor) < min_gap), None)
            if conflict is None:
                break
            cursor = conflict + min_gap
            if cursor >= window_end:
                break

        if cursor >= window_end:
            break

        jitter = random.randint(-jitter_max, jitter_max) if jitter_max > 0 else 0
        candidate = cursor + timedelta(minutes=jitter)
        candidate = max(effective_start, min(candidate, window_end - timedelta(minutes=1)))
        # Ensure jitter did not violate min_gap against occupied slots.
        if any(abs(t - candidate) < min_gap for t in occupied):
            candidate = cursor

        slots.append(candidate.astimezone(UTC))
        occupied.append(candidate)
        occupied.sort()
        cursor = candidate + timedelta(minutes=step_minutes)

    return slots


class ContentPlanner:
    """Generates batches of Threads posts from topic folders and drafts into the SQLite queue."""

    def __init__(
        self,
        *,
        settings: Settings,
        storage: Storage,
        llm_client: OpenRouterClient,
    ) -> None:
        self._settings = settings
        self._storage = storage
        self._llm = llm_client

    async def plan_day(
        self,
        *,
        count: int | None = None,
        target_date: date | None = None,
        topic_filter: str | None = None,
        archive_drafts: bool = True,
    ) -> list[ScheduledPostRecord]:
        """Generate up to `count` scheduled posts for `target_date` and save them as QUEUED."""
        tz = self._settings.zoneinfo()
        now_utc = datetime.now(UTC)
        plan_date = target_date or now_utc.astimezone(tz).date()

        categories = [c for c in load_topics(self._settings.content_dir) if c.enabled]
        if topic_filter:
            categories = [c for c in categories if c.slug == topic_filter]
        if not categories:
            raise ValueError(
                f"No enabled topic folders found in {self._settings.content_dir}"
                + (f" matching '{topic_filter}'" if topic_filter else "")
            )

        day_start_local = datetime(plan_date.year, plan_date.month, plan_date.day, 0, 0, tzinfo=tz)
        day_end_local = day_start_local + timedelta(days=1)
        day_start_utc = day_start_local.astimezone(UTC)
        day_end_utc = day_end_local.astimezone(UTC)

        existing_today = [
            rec
            for rec in self._storage.list_scheduled_posts(statuses=_ACTIVE_DAY_STATUSES, limit=100)
            if day_start_utc <= rec.scheduled_at < day_end_utc
        ]
        remaining_daily_cap = max(0, self._settings.max_posts_per_day - len(existing_today))
        desired = remaining_daily_cap if count is None else min(count, remaining_daily_cap)
        if desired <= 0:
            logger.info(
                "Daily cap (%d) already reached for %s (%d existing posts)",
                self._settings.max_posts_per_day,
                plan_date.isoformat(),
                len(existing_today),
            )
            self.render_queue_preview()
            return []

        slots = compute_schedule_slots(
            target_date=plan_date,
            count=desired,
            settings=self._settings,
            existing_times_utc=[r.scheduled_at for r in existing_today],
            now_utc=now_utc,
        )
        if not slots:
            logger.warning(
                "No available posting slots left on %s inside window %02d:00-%02d:00 (%s)",
                plan_date.isoformat(),
                self._settings.posting_window_start_hour,
                self._settings.posting_window_end_hour,
                self._settings.timezone,
            )
            return []

        # Collect fresh unused drafts across selected categories.
        fresh_drafts: list[tuple[TopicCategory, TopicDraft]] = []
        for cat in categories:
            for candidate_draft in cat.drafts:
                if not self._storage.is_draft_used(candidate_draft.content_hash):
                    fresh_drafts.append((cat, candidate_draft))

        usage_counts = self._storage.topic_usage_counts(limit_recent=60)
        recent_texts = self._storage.list_recent_post_texts(
            limit=self._settings.recent_posts_memory_limit
        )
        angles = list(PostAngle)
        random.shuffle(angles)

        created: list[ScheduledPostRecord] = []
        mix_lang_toggle = len(recent_texts)

        for idx, slot_utc in enumerate(slots):
            draft: TopicDraft | None = None
            if fresh_drafts:
                topic, draft = fresh_drafts.pop(0)
            else:
                topic = self._pick_next_topic(categories, usage_counts)

            angle = angles[idx % len(angles)]
            if draft is not None and draft.is_ready and draft.ready_parts:
                ready_kind = PostKind.THREAD if len(draft.ready_parts) > 1 else PostKind.SINGLE
                ready_lang = draft.ready_language or detect_text_language(draft.ready_parts[0])
                ready_angle = draft.ready_angle or angle.value
                record = self._storage.create_scheduled_post(
                    topic_slug=topic.slug,
                    source_type="ready",
                    source_ref=draft.relative_path,
                    source_hash=draft.content_hash,
                    source_text=draft.content,
                    kind=ready_kind,
                    angle=ready_angle,
                    language=ready_lang,
                    parts=draft.ready_parts,
                    scheduled_at=slot_utc,
                )
                created.append(record)
                usage_counts[topic.slug] = usage_counts.get(topic.slug, 0) + 1
                recent_texts.insert(0, " / ".join(draft.ready_parts))
            else:
                language = self._resolve_language(topic, draft, mix_lang_toggle)
                mix_lang_toggle += 1
                kind = self._pick_post_kind(angle, draft=draft)

                generated = await self._llm.generate_post(
                    topic=topic,
                    draft=draft,
                    kind=kind,
                    angle=angle,
                    language=language,
                    recent_posts=recent_texts,
                )

                record = self._storage.create_scheduled_post(
                    topic_slug=topic.slug,
                    source_type="draft" if draft is not None else "topic",
                    source_ref=draft.relative_path if draft is not None else topic.slug,
                    source_hash=draft.content_hash if draft is not None else None,
                    source_text=draft.content if draft is not None else None,
                    kind=generated.kind,
                    angle=generated.angle.value,
                    language=generated.language,
                    parts=generated.parts,
                    scheduled_at=slot_utc,
                )
                created.append(record)
                usage_counts[topic.slug] = usage_counts.get(topic.slug, 0) + 1
                recent_texts.insert(0, " / ".join(generated.parts))

            if draft is not None and archive_drafts:
                archived = archive_draft_file(draft)
                logger.info("Archived consumed draft %s -> %s", draft.relative_path, archived)

            logger.info(
                "Planned post #%d [%s | %s | %s] for %s",
                record.id,
                record.topic_slug,
                record.kind.value,
                record.source_type,
                slot_utc.astimezone(tz).strftime("%Y-%m-%d %H:%M"),
            )

        self.render_queue_preview()
        return created

    def find_next_available_slot(
        self,
        *,
        prefer_tomorrow: bool = False,
        now_utc: datetime | None = None,
        max_days_ahead: int = 14,
    ) -> datetime:
        """Find the earliest free posting slot starting today or tomorrow."""
        tz = self._settings.zoneinfo()
        now = now_utc or datetime.now(UTC)
        today_local = now.astimezone(tz).date()
        start_offset = 1 if prefer_tomorrow else 0

        active_posts = self._storage.list_scheduled_posts(
            statuses=_ACTIVE_DAY_STATUSES,
            limit=300,
        )

        for offset in range(start_offset, start_offset + max_days_ahead + 1):
            candidate_date = today_local + timedelta(days=offset)
            day_start_utc = datetime(
                candidate_date.year,
                candidate_date.month,
                candidate_date.day,
                0,
                0,
                tzinfo=tz,
            ).astimezone(UTC)
            day_end_utc = (
                datetime(
                    candidate_date.year,
                    candidate_date.month,
                    candidate_date.day,
                    0,
                    0,
                    tzinfo=tz,
                )
                + timedelta(days=1)
            ).astimezone(UTC)

            existing_day = [
                rec for rec in active_posts if day_start_utc <= rec.scheduled_at < day_end_utc
            ]
            if len(existing_day) >= self._settings.max_posts_per_day:
                continue

            slots = compute_schedule_slots(
                target_date=candidate_date,
                count=1,
                settings=self._settings,
                existing_times_utc=[r.scheduled_at for r in existing_day],
                now_utc=now,
            )
            if slots:
                return slots[0]

        msg = f"No free posting slots available in the next {max_days_ahead} days"
        raise ValueError(msg)

    def schedule_single_post(
        self,
        *,
        parts: list[str],
        source_type: str,
        source_ref: str,
        source_text: str,
        topic_slug: str = "telegram_inbox",
        angle: str = PostAngle.SHORT_INSIGHT.value,
        language: str | None = None,
        prefer_tomorrow: bool = False,
        scheduled_at_override: datetime | None = None,
    ) -> ScheduledPostRecord:
        """Normalize and schedule a single post or thread into the next available slot."""
        normalized_parts = [
            truncate_for_threads(sanitize_reply_text(part)) for part in parts[:3]
        ]
        normalized_parts = [part for part in normalized_parts if part]
        if not normalized_parts:
            raise ValueError("Post text is empty after normalization")

        scheduled_at = scheduled_at_override or self.find_next_available_slot(
            prefer_tomorrow=prefer_tomorrow
        )
        kind = PostKind.THREAD if len(normalized_parts) > 1 else PostKind.SINGLE
        resolved_lang = (
            language
            if language in {"ru", "en"}
            else detect_text_language(normalized_parts[0])
        )
        record = self._storage.create_scheduled_post(
            topic_slug=topic_slug,
            source_type=source_type,
            source_ref=source_ref,
            source_hash=None,
            source_text=source_text,
            kind=kind,
            angle=angle,
            language=resolved_lang,
            parts=normalized_parts,
            scheduled_at=scheduled_at,
        )
        self.render_queue_preview()
        return record

    async def rewrite_inbox_text(
        self,
        *,
        raw_text: str,
        topic_slug: str = "telegram_inbox",
        previous_angle: str | None = None,
        extra_hint: str | None = None,
    ) -> GeneratedPost:
        """Polish a raw Telegram draft into a Threads-ready post or mini-thread via LLM."""
        cleaned = raw_text.strip()
        if not cleaned:
            raise ValueError("Draft text is empty")

        categories = {c.slug: c for c in load_topics(self._settings.content_dir)}
        topic = categories.get(
            topic_slug,
            TopicCategory(
                slug=topic_slug,
                name="Заметки автора (@nordeveloper)",
                description=(
                    "Личные мысли, наблюдения, кейсы и вопросы автора про разработку, "
                    "CRM, сайты, ИИ-автоматизацию и цифровые продукты."
                ),
            ),
        )
        draft = TopicDraft(
            topic_slug=topic.slug,
            file_path=self._settings.content_dir / f"{topic.slug}.txt",
            relative_path="telegram_inbox",
            title="telegram_draft",
            content=cleaned,
            content_hash="",
        )
        candidates = [a for a in PostAngle if a.value != previous_angle]
        angle = random.choice(candidates) if candidates else PostAngle.SHORT_INSIGHT
        language = detect_text_language(cleaned)
        kind = (
            PostKind.THREAD
            if ("---PART---" in cleaned or len(cleaned) > 380)
            else PostKind.SINGLE
        )
        recent_texts = self._storage.list_recent_post_texts(
            limit=self._settings.recent_posts_memory_limit
        )
        return await self._llm.generate_post(
            topic=topic,
            draft=draft,
            kind=kind,
            angle=angle,
            language=language,
            recent_posts=recent_texts,
            extra_hint=extra_hint,
        )

    async def regenerate_post(
        self,
        post_id: int,
        *,
        extra_hint: str | None = None,
    ) -> ScheduledPostRecord:
        """Regenerate content of an existing QUEUED or FAILED scheduled post."""
        existing = self._storage.get_scheduled_post(post_id)
        if existing is None:
            raise ValueError(f"Scheduled post #{post_id} not found")
        if existing.status not in {ScheduledPostStatus.QUEUED, ScheduledPostStatus.FAILED}:
            raise ValueError(
                f"Cannot regenerate post #{post_id} in status '{existing.status.value}'"
            )

        categories = {c.slug: c for c in load_topics(self._settings.content_dir)}
        topic = categories.get(
            existing.topic_slug,
            TopicCategory(slug=existing.topic_slug, name=existing.topic_slug),
        )
        recovered_draft = self._recover_draft(existing)
        recent_texts = self._storage.list_recent_post_texts(
            limit=self._settings.recent_posts_memory_limit
        )
        other_angles = [a for a in PostAngle if a.value != existing.angle]
        new_angle = random.choice(other_angles) if other_angles else PostAngle.ENGAGING_QUESTION
        target_kind = (
            PostKind.SINGLE
            if recovered_draft is not None and len(recovered_draft.content) < 350
            else existing.kind
        )

        generated = await self._llm.generate_post(
            topic=topic,
            draft=recovered_draft,
            kind=target_kind,
            angle=new_angle,
            language=existing.language,
            recent_posts=recent_texts,
            extra_hint=extra_hint,
        )
        updated = self._storage.update_scheduled_post_content(
            post_id,
            kind=generated.kind,
            angle=generated.angle.value,
            language=generated.language,
            parts=generated.parts,
        )
        if updated is None:
            raise ValueError(f"Failed to update scheduled post #{post_id}")
        self.render_queue_preview()
        return updated

    def _recover_draft(self, record: ScheduledPostRecord) -> TopicDraft | None:
        if record.source_type not in {"draft", "ready", "telegram_ready", "telegram_ai"}:
            return None
        text = record.source_text
        candidate_path: Path | None = None
        if not text and record.source_ref:
            direct = self._settings.content_dir / record.source_ref
            archived = direct.parent / "_used" / direct.name
            for path in (direct, archived):
                if path.exists():
                    text = path.read_text(encoding="utf-8").strip()
                    candidate_path = path
                    break
        if not text:
            return None
        return TopicDraft(
            topic_slug=record.topic_slug,
            file_path=candidate_path or (self._settings.content_dir / (record.source_ref or "")),
            relative_path=record.source_ref or record.topic_slug,
            title=record.source_ref or "draft",
            content=text,
            content_hash=record.source_hash or "",
        )

    def render_queue_preview(self) -> Path:
        """Write a human-readable Markdown preview of upcoming scheduled posts."""
        tz = self._settings.zoneinfo()
        queued = self._storage.list_scheduled_posts(
            statuses=[
                ScheduledPostStatus.QUEUED,
                ScheduledPostStatus.PUBLISHING,
                ScheduledPostStatus.FAILED,
            ],
            limit=50,
        )
        lines: list[str] = [
            f"# Threads Posting Queue ({self._settings.timezone})",
            "",
            f"Updated: {datetime.now(UTC).astimezone(tz).strftime('%Y-%m-%d %H:%M:%S %Z')}",
            f"Pending items: {len(queued)}",
            "",
            "Commands: `uv run threads-bot queue-regen <ID>` | "
            "`uv run threads-bot queue-cancel <ID>` | "
            "`uv run threads-bot publish-due --live`",
            "",
        ]
        if not queued:
            lines.append("_Queue is empty. Run `uv run threads-bot plan-day` to generate posts._")
        else:
            for item in queued:
                local_dt = item.scheduled_at.astimezone(tz).strftime("%Y-%m-%d %H:%M")
                lines.append(
                    f"## #{item.id} | {local_dt} | `{item.topic_slug}` | "
                    f"`{item.kind.value}` | `{item.language}` | `{item.status.value}`"
                )
                lines.append(f"- Source: `{item.source_type}` (`{item.source_ref or '-'}`)")
                lines.append(f"- Angle: `{item.angle}`")
                if item.error_message:
                    lines.append(f"- Error: `{item.error_message}`")
                lines.append("")
                for part_idx, part in enumerate(item.parts, start=1):
                    if len(item.parts) > 1:
                        lines.append(f"**Part {part_idx}/{len(item.parts)}:**")
                    lines.append(part)
                    lines.append("")
                lines.append("---")
                lines.append("")

        preview_path = self._settings.queue_preview_path
        preview_path.parent.mkdir(parents=True, exist_ok=True)
        preview_path.write_text("\n".join(lines), encoding="utf-8")
        return preview_path

    def _pick_next_topic(
        self,
        categories: list[TopicCategory],
        usage_counts: dict[str, int],
    ) -> TopicCategory:
        """Select the least-saturated topic weighted by `topic.weight`."""
        scored = sorted(
            categories,
            key=lambda c: (usage_counts.get(c.slug, 0) / c.weight, random.random()),
        )
        return scored[0]

    def _pick_post_kind(self, angle: PostAngle, *, draft: TopicDraft | None = None) -> PostKind:
        # Keep short raw drafts punchy as a single post instead of padding into a thread.
        if draft is not None and len(draft.content) < 350 and self._settings.thread_chain_ratio < 1:
            return PostKind.SINGLE
        if angle == PostAngle.MINI_GUIDE and self._settings.thread_chain_ratio > 0:
            return PostKind.THREAD
        if random.random() < self._settings.thread_chain_ratio:
            return PostKind.THREAD
        return PostKind.SINGLE

    @staticmethod
    def _resolve_language(topic: TopicCategory, draft: TopicDraft | None, toggle: int) -> str:
        if draft is not None:
            return detect_text_language(draft.content)
        if topic.language in {"ru", "en"}:
            return topic.language
        # Mix mode alternates RU (majority) and EN naturally.
        return "en" if toggle % 3 == 2 else "ru"
