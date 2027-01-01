from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from threads_bot.models import (
    PostKind,
    ProcessedReplyRecord,
    ReplyStatus,
    ScheduledPostRecord,
    ScheduledPostStatus,
    StoredToken,
    TelegramDraftRecord,
    TelegramDraftStatus,
)

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS auth_tokens (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    access_token TEXT NOT NULL,
    obtained_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    refreshed_at TEXT
);

CREATE TABLE IF NOT EXISTS processed_replies (
    reply_id TEXT PRIMARY KEY,
    root_post_id TEXT NOT NULL,
    parent_id TEXT,
    author_username TEXT,
    incoming_text TEXT NOT NULL,
    status TEXT NOT NULL,
    container_id TEXT,
    published_reply_id TEXT,
    reply_text TEXT,
    error_message TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_processed_replies_status
    ON processed_replies(status);
CREATE INDEX IF NOT EXISTS idx_processed_replies_root_post
    ON processed_replies(root_post_id);

CREATE TABLE IF NOT EXISTS scheduled_posts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic_slug TEXT NOT NULL,
    source_type TEXT NOT NULL,
    source_ref TEXT,
    source_hash TEXT,
    source_text TEXT,
    kind TEXT NOT NULL,
    angle TEXT NOT NULL,
    language TEXT NOT NULL,
    parts_json TEXT NOT NULL,
    status TEXT NOT NULL,
    scheduled_at TEXT NOT NULL,
    pending_container_id TEXT,
    pending_part_index INTEGER,
    published_part_ids_json TEXT NOT NULL DEFAULT '[]',
    error_message TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    published_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_scheduled_posts_status_time
    ON scheduled_posts(status, scheduled_at);
CREATE INDEX IF NOT EXISTS idx_scheduled_posts_source_hash
    ON scheduled_posts(source_hash);

CREATE TABLE IF NOT EXISTS bot_kv_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS telegram_inbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id INTEGER NOT NULL,
    source_message_id INTEGER NOT NULL,
    preview_message_id INTEGER,
    raw_text TEXT NOT NULL,
    parts_json TEXT NOT NULL,
    topic_slug TEXT NOT NULL DEFAULT 'telegram_inbox',
    angle TEXT NOT NULL DEFAULT 'short_insight',
    language TEXT NOT NULL DEFAULT 'ru',
    mode TEXT NOT NULL DEFAULT 'raw',
    status TEXT NOT NULL DEFAULT 'pending',
    scheduled_post_id INTEGER,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_telegram_inbox_status
    ON telegram_inbox(status, id);
"""


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _to_iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat()


def _from_iso(value: str | None) -> datetime | None:
    if value is None:
        return None
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


class Storage:
    """SQLite state store with WAL mode and atomic state transitions."""

    def __init__(self, db_path: Path) -> None:
        self._db_path = db_path
        self._db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self._db_path, timeout=10.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        conn.execute("PRAGMA foreign_keys=ON;")
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(_SCHEMA_SQL)
            cols = {
                str(row["name"])
                for row in conn.execute("PRAGMA table_info(scheduled_posts)").fetchall()
            }
            if "source_text" not in cols:
                conn.execute("ALTER TABLE scheduled_posts ADD COLUMN source_text TEXT")

    # ------------------------------------------------------------------
    # Auth tokens
    # ------------------------------------------------------------------

    def get_token(self) -> StoredToken | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT access_token, obtained_at, expires_at, refreshed_at "
                "FROM auth_tokens WHERE id = 1"
            ).fetchone()
            if row is None:
                return None
            obtained = _from_iso(str(row["obtained_at"]))
            expires = _from_iso(str(row["expires_at"]))
            assert obtained is not None
            assert expires is not None
            return StoredToken(
                access_token=str(row["access_token"]),
                obtained_at=obtained,
                expires_at=expires,
                refreshed_at=_from_iso(
                    str(row["refreshed_at"]) if row["refreshed_at"] is not None else None
                ),
            )

    def save_token(
        self,
        access_token: str,
        expires_at: datetime,
        *,
        obtained_at: datetime | None = None,
        refreshed_at: datetime | None = None,
    ) -> StoredToken:
        now = _utc_now()
        actual_obtained = obtained_at or now
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO auth_tokens (id, access_token, obtained_at, expires_at, refreshed_at)
                VALUES (1, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    access_token = excluded.access_token,
                    obtained_at = excluded.obtained_at,
                    expires_at = excluded.expires_at,
                    refreshed_at = excluded.refreshed_at
                """,
                (
                    access_token,
                    _to_iso(actual_obtained),
                    _to_iso(expires_at),
                    _to_iso(refreshed_at),
                ),
            )
        return StoredToken(
            access_token=access_token,
            obtained_at=actual_obtained,
            expires_at=expires_at,
            refreshed_at=refreshed_at,
        )

    # ------------------------------------------------------------------
    # Auto-reply state machine
    # ------------------------------------------------------------------

    def get_reply(self, reply_id: str) -> ProcessedReplyRecord | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM processed_replies WHERE reply_id = ?",
                (reply_id,),
            ).fetchone()
            if row is None:
                return None
            return self._row_to_reply(row)

    def claim_reply_for_processing(
        self,
        *,
        reply_id: str,
        root_post_id: str,
        parent_id: str | None,
        author_username: str | None,
        incoming_text: str,
        max_attempts: int,
    ) -> bool:
        """Atomically claim a reply for processing (or retry if previously failed)."""
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT status, attempts FROM processed_replies WHERE reply_id = ?",
                (reply_id,),
            ).fetchone()

            if row is None:
                conn.execute(
                    """
                    INSERT INTO processed_replies (
                        reply_id, root_post_id, parent_id, author_username,
                        incoming_text, status, attempts, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?)
                    """,
                    (
                        reply_id,
                        root_post_id,
                        parent_id,
                        author_username,
                        incoming_text,
                        ReplyStatus.PENDING.value,
                        now_iso,
                        now_iso,
                    ),
                )
                return True

            status = ReplyStatus(str(row["status"]))
            attempts = int(row["attempts"])
            if status == ReplyStatus.FAILED and attempts < max_attempts:
                conn.execute(
                    """
                    UPDATE processed_replies
                    SET status = ?, attempts = ?, error_message = NULL, updated_at = ?
                    WHERE reply_id = ?
                    """,
                    (ReplyStatus.PENDING.value, attempts + 1, now_iso, reply_id),
                )
                return True

            return False

    def mark_skipped(
        self,
        *,
        reply_id: str,
        root_post_id: str,
        parent_id: str | None,
        author_username: str | None,
        incoming_text: str,
        reason: str,
    ) -> None:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO processed_replies (
                    reply_id, root_post_id, parent_id, author_username,
                    incoming_text, status, error_message, attempts, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
                ON CONFLICT(reply_id) DO UPDATE SET
                    status = excluded.status,
                    error_message = excluded.error_message,
                    updated_at = excluded.updated_at
                """,
                (
                    reply_id,
                    root_post_id,
                    parent_id,
                    author_username,
                    incoming_text,
                    ReplyStatus.SKIPPED.value,
                    reason,
                    now_iso,
                    now_iso,
                ),
            )

    def mark_container_created(
        self,
        reply_id: str,
        *,
        container_id: str,
        reply_text: str,
    ) -> None:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE processed_replies
                SET status = ?, container_id = ?, reply_text = ?,
                    error_message = NULL, updated_at = ?
                WHERE reply_id = ?
                """,
                (
                    ReplyStatus.CONTAINER_CREATED.value,
                    container_id,
                    reply_text,
                    now_iso,
                    reply_id,
                ),
            )

    def mark_published(
        self,
        reply_id: str,
        *,
        published_reply_id: str | None,
        reply_text: str | None = None,
    ) -> None:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            if reply_text is not None:
                conn.execute(
                    """
                    UPDATE processed_replies
                    SET status = ?, published_reply_id = ?, reply_text = ?,
                        error_message = NULL, updated_at = ?
                    WHERE reply_id = ?
                    """,
                    (
                        ReplyStatus.PUBLISHED.value,
                        published_reply_id,
                        reply_text,
                        now_iso,
                        reply_id,
                    ),
                )
            else:
                conn.execute(
                    """
                    UPDATE processed_replies
                    SET status = ?, published_reply_id = ?,
                        error_message = NULL, updated_at = ?
                    WHERE reply_id = ?
                    """,
                    (
                        ReplyStatus.PUBLISHED.value,
                        published_reply_id,
                        now_iso,
                        reply_id,
                    ),
                )

    def mark_failed(self, reply_id: str, *, error_message: str) -> None:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE processed_replies
                SET status = ?, error_message = ?, updated_at = ?
                WHERE reply_id = ?
                """,
                (ReplyStatus.FAILED.value, error_message[:1000], now_iso, reply_id),
            )

    def list_by_status(self, status: ReplyStatus) -> list[ProcessedReplyRecord]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM processed_replies WHERE status = ? ORDER BY created_at ASC",
                (status.value,),
            ).fetchall()
            return [self._row_to_reply(row) for row in rows]

    # ------------------------------------------------------------------
    # Scheduled posts queue (auto-posting)
    # ------------------------------------------------------------------

    def is_draft_used(self, content_hash: str) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT 1 FROM scheduled_posts
                WHERE source_hash = ? AND status != ?
                LIMIT 1
                """,
                (content_hash, ScheduledPostStatus.CANCELLED.value),
            ).fetchone()
            return row is not None

    def create_scheduled_post(
        self,
        *,
        topic_slug: str,
        source_type: str,
        source_ref: str | None,
        source_hash: str | None,
        source_text: str | None = None,
        kind: PostKind,
        angle: str,
        language: str,
        parts: list[str],
        scheduled_at: datetime,
    ) -> ScheduledPostRecord:
        now_iso = _to_iso(_utc_now())
        sched_iso = _to_iso(scheduled_at)
        parts_json = json.dumps(parts, ensure_ascii=False)
        with self._connect() as conn:
            cursor = conn.execute(
                """
                INSERT INTO scheduled_posts (
                    topic_slug, source_type, source_ref, source_hash, source_text,
                    kind, angle, language, parts_json, status,
                    scheduled_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    topic_slug,
                    source_type,
                    source_ref,
                    source_hash,
                    source_text,
                    kind.value,
                    angle,
                    language,
                    parts_json,
                    ScheduledPostStatus.QUEUED.value,
                    sched_iso,
                    now_iso,
                    now_iso,
                ),
            )
            new_id = cursor.lastrowid
            assert new_id is not None
            row = conn.execute("SELECT * FROM scheduled_posts WHERE id = ?", (new_id,)).fetchone()
            assert row is not None
            return self._row_to_scheduled_post(row)

    def get_scheduled_post(self, post_id: int) -> ScheduledPostRecord | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM scheduled_posts WHERE id = ?", (post_id,)).fetchone()
            return self._row_to_scheduled_post(row) if row is not None else None

    def list_scheduled_posts(
        self,
        *,
        statuses: list[ScheduledPostStatus] | None = None,
        limit: int = 50,
    ) -> list[ScheduledPostRecord]:
        with self._connect() as conn:
            if statuses:
                placeholders = ",".join("?" for _ in statuses)
                rows = conn.execute(
                    f"""
                    SELECT * FROM scheduled_posts
                    WHERE status IN ({placeholders})
                    ORDER BY scheduled_at ASC, id ASC
                    LIMIT ?
                    """,
                    (*[s.value for s in statuses], limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM scheduled_posts ORDER BY scheduled_at DESC, id DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            return [self._row_to_scheduled_post(row) for row in rows]

    def list_recent_post_texts(self, *, limit: int = 40) -> list[str]:
        """Return recent non-cancelled post summaries to prevent LLM repetition."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT parts_json FROM scheduled_posts
                WHERE status != ?
                ORDER BY created_at DESC
                LIMIT ?
                """,
                (ScheduledPostStatus.CANCELLED.value, limit),
            ).fetchall()
        texts: list[str] = []
        for row in rows:
            parts = json.loads(str(row["parts_json"]))
            if isinstance(parts, list) and parts:
                joined = " / ".join(str(p) for p in parts)
                texts.append(joined)
        return texts

    def count_posts_in_window(
        self,
        *,
        start_utc: datetime,
        end_utc: datetime,
        statuses: list[ScheduledPostStatus],
    ) -> int:
        placeholders = ",".join("?" for _ in statuses)
        with self._connect() as conn:
            row = conn.execute(
                f"""
                SELECT COUNT(*) AS cnt FROM scheduled_posts
                WHERE status IN ({placeholders})
                  AND scheduled_at >= ? AND scheduled_at < ?
                """,
                (*[s.value for s in statuses], _to_iso(start_utc), _to_iso(end_utc)),
            ).fetchone()
            return int(row["cnt"]) if row is not None else 0

    def get_last_published_post_at(self) -> datetime | None:
        """Return UTC timestamp of the most recently published scheduled post, if any."""
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT MAX(published_at) AS last_pub
                FROM scheduled_posts
                WHERE status = ? AND published_at IS NOT NULL
                """,
                (ScheduledPostStatus.PUBLISHED.value,),
            ).fetchone()
            if row is None or row["last_pub"] is None:
                return None
            return _from_iso(str(row["last_pub"]))

    def list_due_posts(
        self,
        *,
        now_utc: datetime,
        max_attempts: int,
    ) -> list[ScheduledPostRecord]:
        """Return queued, in-progress (crash recovery), or retryable failed posts due now."""
        now_iso = _to_iso(now_utc)
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT * FROM scheduled_posts
                WHERE (
                    status = ?
                    OR (status = ? AND scheduled_at <= ?)
                    OR (status = ? AND scheduled_at <= ? AND attempts < ?)
                )
                ORDER BY scheduled_at ASC, id ASC
                """,
                (
                    ScheduledPostStatus.PUBLISHING.value,
                    ScheduledPostStatus.QUEUED.value,
                    now_iso,
                    ScheduledPostStatus.FAILED.value,
                    now_iso,
                    max_attempts,
                ),
            ).fetchall()
            return [self._row_to_scheduled_post(row) for row in rows]

    def claim_scheduled_post(
        self,
        post_id: int,
        *,
        max_attempts: int,
    ) -> ScheduledPostRecord | None:
        """Atomically transition a queued/failed/publishing post into PUBLISHING."""
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute("SELECT * FROM scheduled_posts WHERE id = ?", (post_id,)).fetchone()
            if row is None:
                return None
            status = ScheduledPostStatus(str(row["status"]))
            attempts = int(row["attempts"])
            if status == ScheduledPostStatus.PUBLISHING:
                # Crash recovery of an already-claimed post.
                return self._row_to_scheduled_post(row)
            if status == ScheduledPostStatus.QUEUED or (
                status == ScheduledPostStatus.FAILED and attempts < max_attempts
            ):
                conn.execute(
                    """
                    UPDATE scheduled_posts
                    SET status = ?, attempts = ?, error_message = NULL, updated_at = ?
                    WHERE id = ?
                    """,
                    (ScheduledPostStatus.PUBLISHING.value, attempts + 1, now_iso, post_id),
                )
                updated = conn.execute(
                    "SELECT * FROM scheduled_posts WHERE id = ?", (post_id,)
                ).fetchone()
                assert updated is not None
                return self._row_to_scheduled_post(updated)
            return None

    def save_scheduled_post_container(
        self,
        post_id: int,
        *,
        container_id: str,
        part_index: int,
    ) -> None:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE scheduled_posts
                SET pending_container_id = ?, pending_part_index = ?, updated_at = ?
                WHERE id = ?
                """,
                (container_id, part_index, now_iso, post_id),
            )

    def save_scheduled_post_part_published(
        self,
        post_id: int,
        *,
        published_part_ids: list[str],
    ) -> None:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE scheduled_posts
                SET pending_container_id = NULL,
                    pending_part_index = NULL,
                    published_part_ids_json = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (json.dumps(published_part_ids), now_iso, post_id),
            )

    def mark_scheduled_post_published(
        self,
        post_id: int,
        *,
        published_part_ids: list[str],
    ) -> None:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE scheduled_posts
                SET status = ?,
                    pending_container_id = NULL,
                    pending_part_index = NULL,
                    published_part_ids_json = ?,
                    error_message = NULL,
                    published_at = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    ScheduledPostStatus.PUBLISHED.value,
                    json.dumps(published_part_ids),
                    now_iso,
                    now_iso,
                    post_id,
                ),
            )

    def mark_scheduled_post_failed(self, post_id: int, *, error_message: str) -> None:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE scheduled_posts
                SET status = ?, error_message = ?, updated_at = ?
                WHERE id = ?
                """,
                (ScheduledPostStatus.FAILED.value, error_message[:1000], now_iso, post_id),
            )

    def update_scheduled_post_content(
        self,
        post_id: int,
        *,
        kind: PostKind,
        angle: str,
        language: str,
        parts: list[str],
    ) -> ScheduledPostRecord | None:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE scheduled_posts
                SET kind = ?, angle = ?, language = ?, parts_json = ?,
                    status = ?, error_message = NULL, updated_at = ?
                WHERE id = ? AND status IN (?, ?)
                """,
                (
                    kind.value,
                    angle,
                    language,
                    json.dumps(parts, ensure_ascii=False),
                    ScheduledPostStatus.QUEUED.value,
                    now_iso,
                    post_id,
                    ScheduledPostStatus.QUEUED.value,
                    ScheduledPostStatus.FAILED.value,
                ),
            )
            row = conn.execute("SELECT * FROM scheduled_posts WHERE id = ?", (post_id,)).fetchone()
            return self._row_to_scheduled_post(row) if row is not None else None

    def cancel_scheduled_post(self, post_id: int) -> bool:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE scheduled_posts
                SET status = ?, updated_at = ?
                WHERE id = ? AND status IN (?, ?)
                """,
                (
                    ScheduledPostStatus.CANCELLED.value,
                    now_iso,
                    post_id,
                    ScheduledPostStatus.QUEUED.value,
                    ScheduledPostStatus.FAILED.value,
                ),
            )
            return cursor.rowcount > 0

    def topic_usage_counts(self, *, limit_recent: int = 50) -> dict[str, int]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT topic_slug, COUNT(*) AS cnt FROM (
                    SELECT topic_slug FROM scheduled_posts
                    WHERE status != ?
                    ORDER BY created_at DESC
                    LIMIT ?
                ) GROUP BY topic_slug
                """,
                (ScheduledPostStatus.CANCELLED.value, limit_recent),
            ).fetchall()
            return {str(row["topic_slug"]): int(row["cnt"]) for row in rows}

    # ------------------------------------------------------------------
    # Key-value state & Telegram inbox
    # ------------------------------------------------------------------

    def get_kv(self, key: str) -> str | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT value FROM bot_kv_state WHERE key = ?",
                (key,),
            ).fetchone()
            return str(row["value"]) if row is not None else None

    def set_kv(self, key: str, value: str) -> None:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO bot_kv_state (key, value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value = excluded.value,
                    updated_at = excluded.updated_at
                """,
                (key, value, now_iso),
            )

    def create_telegram_draft(
        self,
        *,
        chat_id: int,
        source_message_id: int,
        raw_text: str,
        parts: list[str],
        language: str,
        topic_slug: str = "telegram_inbox",
        angle: str = "short_insight",
    ) -> TelegramDraftRecord:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            cursor = conn.execute(
                """
                INSERT INTO telegram_inbox (
                    chat_id, source_message_id, preview_message_id, raw_text, parts_json,
                    topic_slug, angle, language, mode, status, scheduled_post_id,
                    created_at, updated_at
                )
                VALUES (?, ?, NULL, ?, ?, ?, ?, ?, 'raw', ?, NULL, ?, ?)
                """,
                (
                    chat_id,
                    source_message_id,
                    raw_text,
                    json.dumps(parts, ensure_ascii=False),
                    topic_slug,
                    angle,
                    language,
                    TelegramDraftStatus.PENDING.value,
                    now_iso,
                    now_iso,
                ),
            )
            draft_id = int(cursor.lastrowid or 0)
            row = conn.execute(
                "SELECT * FROM telegram_inbox WHERE id = ?",
                (draft_id,),
            ).fetchone()
            assert row is not None
            return self._row_to_telegram_draft(row)

    def get_telegram_draft(self, draft_id: int) -> TelegramDraftRecord | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM telegram_inbox WHERE id = ?",
                (draft_id,),
            ).fetchone()
            return self._row_to_telegram_draft(row) if row is not None else None

    def set_telegram_draft_preview_message(
        self,
        draft_id: int,
        *,
        preview_message_id: int,
    ) -> None:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE telegram_inbox
                SET preview_message_id = ?, updated_at = ?
                WHERE id = ?
                """,
                (preview_message_id, now_iso, draft_id),
            )

    def update_telegram_draft_ai_preview(
        self,
        draft_id: int,
        *,
        parts: list[str],
        angle: str,
        language: str,
    ) -> TelegramDraftRecord | None:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE telegram_inbox
                SET parts_json = ?, angle = ?, language = ?, mode = 'ai', updated_at = ?
                WHERE id = ? AND status = ?
                """,
                (
                    json.dumps(parts, ensure_ascii=False),
                    angle,
                    language,
                    now_iso,
                    draft_id,
                    TelegramDraftStatus.PENDING.value,
                ),
            )
            row = conn.execute(
                "SELECT * FROM telegram_inbox WHERE id = ?",
                (draft_id,),
            ).fetchone()
            return self._row_to_telegram_draft(row) if row is not None else None

    def mark_telegram_draft_committed(
        self,
        draft_id: int,
        *,
        scheduled_post_id: int,
    ) -> bool:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE telegram_inbox
                SET status = ?, scheduled_post_id = ?, updated_at = ?
                WHERE id = ? AND status = ?
                """,
                (
                    TelegramDraftStatus.COMMITTED.value,
                    scheduled_post_id,
                    now_iso,
                    draft_id,
                    TelegramDraftStatus.PENDING.value,
                ),
            )
            return cursor.rowcount > 0

    def mark_telegram_draft_cancelled(self, draft_id: int) -> bool:
        now_iso = _to_iso(_utc_now())
        with self._connect() as conn:
            cursor = conn.execute(
                """
                UPDATE telegram_inbox
                SET status = ?, updated_at = ?
                WHERE id = ? AND status = ?
                """,
                (
                    TelegramDraftStatus.CANCELLED.value,
                    now_iso,
                    draft_id,
                    TelegramDraftStatus.PENDING.value,
                ),
            )
            return cursor.rowcount > 0

    # ------------------------------------------------------------------
    # Row mappers
    # ------------------------------------------------------------------

    def _row_to_reply(self, row: sqlite3.Row) -> ProcessedReplyRecord:
        created = _from_iso(str(row["created_at"]))
        updated = _from_iso(str(row["updated_at"]))
        assert created is not None
        assert updated is not None
        return ProcessedReplyRecord(
            reply_id=str(row["reply_id"]),
            root_post_id=str(row["root_post_id"]),
            parent_id=str(row["parent_id"]) if row["parent_id"] is not None else None,
            author_username=(
                str(row["author_username"]) if row["author_username"] is not None else None
            ),
            incoming_text=str(row["incoming_text"]),
            status=ReplyStatus(str(row["status"])),
            container_id=str(row["container_id"]) if row["container_id"] is not None else None,
            published_reply_id=(
                str(row["published_reply_id"]) if row["published_reply_id"] is not None else None
            ),
            reply_text=str(row["reply_text"]) if row["reply_text"] is not None else None,
            error_message=str(row["error_message"]) if row["error_message"] is not None else None,
            attempts=int(row["attempts"]),
            created_at=created,
            updated_at=updated,
        )

    def _row_to_scheduled_post(self, row: sqlite3.Row) -> ScheduledPostRecord:
        scheduled = _from_iso(str(row["scheduled_at"]))
        created = _from_iso(str(row["created_at"]))
        updated = _from_iso(str(row["updated_at"]))
        assert scheduled is not None
        assert created is not None
        assert updated is not None
        raw_parts = json.loads(str(row["parts_json"]))
        raw_pub_ids = json.loads(str(row["published_part_ids_json"]))
        return ScheduledPostRecord(
            id=int(row["id"]),
            topic_slug=str(row["topic_slug"]),
            source_type=str(row["source_type"]),
            source_ref=str(row["source_ref"]) if row["source_ref"] is not None else None,
            source_hash=str(row["source_hash"]) if row["source_hash"] is not None else None,
            source_text=str(row["source_text"]) if row["source_text"] is not None else None,
            kind=PostKind(str(row["kind"])),
            angle=str(row["angle"]),
            language=str(row["language"]),
            parts=[str(p) for p in raw_parts],
            status=ScheduledPostStatus(str(row["status"])),
            scheduled_at=scheduled,
            pending_container_id=(
                str(row["pending_container_id"])
                if row["pending_container_id"] is not None
                else None
            ),
            pending_part_index=(
                int(row["pending_part_index"]) if row["pending_part_index"] is not None else None
            ),
            published_part_ids=[str(pid) for pid in raw_pub_ids],
            error_message=str(row["error_message"]) if row["error_message"] is not None else None,
            attempts=int(row["attempts"]),
            created_at=created,
            updated_at=updated,
            published_at=_from_iso(
                str(row["published_at"]) if row["published_at"] is not None else None
            ),
        )

    def _row_to_telegram_draft(self, row: sqlite3.Row) -> TelegramDraftRecord:
        created = _from_iso(str(row["created_at"]))
        updated = _from_iso(str(row["updated_at"]))
        assert created is not None
        assert updated is not None
        raw_parts = json.loads(str(row["parts_json"]))
        return TelegramDraftRecord(
            id=int(row["id"]),
            chat_id=int(row["chat_id"]),
            source_message_id=int(row["source_message_id"]),
            preview_message_id=(
                int(row["preview_message_id"]) if row["preview_message_id"] is not None else None
            ),
            raw_text=str(row["raw_text"]),
            parts=[str(p) for p in raw_parts],
            topic_slug=str(row["topic_slug"]),
            angle=str(row["angle"]),
            language=str(row["language"]),
            mode=str(row["mode"]),
            status=TelegramDraftStatus(str(row["status"])),
            scheduled_post_id=(
                int(row["scheduled_post_id"]) if row["scheduled_post_id"] is not None else None
            ),
            created_at=created,
            updated_at=updated,
        )
