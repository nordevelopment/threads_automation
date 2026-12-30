from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from threads_bot.models import ProcessedReplyRecord, ReplyStatus, StoredToken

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

    def get_reply(self, reply_id: str) -> ProcessedReplyRecord | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM processed_replies WHERE reply_id = ?",
                (reply_id,),
            ).fetchone()
            if row is None:
                return None
            return self._row_to_record(row)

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
        """Atomically claim a reply for processing (or retry if previously failed).

        Returns True when this caller owns the reply and should proceed,
        False if the reply is already claimed, published, skipped, or exhausted.
        """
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
            return [self._row_to_record(row) for row in rows]

    def _row_to_record(self, row: sqlite3.Row) -> ProcessedReplyRecord:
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
