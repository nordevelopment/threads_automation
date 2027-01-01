from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field


class ReplyStatus(StrEnum):
    PENDING = "pending"
    CONTAINER_CREATED = "container_created"
    PUBLISHED = "published"
    SKIPPED = "skipped"
    FAILED = "failed"


class ScheduledPostStatus(StrEnum):
    QUEUED = "queued"
    PUBLISHING = "publishing"
    PUBLISHED = "published"
    CANCELLED = "cancelled"
    FAILED = "failed"


class TelegramDraftStatus(StrEnum):
    PENDING = "pending"
    COMMITTED = "committed"
    CANCELLED = "cancelled"


class PostKind(StrEnum):
    SINGLE = "single"
    THREAD = "thread"


class PostAngle(StrEnum):
    SHORT_INSIGHT = "short_insight"
    ENGAGING_QUESTION = "engaging_question"
    CASE_OR_MISTAKE = "case_or_mistake"
    PRACTICAL_TIP = "practical_tip"
    OPINION_TAKE = "opinion_take"
    MINI_GUIDE = "mini_guide"


class ContainerStatus(StrEnum):
    IN_PROGRESS = "IN_PROGRESS"
    FINISHED = "FINISHED"
    PUBLISHED = "PUBLISHED"
    ERROR = "ERROR"
    EXPIRED = "EXPIRED"


class ThreadsIdRef(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str


class ThreadsProfile(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str
    username: str


class ThreadsPost(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str
    text: str = ""
    timestamp: datetime
    permalink: str | None = None
    media_type: str | None = None
    is_quote_post: bool = False


class ThreadsReply(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str
    text: str = ""
    username: str | None = None
    timestamp: datetime
    permalink: str | None = None
    replied_to: ThreadsIdRef | None = None
    root_post: ThreadsIdRef | None = None
    is_reply: bool = True
    is_reply_owned_by_me: bool = False
    hide_status: str | None = None
    has_replies: bool = False


class ThreadsPaging(BaseModel):
    model_config = ConfigDict(extra="ignore")

    next: str | None = None


class ThreadsListResponse[T](BaseModel):
    model_config = ConfigDict(extra="ignore")

    data: list[T] = Field(default_factory=list)
    paging: ThreadsPaging | None = None


class QuotaConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")

    quota_total: int = 1000
    quota_duration: int = 86400


class PublishingLimitItem(BaseModel):
    model_config = ConfigDict(extra="ignore")

    quota_usage: int = 0
    config: QuotaConfig | None = None
    reply_quota_usage: int = 0
    reply_config: QuotaConfig | None = None


class PublishingLimit(BaseModel):
    reply_quota_usage: int
    reply_quota_total: int
    post_quota_usage: int
    post_quota_total: int

    @property
    def reply_remaining(self) -> int:
        return max(0, self.reply_quota_total - self.reply_quota_usage)

    @property
    def post_remaining(self) -> int:
        return max(0, self.post_quota_total - self.post_quota_usage)


class ContainerStatusResponse(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str
    status: ContainerStatus
    error_message: str | None = None


class TokenExchangeResponse(BaseModel):
    model_config = ConfigDict(extra="ignore")

    access_token: str
    token_type: str = "bearer"
    expires_in: int = 5184000


class StoredToken(BaseModel):
    access_token: str
    obtained_at: datetime
    expires_at: datetime
    refreshed_at: datetime | None = None


class ProcessedReplyRecord(BaseModel):
    reply_id: str
    root_post_id: str
    parent_id: str | None
    author_username: str | None
    incoming_text: str
    status: ReplyStatus
    container_id: str | None = None
    published_reply_id: str | None = None
    reply_text: str | None = None
    error_message: str | None = None
    attempts: int = 0
    created_at: datetime
    updated_at: datetime


class ConversationTurn(BaseModel):
    author: str
    is_post_author: bool
    text: str


class ReplyDecision(BaseModel):
    should_reply: bool
    reply_text: str | None = None
    skip_reason: str | None = None


class TopicDraft(BaseModel):
    topic_slug: str
    file_path: Path
    relative_path: str
    title: str
    content: str
    content_hash: str
    is_ready: bool = False
    ready_parts: list[str] = Field(default_factory=list)
    ready_angle: str | None = None
    ready_language: str | None = None


class TopicCategory(BaseModel):
    slug: str
    name: str
    language: str = "mix"
    enabled: bool = True
    weight: int = Field(default=1, ge=1, le=10)
    description: str = ""
    drafts: list[TopicDraft] = Field(default_factory=list)


class GeneratedPost(BaseModel):
    kind: PostKind
    parts: list[str] = Field(min_length=1, max_length=3)
    angle: PostAngle
    language: str


class ScheduledPostRecord(BaseModel):
    id: int
    topic_slug: str
    source_type: str  # "draft" | "topic"
    source_ref: str | None = None
    source_hash: str | None = None
    source_text: str | None = None
    kind: PostKind
    angle: str
    language: str
    parts: list[str]
    status: ScheduledPostStatus
    scheduled_at: datetime
    pending_container_id: str | None = None
    pending_part_index: int | None = None
    published_part_ids: list[str] = Field(default_factory=list)
    error_message: str | None = None
    attempts: int = 0
    created_at: datetime
    updated_at: datetime
    published_at: datetime | None = None


class TelegramDraftRecord(BaseModel):
    id: int
    chat_id: int
    source_message_id: int
    preview_message_id: int | None = None
    raw_text: str
    parts: list[str]
    topic_slug: str = "telegram_inbox"
    angle: str = PostAngle.SHORT_INSIGHT.value
    language: str = "ru"
    mode: str = "raw"  # "raw" | "ai"
    status: TelegramDraftStatus = TelegramDraftStatus.PENDING
    scheduled_post_id: int | None = None
    created_at: datetime
    updated_at: datetime
