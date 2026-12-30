from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field


class ReplyStatus(StrEnum):
    PENDING = "pending"
    CONTAINER_CREATED = "container_created"
    PUBLISHED = "published"
    SKIPPED = "skipped"
    FAILED = "failed"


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
