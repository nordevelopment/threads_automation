from __future__ import annotations

from pathlib import Path
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables and `.env`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Threads API
    threads_app_secret: SecretStr | None = None
    threads_access_token: SecretStr | None = None
    threads_api_base_url: str = "https://graph.threads.com/v1.0"
    threads_auth_base_url: str = "https://graph.threads.com"

    # OpenRouter API
    openrouter_api_key: SecretStr | None = None
    openrouter_model: str = "google/gemini-2.5-flash"
    openrouter_base_url: str = "https://openrouter.ai/api/v1"
    openrouter_site_url: str = ""
    openrouter_app_name: str = "threads-automation"
    openrouter_temperature: float = Field(default=0.7, ge=0.0, le=2.0)
    openrouter_max_tokens: int = Field(default=220, ge=32, le=2000)
    openrouter_post_max_tokens: int = Field(default=900, ge=128, le=4000)
    openrouter_reasoning_effort: Literal[
        "", "off", "none", "minimal", "low", "medium", "high", "xhigh", "max"
    ] = ""

    # Feature toggles for daemon mode
    dry_run: bool = True
    enable_auto_reply: bool = True
    enable_auto_post: bool = True
    auto_plan_daily: bool = False

    # Auto-reply worker guardrails
    poll_interval_seconds: int = Field(default=180, ge=15)
    posts_lookback_limit: int = Field(default=15, ge=1, le=100)
    posts_max_age_days: int = Field(default=14, ge=1, le=365)
    ignore_replies_older_than_hours: int = Field(default=24, ge=0, le=8760)
    max_replies_per_cycle: int = Field(default=5, ge=1, le=100)
    max_bot_replies_per_branch: int = Field(default=2, ge=1, le=20)
    reply_min_delay_seconds: int = Field(default=15, ge=0)
    reply_max_delay_seconds: int = Field(default=40, ge=0)
    container_poll_interval_seconds: int = Field(default=5, ge=1)
    container_poll_timeout_seconds: int = Field(default=120, ge=10)
    quota_safety_buffer: int = Field(default=20, ge=0)
    token_refresh_threshold_days: int = Field(default=30, ge=1, le=55)
    max_publish_attempts: int = Field(default=3, ge=1, le=10)

    # Auto-posting planner & scheduler
    timezone: str = "Asia/Yerevan"
    posting_window_start_hour: int = Field(default=9, ge=0, le=23)
    posting_window_end_hour: int = Field(default=22, ge=1, le=24)
    max_posts_per_day: int = Field(default=8, ge=1, le=30)
    min_post_interval_minutes: int = Field(default=75, ge=10, le=720)
    min_publish_cooldown_minutes: int = Field(default=10, ge=0, le=720)
    post_jitter_minutes: int = Field(default=15, ge=0, le=60)
    thread_chain_ratio: float = Field(default=0.25, ge=0.0, le=1.0)
    thread_part_delay_seconds: int = Field(default=12, ge=0, le=120)
    recent_posts_memory_limit: int = Field(default=40, ge=5, le=200)
    post_quota_safety_buffer: int = Field(default=10, ge=0)

    # Paths & logging
    database_path: Path = Path("data/threads_bot.db")
    queue_preview_path: Path = Path("data/queue_preview.md")
    content_dir: Path = Path("content")
    prompt_file_path: Path = Path("prompts/reply_system.txt")
    post_prompt_file_path: Path = Path("prompts/post_system.txt")
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    # Optional Telegram Inbox (button-driven UI for adding & managing posts)
    telegram_bot_token: SecretStr | None = None
    telegram_admin_chat_id: int | None = None
    telegram_poll_timeout_seconds: int = Field(default=25, ge=5, le=60)
    telegram_api_base_url: str = "https://api.telegram.org"

    @field_validator("telegram_bot_token", mode="before")
    @classmethod
    def _empty_token_to_none(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("telegram_admin_chat_id", mode="before")
    @classmethod
    def _empty_chat_id_to_none(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("timezone")
    @classmethod
    def validate_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except ZoneInfoNotFoundError as exc:
            msg = f"Invalid IANA timezone: {value}"
            raise ValueError(msg) from exc
        return value

    @model_validator(mode="after")
    def validate_bounds(self) -> Settings:
        if self.reply_max_delay_seconds < self.reply_min_delay_seconds:
            msg = "REPLY_MAX_DELAY_SECONDS must be >= REPLY_MIN_DELAY_SECONDS"
            raise ValueError(msg)
        if self.posting_window_end_hour <= self.posting_window_start_hour:
            msg = "POSTING_WINDOW_END_HOUR must be > POSTING_WINDOW_START_HOUR"
            raise ValueError(msg)
        has_tg_token = bool(
            self.telegram_bot_token is not None
            and self.telegram_bot_token.get_secret_value().strip()
        )
        if has_tg_token and self.telegram_admin_chat_id is None:
            msg = "TELEGRAM_ADMIN_CHAT_ID must be set when TELEGRAM_BOT_TOKEN is configured"
            raise ValueError(msg)
        return self

    def telegram_enabled(self) -> bool:
        return bool(
            self.telegram_bot_token is not None
            and self.telegram_bot_token.get_secret_value().strip()
            and self.telegram_admin_chat_id is not None
        )

    def normalized_telegram_api_url(self) -> str:
        return self.telegram_api_base_url.rstrip("/")

    def zoneinfo(self) -> ZoneInfo:
        return ZoneInfo(self.timezone)

    def normalized_threads_api_url(self) -> str:
        return self.threads_api_base_url.rstrip("/")

    def normalized_threads_auth_url(self) -> str:
        return self.threads_auth_base_url.rstrip("/")

    def normalized_openrouter_url(self) -> str:
        return self.openrouter_base_url.rstrip("/")
