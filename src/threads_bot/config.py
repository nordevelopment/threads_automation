from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import Field, SecretStr, model_validator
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
    openrouter_max_tokens: int = Field(default=220, ge=32, le=1000)

    # Worker behavior & guardrails
    dry_run: bool = True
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

    # Paths & logging
    database_path: Path = Path("data/threads_bot.db")
    prompt_file_path: Path = Path("prompts/reply_system.txt")
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    @model_validator(mode="after")
    def validate_delay_bounds(self) -> Settings:
        if self.reply_max_delay_seconds < self.reply_min_delay_seconds:
            msg = "REPLY_MAX_DELAY_SECONDS must be >= REPLY_MIN_DELAY_SECONDS"
            raise ValueError(msg)
        return self

    def normalized_threads_api_url(self) -> str:
        return self.threads_api_base_url.rstrip("/")

    def normalized_threads_auth_url(self) -> str:
        return self.threads_auth_base_url.rstrip("/")

    def normalized_openrouter_url(self) -> str:
        return self.openrouter_base_url.rstrip("/")
