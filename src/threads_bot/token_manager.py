from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

from threads_bot.config import Settings
from threads_bot.models import StoredToken
from threads_bot.storage import Storage
from threads_bot.threads_client import ThreadsApiError, ThreadsClient

logger = logging.getLogger(__name__)

_MIN_REFRESH_AGE = timedelta(hours=24)
_DEFAULT_BOOTSTRAP_TTL = timedelta(days=59)


class TokenMissingError(RuntimeError):
    """Raised when no Threads access token is configured in storage or environment."""


class TokenManager:
    """Manages long-lived Threads access token storage and automatic 60-day refresh."""

    def __init__(
        self,
        *,
        settings: Settings,
        storage: Storage,
        threads_client: ThreadsClient,
    ) -> None:
        self._settings = settings
        self._storage = storage
        self._threads = threads_client

    def load_or_bootstrap(self) -> StoredToken:
        """Load active token from SQLite, bootstrapping from `.env` on first run."""
        stored = self._storage.get_token()
        if stored is not None:
            return stored

        if self._settings.threads_access_token is None:
            msg = (
                "No Threads access token found. Run `threads-bot auth-exchange` "
                "or set THREADS_ACCESS_TOKEN in .env."
            )
            raise TokenMissingError(msg)

        raw_token = self._settings.threads_access_token.get_secret_value().strip()
        if not raw_token:
            raise TokenMissingError("THREADS_ACCESS_TOKEN is empty.")

        now = datetime.now(UTC)
        logger.info("Bootstrapping Threads access token from environment into SQLite storage")
        return self._storage.save_token(
            raw_token,
            expires_at=now + _DEFAULT_BOOTSTRAP_TTL,
            obtained_at=now,
        )

    async def exchange_and_store(self, short_lived_token: str) -> StoredToken:
        """Exchange a 1-hour OAuth token for a 60-day long-lived token and store it."""
        if self._settings.threads_app_secret is None:
            raise ValueError("THREADS_APP_SECRET must be set in .env to exchange tokens.")

        secret = self._settings.threads_app_secret.get_secret_value().strip()
        if not secret:
            raise ValueError("THREADS_APP_SECRET is empty.")

        resp = await self._threads.exchange_short_lived_token(
            short_lived_token=short_lived_token.strip(),
            client_secret=secret,
        )
        now = datetime.now(UTC)
        expires_at = now + timedelta(seconds=resp.expires_in)
        stored = self._storage.save_token(
            resp.access_token,
            expires_at=expires_at,
            obtained_at=now,
            refreshed_at=now,
        )
        logger.info("Stored long-lived Threads token, expires at %s", expires_at.isoformat())
        return stored

    async def get_valid_token(self, *, allow_refresh: bool = True) -> str:
        """Return a valid access token, refreshing it automatically when nearing expiry."""
        token = self.load_or_bootstrap()
        now = datetime.now(UTC)

        if token.expires_at <= now:
            logger.error(
                "Stored Threads token expired at %s. Manual re-authorization required.",
                token.expires_at.isoformat(),
            )
            return token.access_token

        if not allow_refresh:
            return token.access_token

        last_issue = token.refreshed_at or token.obtained_at
        age = now - last_issue
        remaining = token.expires_at - now
        threshold = timedelta(days=self._settings.token_refresh_threshold_days)

        # Meta requires long-lived tokens to be at least 24h old before refresh.
        if age >= _MIN_REFRESH_AGE and remaining <= threshold:
            logger.info(
                "Refreshing long-lived Threads token (remaining: %d days)",
                remaining.days,
            )
            try:
                refreshed = await self._threads.refresh_long_lived_token(
                    access_token=token.access_token
                )
            except ThreadsApiError:
                logger.exception("Failed to refresh Threads token; continuing with existing token")
                return token.access_token

            new_expires = now + timedelta(seconds=refreshed.expires_in)
            updated = self._storage.save_token(
                refreshed.access_token,
                expires_at=new_expires,
                obtained_at=token.obtained_at,
                refreshed_at=now,
            )
            logger.info("Refreshed Threads token; new expiry: %s", new_expires.isoformat())
            return updated.access_token

        return token.access_token
