from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx

from threads_bot.models import (
    ContainerStatusResponse,
    PublishingLimit,
    PublishingLimitItem,
    ThreadsIdRef,
    ThreadsListResponse,
    ThreadsPost,
    ThreadsProfile,
    ThreadsReply,
    TokenExchangeResponse,
)

logger = logging.getLogger(__name__)

_POST_FIELDS = "id,text,timestamp,permalink,media_type,is_quote_post"
_REPLY_FIELDS = (
    "id,text,username,timestamp,permalink,replied_to,root_post,"
    "is_reply,is_reply_owned_by_me,hide_status,has_replies"
)
_LIMIT_FIELDS = "quota_usage,config,reply_quota_usage,reply_config"


class ThreadsApiError(Exception):
    """Raised when the Meta Threads API returns an error response."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        error_code: int | None = None,
        error_subcode: int | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code
        self.error_subcode = error_subcode


class ThreadsAuthError(ThreadsApiError):
    """Raised when the access token is expired, invalid, or lacks permissions."""


class ThreadsClient:
    """Async client for Meta's Threads Graph API."""

    def __init__(
        self,
        *,
        api_base_url: str,
        auth_base_url: str,
        http_client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 30.0,
        max_retries: int = 3,
    ) -> None:
        self._api_base_url = api_base_url.rstrip("/")
        self._auth_base_url = auth_base_url.rstrip("/")
        self._max_retries = max_retries
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=timeout_seconds)

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> ThreadsClient:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def get_me(self, access_token: str) -> ThreadsProfile:
        data = await self._request_json(
            "GET",
            f"{self._api_base_url}/me",
            access_token=access_token,
            params={"fields": "id,username"},
        )
        return ThreadsProfile.model_validate(data)

    async def get_my_posts(
        self,
        access_token: str,
        *,
        limit: int = 20,
    ) -> list[ThreadsPost]:
        data = await self._request_json(
            "GET",
            f"{self._api_base_url}/me/threads",
            access_token=access_token,
            params={"fields": _POST_FIELDS, "limit": str(limit)},
        )
        parsed = ThreadsListResponse[ThreadsPost].model_validate(data)
        return parsed.data

    async def get_conversation(
        self,
        access_token: str,
        root_post_id: str,
        *,
        max_pages: int = 5,
    ) -> list[ThreadsReply]:
        """Fetch top-level and nested replies for a root post in chronological order."""
        replies: list[ThreadsReply] = []
        next_url: str | None = f"{self._api_base_url}/{root_post_id}/conversation"
        params: dict[str, str] | None = {
            "fields": _REPLY_FIELDS,
            "limit": "100",
            "reverse": "false",
        }

        pages_fetched = 0
        while next_url is not None and pages_fetched < max_pages:
            data = await self._request_json(
                "GET",
                next_url,
                access_token=access_token,
                params=params,
            )
            parsed = ThreadsListResponse[ThreadsReply].model_validate(data)
            replies.extend(parsed.data)
            next_url = parsed.paging.next if parsed.paging else None
            params = None  # Paging URLs already carry query parameters.
            pages_fetched += 1

        return replies

    async def get_publishing_limit(self, access_token: str) -> PublishingLimit:
        data = await self._request_json(
            "GET",
            f"{self._api_base_url}/me/threads_publishing_limit",
            access_token=access_token,
            params={"fields": _LIMIT_FIELDS},
        )
        parsed = ThreadsListResponse[PublishingLimitItem].model_validate(data)
        if not parsed.data:
            return PublishingLimit(
                reply_quota_usage=0,
                reply_quota_total=1000,
                post_quota_usage=0,
                post_quota_total=250,
            )
        item = parsed.data[0]
        return PublishingLimit(
            reply_quota_usage=item.reply_quota_usage,
            reply_quota_total=item.reply_config.quota_total if item.reply_config else 1000,
            post_quota_usage=item.quota_usage,
            post_quota_total=item.config.quota_total if item.config else 250,
        )

    async def create_text_container(
        self,
        access_token: str,
        *,
        text: str,
        reply_to_id: str | None = None,
    ) -> str:
        form_data: dict[str, str] = {
            "media_type": "TEXT",
            "text": text,
        }
        if reply_to_id is not None:
            form_data["reply_to_id"] = reply_to_id
        data = await self._request_json(
            "POST",
            f"{self._api_base_url}/me/threads",
            access_token=access_token,
            form_data=form_data,
        )
        return ThreadsIdRef.model_validate(data).id

    async def create_reply_container(
        self,
        access_token: str,
        *,
        text: str,
        reply_to_id: str,
    ) -> str:
        return await self.create_text_container(
            access_token,
            text=text,
            reply_to_id=reply_to_id,
        )

    async def get_container_status(
        self,
        access_token: str,
        container_id: str,
    ) -> ContainerStatusResponse:
        data = await self._request_json(
            "GET",
            f"{self._api_base_url}/{container_id}",
            access_token=access_token,
            params={"fields": "status,error_message"},
        )
        return ContainerStatusResponse.model_validate(data)

    async def publish_container(
        self,
        access_token: str,
        *,
        creation_id: str,
    ) -> str:
        data = await self._request_json(
            "POST",
            f"{self._api_base_url}/me/threads_publish",
            access_token=access_token,
            form_data={"creation_id": creation_id},
        )
        return ThreadsIdRef.model_validate(data).id

    async def exchange_short_lived_token(
        self,
        *,
        short_lived_token: str,
        client_secret: str,
    ) -> TokenExchangeResponse:
        data = await self._request_json(
            "GET",
            f"{self._auth_base_url}/access_token",
            params={
                "grant_type": "th_exchange_token",
                "client_secret": client_secret,
                "access_token": short_lived_token,
            },
        )
        return TokenExchangeResponse.model_validate(data)

    async def refresh_long_lived_token(
        self,
        *,
        access_token: str,
    ) -> TokenExchangeResponse:
        data = await self._request_json(
            "GET",
            f"{self._auth_base_url}/refresh_access_token",
            params={
                "grant_type": "th_refresh_token",
                "access_token": access_token,
            },
        )
        return TokenExchangeResponse.model_validate(data)

    async def _request_json(
        self,
        method: str,
        url: str,
        *,
        access_token: str | None = None,
        params: dict[str, str] | None = None,
        form_data: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        headers: dict[str, str] = {}
        if access_token is not None:
            headers["Authorization"] = f"Bearer {access_token}"

        last_exc: Exception | None = None
        for attempt in range(1, self._max_retries + 1):
            try:
                response = await self._client.request(
                    method,
                    url,
                    headers=headers,
                    params=params,
                    data=form_data,
                )
            except (httpx.TimeoutException, httpx.NetworkError) as exc:
                last_exc = exc
                if attempt == self._max_retries:
                    raise ThreadsApiError(f"Network error calling Threads API: {exc}") from exc
                delay = 2.0 ** (attempt - 1)
                logger.warning(
                    "Threads API network error (attempt %d/%d), retrying in %.1fs",
                    attempt,
                    self._max_retries,
                    delay,
                )
                await asyncio.sleep(delay)
                continue

            if response.status_code in {429, 500, 502, 503, 504} and attempt < self._max_retries:
                delay = self._retry_delay(response, attempt)
                logger.warning(
                    "Threads API transient status %d (attempt %d/%d), retrying in %.1fs",
                    response.status_code,
                    attempt,
                    self._max_retries,
                    delay,
                )
                await asyncio.sleep(delay)
                continue

            return self._parse_response(response)

        raise ThreadsApiError(f"Threads API request failed after retries: {last_exc}")

    @staticmethod
    def _retry_delay(response: httpx.Response, attempt: int) -> float:
        retry_after = response.headers.get("Retry-After")
        if retry_after is not None and retry_after.isdigit():
            return min(60.0, float(int(retry_after)))
        return min(30.0, float(2.0 ** (attempt - 1)))

    @staticmethod
    def _parse_response(response: httpx.Response) -> dict[str, Any]:
        payload: dict[str, Any]
        try:
            raw_json = response.json()
            payload = raw_json if isinstance(raw_json, dict) else {"raw": raw_json}
        except ValueError:
            payload = {}

        if response.is_success:
            return payload

        err_obj = payload.get("error")
        if isinstance(err_obj, dict):
            message = str(err_obj.get("message") or response.reason_phrase or "Threads API error")
            code = err_obj.get("code")
            subcode = err_obj.get("error_subcode")
            error_code = int(code) if isinstance(code, int) else None
            error_subcode = int(subcode) if isinstance(subcode, int) else None
        else:
            message = response.text[:300] or f"HTTP {response.status_code}"
            error_code = None
            error_subcode = None

        if response.status_code == 401 or error_code == 190:
            raise ThreadsAuthError(
                message,
                status_code=response.status_code,
                error_code=error_code,
                error_subcode=error_subcode,
            )

        raise ThreadsApiError(
            message,
            status_code=response.status_code,
            error_code=error_code,
            error_subcode=error_subcode,
        )
