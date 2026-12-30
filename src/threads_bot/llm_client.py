from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx
from pydantic import BaseModel, ConfigDict

from threads_bot.models import ConversationTurn, ReplyDecision
from threads_bot.text_utils import sanitize_reply_text, truncate_for_threads

logger = logging.getLogger(__name__)

_SKIP_PREFIX = "[SKIP]"


class OpenRouterError(Exception):
    """Raised when OpenRouter fails to generate a valid completion."""


class _ChatMessage(BaseModel):
    model_config = ConfigDict(extra="ignore")

    content: str | None = None


class _ChatChoice(BaseModel):
    model_config = ConfigDict(extra="ignore")

    message: _ChatMessage


class _ChatCompletionResponse(BaseModel):
    model_config = ConfigDict(extra="ignore")

    choices: list[_ChatChoice]


class OpenRouterClient:
    """Async OpenRouter client for generating contextual Threads replies."""

    def __init__(
        self,
        *,
        api_key: str,
        model: str,
        system_prompt: str,
        base_url: str = "https://openrouter.ai/api/v1",
        site_url: str = "",
        app_name: str = "threads-automation",
        temperature: float = 0.7,
        max_tokens: int = 220,
        http_client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 45.0,
        max_retries: int = 3,
    ) -> None:
        self._api_key = api_key
        self._model = model
        self._system_prompt = system_prompt.strip()
        self._base_url = base_url.rstrip("/")
        self._site_url = site_url
        self._app_name = app_name
        self._temperature = temperature
        self._max_tokens = max_tokens
        self._max_retries = max_retries
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=timeout_seconds)

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> OpenRouterClient:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def generate_reply(
        self,
        *,
        root_post_text: str,
        conversation: list[ConversationTurn],
    ) -> ReplyDecision:
        """Generate a reply or skip decision given the root post and parent chain."""
        user_prompt = self._build_user_prompt(root_post_text, conversation)
        headers: dict[str, str] = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        }
        if self._site_url:
            headers["HTTP-Referer"] = self._site_url
        if self._app_name:
            headers["X-OpenRouter-Title"] = self._app_name

        payload: dict[str, Any] = {
            "model": self._model,
            "temperature": self._temperature,
            "max_tokens": self._max_tokens,
            "messages": [
                {"role": "system", "content": self._system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }

        raw_content = await self._request_completion(headers=headers, payload=payload)
        return self._parse_decision(raw_content)

    async def _request_completion(
        self,
        *,
        headers: dict[str, str],
        payload: dict[str, Any],
    ) -> str:
        url = f"{self._base_url}/chat/completions"
        last_exc: Exception | None = None

        for attempt in range(1, self._max_retries + 1):
            try:
                response = await self._client.post(url, headers=headers, json=payload)
            except (httpx.TimeoutException, httpx.NetworkError) as exc:
                last_exc = exc
                if attempt == self._max_retries:
                    raise OpenRouterError(f"OpenRouter network error: {exc}") from exc
                await asyncio.sleep(2.0 ** (attempt - 1))
                continue

            if response.status_code in {429, 500, 502, 503, 504} and attempt < self._max_retries:
                delay = min(20.0, float(2.0 ** (attempt - 1)))
                logger.warning(
                    "OpenRouter transient HTTP %d (attempt %d/%d), retrying in %.1fs",
                    response.status_code,
                    attempt,
                    self._max_retries,
                    delay,
                )
                await asyncio.sleep(delay)
                continue

            if not response.is_success:
                raise OpenRouterError(
                    f"OpenRouter HTTP {response.status_code}: {response.text[:300]}"
                )

            parsed = _ChatCompletionResponse.model_validate(response.json())
            if not parsed.choices or not parsed.choices[0].message.content:
                raise OpenRouterError("OpenRouter returned an empty completion")
            return parsed.choices[0].message.content

        raise OpenRouterError(f"OpenRouter request failed: {last_exc}")

    @staticmethod
    def _build_user_prompt(
        root_post_text: str,
        conversation: list[ConversationTurn],
    ) -> str:
        lines: list[str] = [
            "Original post (by you):",
            root_post_text.strip() or "[media post without text]",
            "",
            "Conversation thread (oldest to newest):",
        ]
        for turn in conversation:
            role_label = f"@{turn.author} (you)" if turn.is_post_author else f"@{turn.author}"
            lines.append(f"- {role_label}: {turn.text.strip()}")

        lines.append("")
        lines.append("Write your reply to the LAST comment above, or respond with [SKIP] <reason>.")
        return "\n".join(lines)

    @staticmethod
    def _parse_decision(raw_content: str) -> ReplyDecision:
        cleaned = raw_content.strip()
        if cleaned.upper().startswith(_SKIP_PREFIX):
            reason = cleaned[len(_SKIP_PREFIX) :].strip(" :-") or "model_skipped"
            return ReplyDecision(should_reply=False, skip_reason=reason[:200])

        reply_text = truncate_for_threads(sanitize_reply_text(cleaned))
        if not reply_text:
            return ReplyDecision(should_reply=False, skip_reason="empty_model_output")

        return ReplyDecision(should_reply=True, reply_text=reply_text)
