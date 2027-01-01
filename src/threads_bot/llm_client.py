from __future__ import annotations

import asyncio
import logging
import re
from typing import Any

import httpx
from pydantic import BaseModel, ConfigDict

from threads_bot.models import (
    ConversationTurn,
    GeneratedPost,
    PostAngle,
    PostKind,
    ReplyDecision,
    TopicCategory,
    TopicDraft,
)
from threads_bot.text_utils import sanitize_reply_text, truncate_for_threads

logger = logging.getLogger(__name__)

_SKIP_PREFIX = "[SKIP]"
_PART_SPLIT_PATTERN = re.compile(r"\n\s*---PART---\s*\n", re.IGNORECASE)

_ANGLE_INSTRUCTIONS: dict[PostAngle, str] = {
    PostAngle.SHORT_INSIGHT: (
        "Drop a short, blunt real-life observation from building projects. "
        "Keep it human and relatable, not a dry technical spec."
    ),
    PostAngle.ENGAGING_QUESTION: (
        "Ask a sharp, slightly cheeky question that makes people share their real experience "
        "or argue in the replies."
    ),
    PostAngle.CASE_OR_MISTAKE: (
        "Share a quick, ironic micro-story about an expectation vs reality fail in tech/business."
    ),
    PostAngle.PRACTICAL_TIP: (
        "Share one simple, human-level takeaway people usually learn the hard way, "
        "no dry documentation jargon."
    ),
    PostAngle.OPINION_TAKE: (
        "Give a bold, slightly sarcastic or contrarian opinion that pushes back against hype."
    ),
    PostAngle.MINI_GUIDE: (
        "Break down a real-world idea in 2-3 super short, conversational lines without sounding "
        "like a textbook."
    ),
}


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
    """Async OpenRouter client for generating contextual Threads replies and posts."""

    def __init__(
        self,
        *,
        api_key: str,
        model: str,
        system_prompt: str,
        post_system_prompt: str = "",
        base_url: str = "https://openrouter.ai/api/v1",
        site_url: str = "",
        app_name: str = "threads-automation",
        temperature: float = 0.7,
        max_tokens: int = 220,
        post_max_tokens: int = 900,
        reasoning_effort: str = "",
        http_client: httpx.AsyncClient | None = None,
        timeout_seconds: float = 45.0,
        max_retries: int = 3,
    ) -> None:
        self._api_key = api_key
        self._model = model
        self._system_prompt = system_prompt.strip()
        self._post_system_prompt = post_system_prompt.strip()
        self._base_url = base_url.rstrip("/")
        self._site_url = site_url
        self._app_name = app_name
        self._temperature = temperature
        self._max_tokens = max_tokens
        self._post_max_tokens = post_max_tokens
        self._reasoning_effort = reasoning_effort.strip().lower()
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
        user_prompt = self._build_reply_user_prompt(root_post_text, conversation)
        raw_content = await self._request_completion(
            system_prompt=self._system_prompt,
            user_prompt=user_prompt,
            max_tokens=self._max_tokens,
        )
        return self._parse_reply_decision(raw_content)

    async def generate_post(
        self,
        *,
        topic: TopicCategory,
        draft: TopicDraft | None,
        kind: PostKind,
        angle: PostAngle,
        language: str,
        recent_posts: list[str],
        extra_hint: str | None = None,
    ) -> GeneratedPost:
        """Generate a fresh single post or 2-3 part mini-thread from a draft or topic."""
        if not self._post_system_prompt:
            raise OpenRouterError("Post system prompt is not configured")

        user_prompt = self._build_post_user_prompt(
            topic=topic,
            draft=draft,
            kind=kind,
            angle=angle,
            language=language,
            recent_posts=recent_posts,
            extra_hint=extra_hint,
        )
        raw_content = await self._request_completion(
            system_prompt=self._post_system_prompt,
            user_prompt=user_prompt,
            max_tokens=self._post_max_tokens,
        )
        parts = self._parse_post_parts(raw_content, kind=kind)
        if not parts:
            raise OpenRouterError("OpenRouter returned empty post parts")
        actual_kind = PostKind.THREAD if len(parts) > 1 else PostKind.SINGLE
        return GeneratedPost(kind=actual_kind, parts=parts, angle=angle, language=language)

    async def _request_completion(
        self,
        *,
        system_prompt: str,
        user_prompt: str,
        max_tokens: int,
    ) -> str:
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
            "max_tokens": max_tokens,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }
        if self._reasoning_effort == "off":
            payload["reasoning"] = {"enabled": False}
        elif self._reasoning_effort:
            payload["reasoning"] = {"effort": self._reasoning_effort}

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
    def _build_reply_user_prompt(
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
    def _build_post_user_prompt(
        *,
        topic: TopicCategory,
        draft: TopicDraft | None,
        kind: PostKind,
        angle: PostAngle,
        language: str,
        recent_posts: list[str],
        extra_hint: str | None = None,
    ) -> str:
        lang_name = "Russian" if language == "ru" else "English"
        format_desc = (
            "SINGLE post (1 short message, ideally 150-320 characters, strictly under 450)"
            if kind == PostKind.SINGLE
            else "THREAD (2 or 3 tight messages separated by a line with ---PART---, "
            "each under 450 characters)"
        )
        lines: list[str] = [
            f"Topic category: {topic.name} ({topic.slug})",
            f"Target language: {lang_name}",
            f"Format: {format_desc}",
            f"Angle: {_ANGLE_INSTRUCTIONS[angle]}",
        ]
        if topic.description:
            lines.extend(["", "Topic context:", topic.description])

        if draft is not None:
            lines.extend(
                [
                    "",
                    "User's raw draft/idea (STAY strictly on this exact idea/question, "
                    "make it lively, sharp, and human):",
                    draft.content,
                ]
            )
        else:
            lines.extend(
                [
                    "",
                    "No raw draft provided. Come up with a fresh, conversational angle "
                    "inside this topic.",
                ]
            )

        if extra_hint:
            lines.extend(["", f"Extra user instruction: {extra_hint.strip()}"])

        if recent_posts:
            lines.extend(["", "Recent posts to avoid repeating (do NOT reuse these ideas/hooks):"])
            for idx, summary in enumerate(recent_posts[:30], start=1):
                compact = " ".join(summary.split())[:180]
                lines.append(f"{idx}. {compact}")

        return "\n".join(lines)

    @staticmethod
    def _parse_reply_decision(raw_content: str) -> ReplyDecision:
        cleaned = raw_content.strip()
        if cleaned.upper().startswith(_SKIP_PREFIX):
            reason = cleaned[len(_SKIP_PREFIX) :].strip(" :-") or "model_skipped"
            return ReplyDecision(should_reply=False, skip_reason=reason[:200])

        reply_text = truncate_for_threads(sanitize_reply_text(cleaned))
        if not reply_text:
            return ReplyDecision(should_reply=False, skip_reason="empty_model_output")

        return ReplyDecision(should_reply=True, reply_text=reply_text)

    @staticmethod
    def _parse_post_parts(raw_content: str, *, kind: PostKind) -> list[str]:
        cleaned = raw_content.strip()
        if cleaned.startswith("```") and cleaned.endswith("```"):
            inner_lines = cleaned.splitlines()[1:-1]
            cleaned = "\n".join(inner_lines).strip()

        raw_parts = (
            _PART_SPLIT_PATTERN.split(cleaned)
            if kind == PostKind.THREAD
            else [cleaned]
        )
        parts: list[str] = []
        for raw in raw_parts:
            normalized = truncate_for_threads(sanitize_reply_text(raw))
            if normalized:
                parts.append(normalized)
        return parts[:3]
