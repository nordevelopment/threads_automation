from __future__ import annotations

import logging
from typing import Any

import httpx
from pydantic import BaseModel, ConfigDict, Field

logger = logging.getLogger(__name__)


class TelegramApiError(Exception):
    """Raised when a Telegram Bot API call fails."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class TelegramUser(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: int
    is_bot: bool = False
    username: str | None = None
    first_name: str = ""


class TelegramChat(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: int
    type: str = "private"


class TelegramMessage(BaseModel):
    model_config = ConfigDict(extra="ignore")

    message_id: int
    chat: TelegramChat
    text: str | None = None
    caption: str | None = None


class TelegramCallbackQuery(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str
    data: str | None = None
    message: TelegramMessage | None = None
    from_user: TelegramUser | None = Field(default=None, alias="from")


class TelegramUpdate(BaseModel):
    model_config = ConfigDict(extra="ignore")

    update_id: int
    message: TelegramMessage | None = None
    callback_query: TelegramCallbackQuery | None = None


class _TelegramEnvelope(BaseModel):
    model_config = ConfigDict(extra="ignore")

    ok: bool
    result: Any = None
    description: str | None = None
    error_code: int | None = None


def inline_keyboard(rows: list[list[tuple[str, str]]]) -> dict[str, object]:
    """Build a Telegram InlineKeyboardMarkup dict from `(label, callback_data)` rows."""
    return {
        "inline_keyboard": [
            [{"text": label, "callback_data": data} for label, data in row]
            for row in rows
            if row
        ]
    }


def reply_keyboard(rows: list[list[str]]) -> dict[str, object]:
    """Build a persistent compact ReplyKeyboardMarkup dict."""
    return {
        "keyboard": [[{"text": label} for label in row] for row in rows if row],
        "resize_keyboard": True,
        "is_persistent": True,
    }


class TelegramBotClient:
    """Minimal strictly typed async Telegram Bot API client over httpx."""

    def __init__(
        self,
        *,
        bot_token: str,
        api_base_url: str = "https://api.telegram.org",
        http_client: httpx.AsyncClient | None = None,
        request_timeout_seconds: float = 20.0,
    ) -> None:
        token = bot_token.strip()
        if not token:
            raise ValueError("Telegram bot token must not be empty")
        self._base_url = f"{api_base_url.rstrip('/')}/bot{token}"
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=request_timeout_seconds)

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> TelegramBotClient:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def get_me(self) -> TelegramUser:
        raw = await self._call("getMe", payload={})
        return TelegramUser.model_validate(raw)

    async def get_updates(
        self,
        *,
        offset: int | None = None,
        poll_timeout_seconds: int = 25,
    ) -> list[TelegramUpdate]:
        payload: dict[str, object] = {
            "timeout": poll_timeout_seconds,
            "allowed_updates": ["message", "callback_query"],
        }
        if offset is not None:
            payload["offset"] = offset
        raw = await self._call(
            "getUpdates",
            payload=payload,
            http_timeout_seconds=float(poll_timeout_seconds) + 15.0,
        )
        if not isinstance(raw, list):
            return []
        return [TelegramUpdate.model_validate(item) for item in raw]

    async def send_message(
        self,
        chat_id: int,
        text: str,
        *,
        reply_markup: dict[str, object] | None = None,
        reply_to_message_id: int | None = None,
    ) -> TelegramMessage:
        payload: dict[str, object] = {
            "chat_id": chat_id,
            "text": text,
            "disable_web_page_preview": True,
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        if reply_to_message_id is not None:
            payload["reply_to_message_id"] = reply_to_message_id
        raw = await self._call("sendMessage", payload=payload)
        return TelegramMessage.model_validate(raw)

    async def edit_message_text(
        self,
        chat_id: int,
        message_id: int,
        text: str,
        *,
        reply_markup: dict[str, object] | None = None,
    ) -> None:
        payload: dict[str, object] = {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": text,
            "disable_web_page_preview": True,
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        try:
            await self._call("editMessageText", payload=payload)
        except TelegramApiError as exc:
            if "message is not modified" in str(exc).lower():
                return
            raise

    async def answer_callback_query(
        self,
        callback_query_id: str,
        *,
        text: str | None = None,
        show_alert: bool = False,
    ) -> None:
        payload: dict[str, object] = {
            "callback_query_id": callback_query_id,
            "show_alert": show_alert,
        }
        if text is not None:
            payload["text"] = text[:200]
        await self._call("answerCallbackQuery", payload=payload)

    async def _call(
        self,
        method: str,
        *,
        payload: dict[str, object],
        http_timeout_seconds: float | None = None,
    ) -> Any:
        url = f"{self._base_url}/{method}"
        try:
            response = await self._client.post(
                url,
                json=payload,
                timeout=http_timeout_seconds,
            )
        except (httpx.TimeoutException, httpx.NetworkError) as exc:
            # Never include the URL (contains bot token) in error messages.
            msg = f"Telegram network error on {method}: {type(exc).__name__}"
            raise TelegramApiError(msg) from exc

        try:
            envelope = _TelegramEnvelope.model_validate(response.json())
        except Exception as exc:
            raise TelegramApiError(
                f"Telegram invalid JSON on {method} (HTTP {response.status_code})",
                status_code=response.status_code,
            ) from exc

        if not response.is_success or not envelope.ok:
            desc = envelope.description or f"HTTP {response.status_code}"
            raise TelegramApiError(
                f"Telegram API error on {method}: {desc}",
                status_code=envelope.error_code or response.status_code,
            )
        return envelope.result
