from __future__ import annotations

import asyncio
import contextlib
import logging
import re
from datetime import UTC, datetime, timedelta

from threads_bot.config import Settings
from threads_bot.content_loader import detect_text_language, load_topics
from threads_bot.models import (
    ScheduledPostRecord,
    ScheduledPostStatus,
    TelegramDraftRecord,
    TelegramDraftStatus,
)
from threads_bot.planner import ContentPlanner
from threads_bot.publisher import PostPublisher
from threads_bot.storage import Storage
from threads_bot.telegram_client import (
    TelegramApiError,
    TelegramBotClient,
    TelegramCallbackQuery,
    TelegramMessage,
    TelegramUpdate,
    inline_keyboard,
    reply_keyboard,
)
from threads_bot.text_utils import (
    THREADS_MAX_UNITS,
    sanitize_reply_text,
    threads_text_length,
)
from threads_bot.threads_client import ThreadsClient
from threads_bot.token_manager import TokenManager

logger = logging.getLogger(__name__)

_OFFSET_KV_KEY = "telegram_update_offset"
_PART_SPLIT_RE = re.compile(r"\n\s*---PART---\s*\n", re.IGNORECASE)
_TELEGRAM_MAX_MESSAGE_CHARS = 3900

BTN_QUEUE = "📋 Очередь"
BTN_STATUS = "📊 Статус"
BTN_PLAN_TOMORROW = "📅 План на завтра"

_MAIN_MENU = reply_keyboard([[BTN_QUEUE, BTN_STATUS], [BTN_PLAN_TOMORROW]])


def _trim_telegram_text(text: str, limit: int = _TELEGRAM_MAX_MESSAGE_CHARS) -> str:
    if len(text) <= limit:
        return text
    return f"{text[: limit - 3].rstrip()}..."


def _split_user_parts(raw_text: str) -> list[str]:
    raw_parts = [chunk.strip() for chunk in _PART_SPLIT_RE.split(raw_text.strip()) if chunk.strip()]
    cleaned = [sanitize_reply_text(chunk) for chunk in raw_parts[:3]]
    return [part for part in cleaned if part]


class TelegramInboxRunner:
    """Button-driven Telegram inbox for adding and managing Threads posts."""

    def __init__(
        self,
        *,
        settings: Settings,
        storage: Storage,
        planner: ContentPlanner,
        publisher: PostPublisher,
        threads_client: ThreadsClient,
        token_manager: TokenManager,
        tg_client: TelegramBotClient,
        publish_lock: asyncio.Lock,
        dry_run_override: bool | None = None,
    ) -> None:
        if settings.telegram_admin_chat_id is None:
            raise ValueError("TELEGRAM_ADMIN_CHAT_ID is required for TelegramInboxRunner")
        self._settings = settings
        self._admin_chat_id = settings.telegram_admin_chat_id
        self._storage = storage
        self._planner = planner
        self._publisher = publisher
        self._threads = threads_client
        self._tokens = token_manager
        self._tg = tg_client
        self._publish_lock = publish_lock
        self._dry_run_override = dry_run_override
        self._plan_lock = asyncio.Lock()

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        """Long-poll Telegram updates until `stop_event` is set."""
        try:
            me = await self._tg.get_me()
            logger.info(
                "Telegram inbox started (@%s, admin_chat_id=%d)",
                me.username or me.id,
                self._admin_chat_id,
            )
        except TelegramApiError:
            logger.exception("Telegram getMe failed; inbox will keep retrying")

        while not stop_event.is_set():
            offset = self._load_offset()
            poll_task = asyncio.create_task(
                self._tg.get_updates(
                    offset=offset,
                    poll_timeout_seconds=self._settings.telegram_poll_timeout_seconds,
                )
            )
            stop_task = asyncio.create_task(stop_event.wait())
            _done, pending = await asyncio.wait(
                {poll_task, stop_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

            if stop_event.is_set():
                break

            try:
                updates = poll_task.result()
            except TelegramApiError as exc:
                logger.warning("Telegram polling error: %s; retrying in 5s", exc)
                await self._sleep_or_stop(stop_event, 5.0)
                continue
            except Exception:
                logger.exception("Unexpected error in Telegram poller; retrying in 5s")
                await self._sleep_or_stop(stop_event, 5.0)
                continue

            for update in updates:
                next_offset = update.update_id + 1
                self._save_offset(next_offset)
                try:
                    await self.handle_update(update)
                except Exception:
                    logger.exception("Error handling Telegram update %d", update.update_id)

        logger.info("Telegram inbox stopped cleanly")

    async def handle_update(self, update: TelegramUpdate) -> None:
        """Process a single Telegram update (message or inline button click)."""
        if update.callback_query is not None:
            await self._handle_callback(update.callback_query)
            return
        if update.message is not None:
            await self._handle_message(update.message)

    async def _handle_message(self, message: TelegramMessage) -> None:
        if message.chat.id != self._admin_chat_id:
            logger.debug("Ignored Telegram message from unauthorized chat %d", message.chat.id)
            return

        text = (message.text or message.caption or "").strip()
        if not text:
            await self._tg.send_message(
                self._admin_chat_id,
                "Пришли текст поста или идеи (обычным сообщением).",
                reply_markup=_MAIN_MENU,
            )
            return

        if text.startswith("/start") or text.startswith("/help"):
            await self._send_welcome()
            return

        if text == BTN_QUEUE:
            await self._send_queue_list()
            return

        if text == BTN_STATUS:
            await self._send_status()
            return

        if text == BTN_PLAN_TOMORROW:
            await self._plan_tomorrow()
            return

        if text.startswith("/"):
            await self._tg.send_message(
                self._admin_chat_id,
                "Команды не нужны: просто отправь текст поста или используй кнопки внизу.",
                reply_markup=_MAIN_MENU,
            )
            return

        await self._ingest_text_draft(message, text)

    async def _handle_callback(self, callback: TelegramCallbackQuery) -> None:
        msg = callback.message
        chat_id = msg.chat.id if msg is not None else None
        if chat_id != self._admin_chat_id:
            logger.debug("Ignored Telegram callback from unauthorized chat %s", chat_id)
            return

        data = (callback.data or "").strip()
        if not data or msg is None:
            await self._tg.answer_callback_query(callback.id)
            return

        parts = data.split(":")
        namespace = parts[0]

        if namespace == "d" and len(parts) == 3:
            action = parts[1]
            try:
                draft_id = int(parts[2])
            except ValueError:
                await self._tg.answer_callback_query(callback.id, text="Неверный ID черновика")
                return
            await self._handle_draft_action(callback, msg, action, draft_id)
            return

        if namespace == "q":
            await self._handle_queue_action(callback, msg, parts[1:])
            return

        await self._tg.answer_callback_query(callback.id)

    # ------------------------------------------------------------------
    # Draft ingestion & inline button actions
    # ------------------------------------------------------------------

    async def _ingest_text_draft(self, message: TelegramMessage, raw_text: str) -> None:
        parts = _split_user_parts(raw_text)
        if not parts:
            await self._tg.send_message(
                self._admin_chat_id,
                "Пустой текст после очистки. Пришли текст поста.",
                reply_markup=_MAIN_MENU,
            )
            return

        language = detect_text_language(parts[0])
        draft = self._storage.create_telegram_draft(
            chat_id=self._admin_chat_id,
            source_message_id=message.message_id,
            raw_text=raw_text,
            parts=parts,
            language=language,
        )
        sent = await self._tg.send_message(
            self._admin_chat_id,
            self._format_draft_preview(draft),
            reply_markup=self._draft_keyboard(draft),
            reply_to_message_id=message.message_id,
        )
        self._storage.set_telegram_draft_preview_message(
            draft.id,
            preview_message_id=sent.message_id,
        )

    async def _handle_draft_action(
        self,
        callback: TelegramCallbackQuery,
        msg: TelegramMessage,
        action: str,
        draft_id: int,
    ) -> None:
        draft = self._storage.get_telegram_draft(draft_id)
        if draft is None:
            await self._tg.answer_callback_query(callback.id, text="Черновик не найден")
            return

        if draft.status != TelegramDraftStatus.PENDING:
            await self._tg.answer_callback_query(
                callback.id,
                text=f"Черновик уже обработан ({draft.status.value})",
            )
            return

        if action == "x":
            self._storage.mark_telegram_draft_cancelled(draft.id)
            await self._tg.answer_callback_query(callback.id, text="Отменено")
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                f"❌ Черновик #{draft.id} отменен.",
            )
            return

        if action == "ai":
            await self._tg.answer_callback_query(callback.id, text="Генерирую вариант...")
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                f"⏳ Докручиваю черновик #{draft.id} через ИИ...",
            )
            try:
                generated = await self._planner.rewrite_inbox_text(
                    raw_text=draft.raw_text,
                    topic_slug=draft.topic_slug,
                    previous_angle=draft.angle if draft.mode == "ai" else None,
                )
            except Exception as exc:
                logger.exception("Failed to rewrite Telegram draft #%d", draft.id)
                await self._tg.edit_message_text(
                    self._admin_chat_id,
                    msg.message_id,
                    self._format_draft_preview(draft, notice=f"Ошибка ИИ: {str(exc)[:180]}"),
                    reply_markup=self._draft_keyboard(draft),
                )
                return

            updated = self._storage.update_telegram_draft_ai_preview(
                draft.id,
                parts=generated.parts,
                angle=generated.angle.value,
                language=generated.language,
            )
            final_draft = updated or draft
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                self._format_draft_preview(final_draft),
                reply_markup=self._draft_keyboard(final_draft),
            )
            return

        if action in {"q", "t"}:
            prefer_tomorrow = action == "t"
            try:
                record = self._planner.schedule_single_post(
                    parts=draft.parts,
                    source_type="telegram_ai" if draft.mode == "ai" else "telegram_ready",
                    source_ref=f"tg_draft_{draft.id}",
                    source_text=draft.raw_text,
                    topic_slug=draft.topic_slug,
                    angle=draft.angle,
                    language=draft.language,
                    prefer_tomorrow=prefer_tomorrow,
                )
            except Exception as exc:
                logger.exception("Failed scheduling Telegram draft #%d", draft.id)
                await self._tg.answer_callback_query(
                    callback.id,
                    text=f"Ошибка: {str(exc)[:120]}",
                    show_alert=True,
                )
                return

            self._storage.mark_telegram_draft_committed(draft.id, scheduled_post_id=record.id)
            local_time = self._format_local_dt(record.scheduled_at)
            await self._tg.answer_callback_query(callback.id, text=f"В очереди #{record.id}")
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                self._format_post_detail(
                    record,
                    header=f"✅ Пост #{record.id} добавлен в очередь на {local_time}",
                ),
                reply_markup=self._queue_item_keyboard(record),
            )
            return

        if action == "now":
            await self._tg.answer_callback_query(callback.id, text="Публикую в Threads...")
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                f"⏳ Публикую черновик #{draft.id} прямо сейчас...",
            )
            try:
                record = self._planner.schedule_single_post(
                    parts=draft.parts,
                    source_type="telegram_ai" if draft.mode == "ai" else "telegram_ready",
                    source_ref=f"tg_draft_{draft.id}",
                    source_text=draft.raw_text,
                    topic_slug=draft.topic_slug,
                    angle=draft.angle,
                    language=draft.language,
                    scheduled_at_override=datetime.now(UTC),
                )
                self._storage.mark_telegram_draft_committed(draft.id, scheduled_post_id=record.id)
                async with self._publish_lock:
                    stats = await self._publisher.publish_single_now(
                        record.id,
                        dry_run=self._dry_run_override,
                    )
                self._planner.render_queue_preview()
            except Exception as exc:
                logger.exception("Failed immediate publish of Telegram draft #%d", draft.id)
                await self._tg.edit_message_text(
                    self._admin_chat_id,
                    msg.message_id,
                    f"❌ Ошибка публикации: {str(exc)[:300]}",
                )
                return

            refreshed = self._storage.get_scheduled_post(record.id) or record
            if stats.posts_published > 0:
                header = f"🚀 Пост #{refreshed.id} опубликован в Threads!"
            elif stats.posts_dry_run > 0:
                header = f"🧪 [DRY-RUN] Пост #{refreshed.id} проверен (без реальной публикации)."
            else:
                err = refreshed.error_message or "не удалось опубликовать"
                header = f"❌ Пост #{refreshed.id} не опубликован: {err}"
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                self._format_post_detail(refreshed, header=header),
            )
            return

        await self._tg.answer_callback_query(callback.id)

    # ------------------------------------------------------------------
    # Queue inspection & management
    # ------------------------------------------------------------------

    async def _handle_queue_action(
        self,
        callback: TelegramCallbackQuery,
        msg: TelegramMessage,
        args: list[str],
    ) -> None:
        if not args:
            await self._tg.answer_callback_query(callback.id)
            return

        action = args[0]
        if action == "list":
            await self._tg.answer_callback_query(callback.id)
            text, kb = self._build_queue_view()
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                text,
                reply_markup=kb,
            )
            return

        if len(args) < 2:
            await self._tg.answer_callback_query(callback.id)
            return

        try:
            post_id = int(args[1])
        except ValueError:
            await self._tg.answer_callback_query(callback.id, text="Неверный ID поста")
            return

        if action == "view":
            record = self._storage.get_scheduled_post(post_id)
            if record is None:
                await self._tg.answer_callback_query(callback.id, text="Пост не найден")
                return
            await self._tg.answer_callback_query(callback.id)
            local_time = self._format_local_dt(record.scheduled_at)
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                self._format_post_detail(
                    record,
                    header=f"📌 Пост #{record.id} | {local_time} | {record.status.value}",
                ),
                reply_markup=self._queue_item_keyboard(record),
            )
            return

        if action == "del":
            cancelled = self._storage.cancel_scheduled_post(post_id)
            self._planner.render_queue_preview()
            if not cancelled:
                await self._tg.answer_callback_query(
                    callback.id,
                    text="Пост уже опубликован или отменен",
                )
                return
            await self._tg.answer_callback_query(callback.id, text=f"Пост #{post_id} удален")
            text, kb = self._build_queue_view(notice=f"🗑 Пост #{post_id} удален из очереди.")
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                text,
                reply_markup=kb,
            )
            return

        if action == "regen":
            await self._tg.answer_callback_query(callback.id, text="Перегенерирую...")
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                f"⏳ Перегенерирую пост #{post_id}...",
            )
            try:
                updated = await self._planner.regenerate_post(post_id)
            except Exception as exc:
                logger.exception("Failed regenerating post #%d from Telegram", post_id)
                await self._tg.edit_message_text(
                    self._admin_chat_id,
                    msg.message_id,
                    f"❌ Не удалось перегенерировать #{post_id}: {str(exc)[:250]}",
                    reply_markup=inline_keyboard([[("⬅ К очереди", "q:list")]]),
                )
                return

            local_time = self._format_local_dt(updated.scheduled_at)
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                self._format_post_detail(
                    updated,
                    header=f"🔄 Пост #{updated.id} обновлен ({local_time})",
                ),
                reply_markup=self._queue_item_keyboard(updated),
            )
            return

        if action == "now":
            await self._tg.answer_callback_query(callback.id, text="Публикую сейчас...")
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                f"⏳ Публикую пост #{post_id} в Threads...",
            )
            try:
                async with self._publish_lock:
                    stats = await self._publisher.publish_single_now(
                        post_id,
                        dry_run=self._dry_run_override,
                    )
                self._planner.render_queue_preview()
            except Exception as exc:
                logger.exception("Failed publishing queued post #%d from Telegram", post_id)
                await self._tg.edit_message_text(
                    self._admin_chat_id,
                    msg.message_id,
                    f"❌ Ошибка публикации #{post_id}: {str(exc)[:250]}",
                    reply_markup=inline_keyboard([[("⬅ К очереди", "q:list")]]),
                )
                return

            refreshed = self._storage.get_scheduled_post(post_id)
            if stats.posts_published > 0:
                header = f"🚀 Пост #{post_id} опубликован в Threads!"
            elif stats.posts_dry_run > 0:
                header = f"🧪 [DRY-RUN] Пост #{post_id} проверен."
            else:
                err = refreshed.error_message if refreshed else "не удалось опубликовать"
                header = f"❌ Пост #{post_id} не опубликован: {err}"
            body = (
                self._format_post_detail(refreshed, header=header)
                if refreshed is not None
                else header
            )
            await self._tg.edit_message_text(
                self._admin_chat_id,
                msg.message_id,
                body,
                reply_markup=inline_keyboard([[("⬅ К очереди", "q:list")]]),
            )
            return

        await self._tg.answer_callback_query(callback.id)

    # ------------------------------------------------------------------
    # Top-level bottom menu handlers
    # ------------------------------------------------------------------

    async def _send_welcome(self) -> None:
        text = (
            "Threads-инбокс готов.\n\n"
            "Просто пришли любой текст или идею, и выбери кнопкой:\n"
            "- В очередь (как есть) или на завтра\n"
            "- Докрутить ИИ (перепишет под Threads и покажет превью)\n"
            "- Опубликовать сейчас\n\n"
            "Для ветки из 2-3 сообщений раздели части строкой ---PART---."
        )
        await self._tg.send_message(self._admin_chat_id, text, reply_markup=_MAIN_MENU)

    async def _send_queue_list(self) -> None:
        text, kb = self._build_queue_view()
        await self._tg.send_message(self._admin_chat_id, text, reply_markup=kb)

    async def _send_status(self) -> None:
        queued = self._storage.list_scheduled_posts(
            statuses=[
                ScheduledPostStatus.QUEUED,
                ScheduledPostStatus.PUBLISHING,
                ScheduledPostStatus.FAILED,
            ],
            limit=50,
        )
        topics = load_topics(self._settings.content_dir)
        fresh_files = sum(
            1
            for topic in topics
            for draft in topic.drafts
            if not self._storage.is_draft_used(draft.content_hash)
        )
        lines: list[str] = [
            "📊 Статус Threads-бота",
            f"Режим: {'DRY-RUN' if self._is_dry_run() else 'LIVE'} | "
            f"Автоплан: {'ВКЛ' if self._settings.auto_plan_daily else 'ВЫКЛ'}",
            f"Лимит в день: {self._settings.max_posts_per_day} | "
            f"Окно: {self._settings.posting_window_start_hour:02d}:00-"
            f"{self._settings.posting_window_end_hour:02d}:00 ({self._settings.timezone})",
            f"В очереди: {len(queued)} | Неиспользованных файлов в content/: {fresh_files}",
        ]
        try:
            token = await self._tokens.get_valid_token()
            stored = self._tokens.load_or_bootstrap()
            profile = await self._threads.get_me(token)
            limit = await self._threads.get_publishing_limit(token)
            days_left = (stored.expires_at - datetime.now(UTC)).days
            lines.extend(
                [
                    f"Аккаунт: @{profile.username} (токен еще ~{days_left} дн.)",
                    f"Квота ответов: {limit.reply_quota_usage}/{limit.reply_quota_total}",
                    f"Квота постов: {limit.post_quota_usage}/{limit.post_quota_total}",
                ]
            )
        except Exception as exc:
            lines.append(f"Threads API недоступен: {str(exc)[:180]}")

        await self._tg.send_message(
            self._admin_chat_id,
            "\n".join(lines),
            reply_markup=_MAIN_MENU,
        )

    async def _plan_tomorrow(self) -> None:
        if self._plan_lock.locked():
            await self._tg.send_message(
                self._admin_chat_id,
                "Планирование уже выполняется, подожди пару секунд.",
                reply_markup=_MAIN_MENU,
            )
            return

        async with self._plan_lock:
            tz = self._settings.zoneinfo()
            tomorrow = datetime.now(UTC).astimezone(tz).date() + timedelta(days=1)
            progress = await self._tg.send_message(
                self._admin_chat_id,
                f"⏳ Собираю план на {tomorrow.isoformat()}...",
                reply_markup=_MAIN_MENU,
            )
            try:
                created = await self._planner.plan_day(target_date=tomorrow)
            except Exception as exc:
                logger.exception("Failed planning tomorrow from Telegram")
                await self._tg.edit_message_text(
                    self._admin_chat_id,
                    progress.message_id,
                    f"❌ Не удалось собрать план: {str(exc)[:250]}",
                )
                return

            if not created:
                await self._tg.edit_message_text(
                    self._admin_chat_id,
                    progress.message_id,
                    f"На {tomorrow.isoformat()} дневной лимит "
                    f"({self._settings.max_posts_per_day}) уже заполнен.",
                    reply_markup=inline_keyboard([[("📋 Открыть очередь", "q:list")]]),
                )
                return

            lines = [f"✅ Запланировано {len(created)} пост(ов) на {tomorrow.isoformat()}:", ""]
            for item in created:
                t_str = item.scheduled_at.astimezone(tz).strftime("%H:%M")
                first_line = item.parts[0].splitlines()[0][:55] if item.parts else ""
                lines.append(f"#{item.id} | {t_str} | {item.topic_slug} | {first_line}")
            await self._tg.edit_message_text(
                self._admin_chat_id,
                progress.message_id,
                _trim_telegram_text("\n".join(lines)),
                reply_markup=inline_keyboard([[("📋 Открыть очередь", "q:list")]]),
            )

    # ------------------------------------------------------------------
    # Rendering & keyboard helpers
    # ------------------------------------------------------------------

    def _draft_keyboard(self, draft: TelegramDraftRecord) -> dict[str, object]:
        ai_label = "🔄 Другой вариант" if draft.mode == "ai" else "✨ Докрутить ИИ"
        queue_label = "✅ В очередь" if draft.mode == "ai" else "✅ В очередь (как есть)"
        return inline_keyboard(
            [
                [(queue_label, f"d:q:{draft.id}"), (ai_label, f"d:ai:{draft.id}")],
                [("📅 На завтра", f"d:t:{draft.id}"), ("⚡ Сейчас", f"d:now:{draft.id}")],
                [("❌ Отмена", f"d:x:{draft.id}")],
            ]
        )

    def _queue_item_keyboard(self, record: ScheduledPostRecord) -> dict[str, object]:
        rows: list[list[tuple[str, str]]] = []
        if record.status in {ScheduledPostStatus.QUEUED, ScheduledPostStatus.FAILED}:
            rows.append(
                [
                    ("⚡ Сейчас", f"q:now:{record.id}"),
                    ("🔄 Перегенерировать", f"q:regen:{record.id}"),
                ]
            )
            rows.append([("🗑 Удалить", f"q:del:{record.id}"), ("⬅ К очереди", "q:list")])
        else:
            rows.append([("⬅ К очереди", "q:list")])
        return inline_keyboard(rows)

    def _build_queue_view(self, *, notice: str | None = None) -> tuple[str, dict[str, object]]:
        items = self._storage.list_scheduled_posts(
            statuses=[
                ScheduledPostStatus.QUEUED,
                ScheduledPostStatus.PUBLISHING,
                ScheduledPostStatus.FAILED,
            ],
            limit=15,
        )
        lines: list[str] = []
        if notice:
            lines.extend([notice, ""])

        if not items:
            lines.append("📋 Очередь пуста. Пришли текст сюда или нажми '📅 План на завтра'.")
            return "\n".join(lines), inline_keyboard([[("🔄 Обновить", "q:list")]])

        lines.append(f"📋 Очередь публикаций ({len(items)}):")
        lines.append("")
        buttons: list[list[tuple[str, str]]] = []
        for item in items:
            local_dt = self._format_local_dt(item.scheduled_at)
            snippet = item.parts[0].splitlines()[0][:50] if item.parts else ""
            status_mark = "⚠️ " if item.status == ScheduledPostStatus.FAILED else ""
            lines.append(f"{status_mark}#{item.id} | {local_dt} | {snippet}")
            btn_label = f"#{item.id} ({local_dt[-5:]}) {snippet[:24]}"
            buttons.append([(btn_label, f"q:view:{item.id}")])

        buttons.append([("🔄 Обновить", "q:list")])
        return _trim_telegram_text("\n".join(lines)), inline_keyboard(buttons)

    def _format_draft_preview(
        self,
        draft: TelegramDraftRecord,
        *,
        notice: str | None = None,
    ) -> str:
        mode_label = "ИИ-вариант" if draft.mode == "ai" else "Как есть"
        lengths = [threads_text_length(part) for part in draft.parts]
        max_len = max(lengths) if lengths else 0
        lines: list[str] = [
            f"📝 Черновик #{draft.id} | {mode_label} | {draft.language} | "
            f"{len(draft.parts)} ч. | {max_len}/{THREADS_MAX_UNITS} симв.",
        ]
        if max_len > THREADS_MAX_UNITS:
            lines.append(
                f"⚠️ Превышен лимит Threads ({THREADS_MAX_UNITS} симв.). "
                "Если отправить как есть, текст обрежется. Лучше нажать '✨ Докрутить ИИ'."
            )
        if notice:
            lines.append(f"⚠️ {notice}")
        lines.append("")
        for idx, part in enumerate(draft.parts, start=1):
            if len(draft.parts) > 1:
                lines.append(f"[{idx}/{len(draft.parts)}]")
            lines.append(part)
            if idx < len(draft.parts):
                lines.append("")
        return _trim_telegram_text("\n".join(lines))

    def _format_post_detail(self, record: ScheduledPostRecord, *, header: str) -> str:
        lines = [header, ""]
        for idx, part in enumerate(record.parts, start=1):
            if len(record.parts) > 1:
                lines.append(f"[{idx}/{len(record.parts)}]")
            lines.append(part)
            if idx < len(record.parts):
                lines.append("")
        if record.error_message:
            lines.extend(["", f"Ошибка: {record.error_message}"])
        return _trim_telegram_text("\n".join(lines))

    def _format_local_dt(self, dt_utc: datetime) -> str:
        return dt_utc.astimezone(self._settings.zoneinfo()).strftime("%d.%m %H:%M")

    def _is_dry_run(self) -> bool:
        return self._settings.dry_run if self._dry_run_override is None else self._dry_run_override

    def _load_offset(self) -> int | None:
        raw = self._storage.get_kv(_OFFSET_KV_KEY)
        if raw is None:
            return None
        try:
            return int(raw)
        except ValueError:
            return None

    def _save_offset(self, offset: int) -> None:
        self._storage.set_kv(_OFFSET_KV_KEY, str(offset))

    @staticmethod
    async def _sleep_or_stop(stop_event: asyncio.Event, seconds: float) -> None:
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=seconds)
        except TimeoutError:
            return
