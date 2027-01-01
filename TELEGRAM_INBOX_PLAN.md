# План и чек-лист: Telegram-инбокс на кнопках для `threads_automation`

Цель: добавлять готовые посты и сырые черновики с телефона или ПК в 2 нажатия через личного Telegram-бота, без Git, без SSH и без ввода команд.

## 1. Конфигурация и модели данных
- [x] Добавить в `src/threads_bot/config.py` настройки: `TELEGRAM_BOT_TOKEN` (`SecretStr | None`), `TELEGRAM_ADMIN_CHAT_ID` (`int | None`), `TELEGRAM_POLL_TIMEOUT_SECONDS` (дефолт 25), метод `telegram_enabled() -> bool` и валидацию (если задан токен, должен быть задан `admin_chat_id`).
- [x] Обновить `.env.example` блоком `Telegram Inbox (optional)` с короткими пояснениями.
- [x] Добавить в `src/threads_bot/models.py` модели для Telegram-черновиков (`TelegramDraftStatus`, `TelegramDraftRecord`).

## 2. Хранилище SQLite (`src/threads_bot/storage.py`)
- [x] Добавить таблицу `bot_kv_state` (`key TEXT PRIMARY KEY, value TEXT, updated_at TEXT`) для сохранения `telegram_update_offset` между рестартами (защита от повторной обработки старых апдейтов).
- [x] Добавить таблицу `telegram_inbox` для pending-черновиков (`id`, `chat_id`, `message_id`, `raw_text`, `parts_json`, `topic_slug`, `angle`, `language`, `mode`, `status`, `scheduled_post_id`, `created_at`, `updated_at`) с CRUD-методами (`create`, `get`, `update_preview`, `mark_committed`, `mark_cancelled`).

## 3. Умное планирование одного поста (`src/threads_bot/planner.py`)
- [x] Добавить метод `schedule_single_post(...)`: находит ближайший свободный слот в активном окне (`09:00-22:00`, с учетом `max_posts_per_day` и `min_post_interval_minutes`). Если сегодня уже нет слотов или лимит выбран, автоматически переносит на завтра (или ближайший свободный день до +14 дней). Поддерживает флаг `prefer_tomorrow=True` для кнопки "На завтра".
- [x] Добавить метод `rewrite_inbox_text(...)`: переписывает сырой текст из Telegram через OpenRouter (`generate_post`) с учетом последних постов (анти-повтор) и выбором нового `PostAngle` при повторном нажатии "Другой вариант".

## 4. Клиент Telegram Bot API (`src/threads_bot/telegram_client.py`)
- [x] Написать легкий строго типизированный async-клиент поверх существующего `httpx` (без новых зависимостей): `get_me`, `get_updates` (long polling), `send_message`, `edit_message_text`, `answer_callback_query`.
- [x] Корректно обрабатывать сетевые таймауты, `409 Conflict` / временные 5xx и не логировать токен бота в URL.

## 5. Логика Telegram-инбокса на кнопках (`src/threads_bot/telegram_inbox.py`)
- [x] Безопасность: жесткий фильтр по `TELEGRAM_ADMIN_CHAT_ID`, сообщения и клики от посторонних молча игнорируются.
- [x] Нижнее постоянное меню (ReplyKeyboard, 3 кнопки): `Очередь`, `Статус`, `План на завтра`.
- [x] Прием любого текста от админа: парсинг частей по `---PART---`, подсчет длины по правилам Threads (`threads_text_length`), автоопределение языка (`ru`/`en`), сохранение в `telegram_inbox` и отправка превью с инлайн-кнопками:
  - `В очередь (как есть)`
  - `Докрутить ИИ`
  - `На завтра (как есть)`
  - `Опубликовать сейчас`
  - `Отмена`
- [x] После `Докрутить ИИ`: обновленное превью с кнопками `В очередь`, `На завтра`, `Другой вариант`, `Опубликовать сейчас`, `Отмена`.
- [x] Управление очередью (`Очередь`): список ближайших запланированных постов + просмотр любого поста с кнопками `Опубликовать сейчас`, `Перегенерировать`, `Удалить`.
- [x] Кнопка `Статус`: аккаунт `@nordeveloper`, срок токена, квоты ответов/постов, число постов в очереди и свежих файлов в `content/`.
- [x] Кнопка `План на завтра`: запускает `planner.plan_day(target_date=tomorrow)` и присылает сводку с временами.
- [x] Потокобезопасность: общая `asyncio.Lock` вокруг `PostPublisher`, чтобы ручная кнопка "Опубликовать сейчас" не сталкивалась с фоновым циклом демона.

## 6. Интеграция в демон, деплой и документацию
- [x] В `src/threads_bot/cli.py`: запускать `TelegramInboxRunner` параллельной async-задачей внутри `threads-bot daemon` (если `settings.telegram_enabled()`), с общим `stop_event` для чистого завершения и общим `publish_lock`. Убедиться, что `post_system.txt` загружается, если включен Telegram.
- [x] В `deploy.sh`: добавить проверку `post_prompt_file_path` и логирование статуса `telegram=...` в шаге валидации.
- [x] В `README.md`: кратко описать настройку `TELEGRAM_BOT_TOKEN` + `TELEGRAM_ADMIN_CHAT_ID`.

## 7. Тесты и финальная проверка
- [x] Написать unit-тесты `tests/test_telegram_inbox.py`:
  - фильтрация чужого `chat_id`
  - прием текста -> `В очередь (как есть)` и `На завтра` (включая перенос на следующий день при заполненном дне)
  - `Докрутить ИИ` + `Другой вариант`
  - `Опубликовать сейчас`
  - `Очередь` -> удаление / перегенерация поста
  - сохранение `telegram_update_offset` в SQLite
- [x] Прогнать `uv run ruff check .`, `uv run mypy src tests`, `uv run pytest`.
- [x] Отметить все пункты чек-листа `[x]` и проверить `bash -n deploy.sh` на сервере.
