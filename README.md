# Threads Auto-Reply & Auto-Posting Bot

Автономный Python-воркер для `@nordeveloper` в Threads через официальный Threads API (`graph.threads.com/v1.0`) и OpenRouter.

## Возможности
- **Автоответы на комментарии:** читает полные ветки (`/{post_id}/conversation`), восстанавливает контекст диалога, фильтрует спам (`[SKIP]`), не отвечает на свои и уже отвеченные комменты, держит лимит глубины диалога.
- **Автопостинг по темам и черновикам:**
  - Папки категорий в `content/<topic>/` (`_topic.md` + любые `.md`/`.txt` черновики внутри).
  - Генерация дневной пачки (`plan-day`): сначала забирает свежие черновики (и переносит использованные в `_used/`), остаток добивает генерацией по темам с миксом форматов (одиночные посты + короткие ветки на 2-3 сообщения), миксом RU/EN и памятью последних 40 постов против повторов.
  - Очередь в SQLite + превью в `data/queue_preview.md`, можно отменить или перегенерировать любой пост до публикации.
  - Публикация в активном окне часов (`09:00-22:00`, `Asia/Yerevan`) со случайным джиттером и crash-recovery даже посередине ветки из 3 сообщений.
- **Автообновление токена:** 60-дневный токен хранится в SQLite и сам продлевается через `th_refresh_token`.

## Структура тем и черновиков (`content/`)
Каждая подпапка в `content/` это тема (категория):
- `_topic.md`: настройки темы (`name`, `language: ru|en|mix`, `enabled: true|false`, `weight: 1-10`) и описание, о чем писать.
- Любой другой `.md` или `.txt` файл внутри папки: **черновик** (1 файл = 1 идея/заметка). После попадания в очередь файл переносится в `content/<topic>/_used/`.

## Команды CLI

### Авторизация и статус
```powershell
uv run threads-bot token-status
uv run threads-bot auth-exchange   # если нужен обмен 1-часового токена на 60-дневный
```

### Автопостинг (генерация пачки, просмотр, публикация)
```powershell
# Посмотреть все темы и сколько свежих черновиков лежит в папках
uv run threads-bot topics

# Сгенерировать пачку постов на сегодня (или --date tomorrow, --count 6, --topic crm_dev)
uv run threads-bot plan-day --count 6

# Посмотреть очередь в терминале (и обновить data/queue_preview.md)
uv run threads-bot queue

# Перегенерировать или отменить конкретный пост из очереди
uv run threads-bot queue-regen 3
uv run threads-bot queue-cancel 4

# Проверить публикацию по расписанию в холостую / в боевую
uv run threads-bot publish-due --dry-run
uv run threads-bot publish-due --live

# Опубликовать конкретный пост #1 прямо сейчас (не дожидаясь времени)
uv run threads-bot publish-due --post-id 1 --live
```

### Автоответы и фоновый демон
```powershell
uv run threads-bot seed
uv run threads-bot run-once --dry-run
uv run threads-bot run-once --live

# Постоянный воркер (крутит и автоответы, и публикацию по расписанию)
uv run threads-bot daemon --live
```
Если выставить `AUTO_PLAN_DAILY=true` в `.env`, демон утром сам сгенерирует дневную пачку, если на сегодня еще ничего не запланировано.

### Telegram-инбокс на кнопках (опционально)
Если указать в `.env`:
```env
TELEGRAM_BOT_TOKEN=<токен от @BotFather>
TELEGRAM_ADMIN_CHAT_ID=<твой Telegram user_id>
```
то `threads-bot daemon` автоматически поднимет личный Telegram-бот без команд: просто кидаешь в чат любой текст (или ветку через `---PART---`), а дальше кнопками отправляешь в очередь как есть, докручиваешь через ИИ, публикуешь сразу или управляешь очередью (`Очередь`, `Статус`, `План на завтра`).

## Деплой на Linux VPS (`systemd`)
```bash
git clone <repo> /opt/threads_automation
cd /opt/threads_automation
uv sync --no-dev
cp .env.example .env
# заполнить .env, выставить DRY_RUN=false после тестов
.venv/bin/threads-bot seed
sudo cp deploy/threads-bot.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now threads-bot
sudo journalctl -u threads-bot -f
```

## Разработка и проверки
```powershell
uv run ruff check .
uv run mypy src tests
uv run pytest
```
