# Threads Auto-Reply Bot

Автономный Python-воркер для автоответов на комментарии под своими постами в Threads через официальный Threads API (`graph.threads.com/v1.0`) и OpenRouter.

## Возможности
- Читает полные ветки комментариев (`/{post_id}/conversation`), восстанавливает контекст диалога (пост + цепочка родительских комментов).
- Публикует ответы в 2 шага (`POST /me/threads` -> опрос статуса `FINISHED` -> `POST /me/threads_publish`) с восстановлением незавершенных контейнеров после рестарта.
- Хранит состояние и 60-дневный токен в SQLite (WAL) и автоматически обновляет токен через `th_refresh_token`.
- Защиты: пропуск своих комментов, пропуск веток с уже данным ответом в Threads, лимит глубины диалога (`MAX_BOT_REPLIES_PER_BRANCH`), контроль квоты API, `[SKIP]` для спама/мусора, `DRY_RUN=true` по умолчанию.

## 1. Настройка Meta for Developers (без App Review для своего аккаунта)
1. Создай приложение на https://developers.facebook.com -> кейс **Access the Threads API**.
2. Включи scopes: `threads_basic`, `threads_content_publish`, `threads_read_replies`, `threads_manage_replies`.
3. В **App roles -> Roles** добавь свой Threads-аккаунт как **Threads Tester** и прими приглашение в Threads (**Settings -> Website permissions -> Invites**).
4. Убедись, что профиль Threads публичный.
5. Получи начальный токен (через Threads User Token Generator в кабинете или OAuth flow) и скопируй **Threads App Secret**.

## 2. Локальная установка
```powershell
uv sync
Copy-Item .env.example .env
```
Заполни в `.env`:
- `THREADS_APP_SECRET`
- `OPENROUTER_API_KEY`
- (опционально) `THREADS_ACCESS_TOKEN`, если сразу вставляешь уже полученный 60-дневный токен

Если у тебя 1-часовой short-lived токен, обменяй его на 60-дневный и сохрани в SQLite:
```powershell
uv run threads-bot auth-exchange
```

Проверь токен и квоту:
```powershell
uv run threads-bot token-status
```

## 3. Первый запуск (безопасный чеклист)
1. Пометь все старые комменты как обработанные, чтобы бот не начал отвечать на прошлую неделю:
   ```powershell
   uv run threads-bot seed
   ```
2. Проверь генерацию ответов в холостом режиме (ничего не публикуется):
   ```powershell
   uv run threads-bot run-once --dry-run
   ```
3. Подкрути тон и правила в `prompts/reply_system.txt`.
4. Запусти реальный проход:
   ```powershell
   uv run threads-bot run-once --live
   ```

## 4. Деплой на Linux VPS (`systemd`)
```bash
git clone <repo> /opt/threads_automation
cd /opt/threads_automation
uv sync --no-dev
cp .env.example .env
# заполнить .env, выставить DRY_RUN=false после проверки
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
