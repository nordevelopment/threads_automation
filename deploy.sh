#!/bin/bash
# Server-side deploy of what is pushed to origin/main. Runs as root on the server:
#   /var/www/threads_automation/deploy.sh
#   ssh nordev-server /var/www/threads_automation/deploy.sh
#
# .env, data/ (SQLite DB + queue preview) and .venv/ live next to the checkout and are
# gitignored, so the reset and clean below never touch them.
set -euo pipefail

# Wrap in main() so bash loads the whole script into memory before `git reset --hard`
# can overwrite deploy.sh on disk mid-run.
main() {
    export PATH="/root/.local/bin:/usr/local/bin:$PATH"

    local APP_NAME="threads-bot"
    local PROJECT_DIR="/var/www/threads_automation"
    local BRANCH="main"

    local VENV="$PROJECT_DIR/.venv"
    local UNIT="/etc/systemd/system/$APP_NAME.service"
    local DROPIN_DIR="/etc/systemd/system/$APP_NAME.service.d"

    local GREEN='\033[0;32m'
    local RED='\033[0;31m'
    local BLUE='\033[0;34m'
    local YELLOW='\033[1;33m'
    local NC='\033[0m'

    fail() { echo -e "${RED}$*${NC}" >&2; exit 1; }

    [ "$(id -u)" -eq 0 ] || fail "Run as root on the server: ssh nordev-server $PROJECT_DIR/deploy.sh"
    cd "$PROJECT_DIR" || fail "Error: $PROJECT_DIR not found"

    echo -e "${GREEN}--- Deployment started: $APP_NAME ---${NC}"

    echo -e "${GREEN}1. Checking prerequisites...${NC}"
    command -v uv >/dev/null 2>&1 || fail "uv not found in PATH ($PATH)"
    [ -f .env ] || fail ".env is missing at $PROJECT_DIR/.env (see README.md)"
    tr -d '\r' < .env | grep -Eq '^OPENROUTER_API_KEY=[^[:space:]]+' \
        || fail "OPENROUTER_API_KEY in .env is empty"
    if [ ! -f data/threads_bot.db ] && ! tr -d '\r' < .env | grep -Eq '^THREADS_ACCESS_TOKEN=[^[:space:]]+'; then
        fail "Neither data/threads_bot.db nor THREADS_ACCESS_TOKEN in .env is present"
    fi

    git config core.filemode false

    echo -e "${GREEN}2. Pulling origin/$BRANCH...${NC}"
    local BEFORE AFTER
    BEFORE=$(git rev-parse --short HEAD)
    git fetch origin "$BRANCH"
    git reset --hard "origin/$BRANCH"
    git clean -fd
    AFTER=$(git rev-parse --short HEAD)
    echo "$BEFORE -> $AFTER"

    echo -e "${GREEN}3. Fixing permissions...${NC}"
    chmod 600 .env
    chmod +x deploy.sh
    mkdir -p data

    echo -e "${BLUE}4. Installing dependencies with uv...${NC}"
    uv sync --frozen --no-dev

    # The running daemon keeps the previous code in memory: a broken config or prompt
    # stops the deploy here, before restarting the service.
    echo -e "${BLUE}5. Validating settings, prompts, and topics...${NC}"
    "$VENV/bin/python" - <<'PY' || fail "Config validation failed; the previous daemon is still running"
from threads_bot.config import Settings
from threads_bot.content_loader import load_topics

s = Settings()
if s.enable_auto_reply and not s.prompt_file_path.exists():
    raise FileNotFoundError(f"Missing reply prompt: {s.prompt_file_path}")
if (s.auto_plan_daily or s.telegram_enabled()) and not s.post_prompt_file_path.exists():
    raise FileNotFoundError(f"Missing post prompt: {s.post_prompt_file_path}")
topics = load_topics(s.content_dir)
print(
    f"Config OK (model={s.openrouter_model}, dry_run={s.dry_run}, "
    f"auto_reply={s.enable_auto_reply}, auto_post={s.enable_auto_post}, "
    f"auto_plan={s.auto_plan_daily}, telegram={s.telegram_enabled()}, topics={len(topics)})"
)
PY

    echo -e "${GREEN}6. Installing the systemd unit...${NC}"
    local NEED_RELOAD=0
    if [ -d "$DROPIN_DIR" ]; then
        rm -rf "$DROPIN_DIR"
        NEED_RELOAD=1
        echo "removed obsolete drop-in $DROPIN_DIR"
    fi
    if ! cmp -s deploy/threads-bot.service "$UNIT"; then
        install -m 644 deploy/threads-bot.service "$UNIT"
        NEED_RELOAD=1
        echo "unit updated"
    fi
    if [ "$NEED_RELOAD" -eq 1 ]; then
        systemctl daemon-reload
    fi
    systemd-analyze verify "$UNIT" || fail "systemd unit verification failed"
    systemctl enable "$APP_NAME" >/dev/null 2>&1

    echo -e "${YELLOW}7. Restarting $APP_NAME...${NC}"
    systemctl restart "$APP_NAME"
    local INVOCATION_ID
    INVOCATION_ID=$(systemctl show -p InvocationID --value "$APP_NAME")

    for _ in $(seq 1 15); do
        if ! systemctl is-active --quiet "$APP_NAME"; then
            echo -e "${RED}--- $APP_NAME stopped unexpectedly. Last log lines: ---${NC}" >&2
            journalctl -u "$APP_NAME" -n 30 --no-pager >&2
            exit 1
        fi
        if [ -n "$INVOCATION_ID" ] && journalctl _SYSTEMD_INVOCATION_ID="$INVOCATION_ID" --no-pager 2>/dev/null | grep -q "Unified daemon started"; then
            echo -e "${GREEN}--- Deployment finished: $AFTER is active ---${NC}"
            journalctl _SYSTEMD_INVOCATION_ID="$INVOCATION_ID" -n 10 --no-pager
            exit 0
        fi
        sleep 1
    done

    echo -e "${RED}--- $APP_NAME did not report startup within 15 s. Last log lines: ---${NC}" >&2
    journalctl -u "$APP_NAME" -n 30 --no-pager >&2
    exit 1
}

main "$@"
