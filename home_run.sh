#!/bin/bash
# Checks the companies whose career sites block GitHub's servers (runner: home in companies.yaml).
# Run every 5 minutes by macOS launchd (see com.jobsniper.home.plist). Needs ~/job-sniper/.env with:
#   DISCORD_WEBHOOK_BIG_TECH=...   DISCORD_WEBHOOK_STARTUP=...   DISCORD_WEBHOOK_BOSTON=...
#   RESUME_SKILLS=...  (optional)
cd "$(dirname "$0")" || exit 1
mkdir -p logs
git checkout -q -- state/seen.json 2>/dev/null   # that file belongs to the GitHub runs
git pull -q --rebase --autostash 2>/dev/null     # pick up config changes (companies, filters) from GitHub
set -a; [ -f .env ] && . ./.env; set +a
RUNNER=home STATE_PATH=state/seen_home.json .venv/bin/python sniper.py >> logs/home.log 2>&1
tail -n 2000 logs/home.log > logs/home.log.tmp && mv logs/home.log.tmp logs/home.log
