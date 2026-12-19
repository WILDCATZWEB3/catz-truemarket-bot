#!/usr/bin/env bash
# Start the True Markets Telegram bot. Requires TRUEMARKET_BOT_TOKEN.
set -euo pipefail
cd "$(dirname "$0")"
if [ -d .venv ]; then
  PY=.venv/bin/python
else
  PY=python3
fi
if [ -z "${TRUEMARKET_BOT_TOKEN:-}" ]; then
  echo "TRUEMARKET_BOT_TOKEN is not set" >&2
  exit 1
fi
exec "$PY" bot.py
