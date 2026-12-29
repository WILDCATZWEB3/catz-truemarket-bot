# CATZ True Markets Orderbook Arena Telegram Bot

Limit-order trading bot for the 20 True Markets Orderbook Arena tokenized-stock books.
Dry-run (paper) mode is ON by default and uses live True Markets CeFi EBBO websocket quotes.

## Key Features
- **Maker-First Auto-Quoting (default):** Places passive resting limit bids (at/below best bid, never crossing ask) and resting limit sells (at/above best ask, never crossing bid) with BBO-drift cancel-and-requote to earn 3× Arena maker points. Toggleable per user between **Maker-First** and **Taker / Fast** in the Auto Trade UI or via `/auto mode maker|taker`.
- **Restart Persistence & Graceful Shutdown:** Persists active auto-loop configs, held loop positions, and kill-switch state in SQLite (`/data/truemarket.db`). Handles `SIGTERM`/`SIGINT` cleanly by stopping loops (preserving state), canceling open resting orders across all engines, flushing to disk, and resuming safely on restart without duplicating orders.
- **Hardened Multi-User BYO-Key Mode:** Per-user API keys are encrypted with a dedicated `KEY_ENCRYPTION_SECRET` (with automatic one-way migration from legacy bot-token encryption), protected by per-user submission rate limiting, and require explicit live-mode confirmation (showing active safety caps) before trading real funds.

## Maker-First timing and rotation
- Maker-First buys rest at the best bid or one tick inside the spread, without crossing the ask.
- Balanced and Safe buys wait up to 3 minutes during regular US market hours and 5 minutes outside them; Fast buys wait 2 and 3 minutes respectively. Orders still reprice when another order beats them.
- Maker sells wait up to 2 minutes during regular hours and 3 minutes outside them (Fast: 90 seconds and 2 minutes), before the existing closing-sell fallback.
- A buy that fills partially moves to the selling step after 10 seconds if at least $1 has filled.
- Maker rotation refreshes its choice before every buy and only uses pairs that traded within the last hour with a spread of at most 10 bps. If none qualify, it waits.
- After a restart, leftover automatic live orders are canceled and any filled inventory is closed before new buys. Manual orders are not recovered by this process.

## Commands
- `/start`, `/help`
- `/markets [10x|all]`
- `/buy <symbol> <usd> [price]` (limit; default price = live best ask)
- `/sell <symbol> <qty|all> [price]` (limit)
- `/msell <symbol> <qty|all>` (market)
- `/orders`, `/cancel <id|all>`, `/balance`, `/positions`, `/volume`, `/stats`
- `/auto` (button picker with Maker-First / Taker toggle)
- `/auto mode <maker|taker>`
- `/auto [start] <symbol> <usd_per_trade> [delay_sec=120] [max_cycles=0] [maker|taker]`
- `/auto stop [symbol|all]`, `/auto status`
- `/stop` emergency kill switch (persisted across restarts)
- `/connect`, `/disconnect` (BYO API key management)
- `/mode [dry|live]` (live requires an API key + explicit confirmation)
- `/limits`, `/setlimit <max_order|max_vol|max_loss> <usd>`
  - Default maximum order: $500 per user. Default buy and auto-trade buttons: $5, $10, $20, $30, $50, $100.
  - Default and maximum daily trading volume: $200,000 per user (UTC day). Users can set a lower daily limit.

## Run locally
```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python verify.py
TRUEMARKET_BOT_TOKEN=... KEY_ENCRYPTION_SECRET=... DRY_RUN=true ./run.sh
```

## Notes
- True Markets blocks tokenized stocks in the US and UK; deploy in an allowed region (`render.yaml` uses Frankfurt).
- Set `OWNER_TELEGRAM_USER_ID` and `KEY_ENCRYPTION_SECRET` (`generateValue: true` in `render.yaml`) when deploying to Render.
- SNDKC's CeFi listing was `tradeable=false` when checked on Dec 19, 2026; the bot refuses buys on untradeable books.
- Live trading should be verified with small order sizes first after configuring a real True Markets API key.
