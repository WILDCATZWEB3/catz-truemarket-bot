# True Markets Orderbook Arena Telegram bot

Limit-order trading bot for the 20 True Markets Orderbook Arena tokenized-stock books.
Dry-run (paper) mode is ON by default and uses live True Markets prices.

## Commands
- /start, /help
- /markets [10x|all]
- /buy <symbol> <usd> [price] (limit; default price = live price)
- /sell <symbol> <qty|all> [price] (limit)
- /msell <symbol> <qty|all> (market)
- /orders, /cancel <id|all>, /balance, /positions, /stats
- /auto start <symbol> <usd_per_trade> [delay_sec=120] [max_cycles=0]
- /auto stop [symbol|all], /auto status
- /stop emergency kill switch
- /mode [dry|live] (live needs an API key + confirmation button)
- /limits, /setlimit <max_order|max_vol|max_loss> <usd>

## Run locally
    python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
    .venv/bin/python verify.py
    TRUEMARKET_BOT_TOKEN=... DRY_RUN=true ./run.sh

## Notes
- True Markets blocks tokenized stocks in the US and UK; deploy in an allowed region (render.yaml uses Frankfurt).
- SNDKC's CeFi listing was tradeable=false when checked on Dec 19, 2026; the bot refuses buys on untradeable books.
- Live trading has not been exercised against the real API (no API key yet).
