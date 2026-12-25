#!/usr/bin/env python3
"""Idempotent migration tool: merges one or more local SQLite DBs into PostgreSQL (or another Store).

Usage:
    DATABASE_URL="postgresql://...?sslmode=require" python migrate_to_postgres.py \
        /workspace/catz-truemarket-bot-data/truemarket.db \
        /workspace/catz-truemarket-bot/truemarket.db

Optional:
    --pg-schema truemarket   (or PG_SCHEMA env var) to isolate tables in a dedicated schema.
"""
from __future__ import annotations

import argparse
import os
import sqlite3
import sys
from pathlib import Path

from store import Store

TABLES = (
    "users",
    "bot_users",
    "user_daily_activity",
    "orders",
    "cycles",
    "auto_loops",
    "settings",
    "referral_codes",
    "referrals",
    "user_preferences",
)


def _sqlite_rows(con: sqlite3.Connection, table: str) -> list[dict]:
    exists = con.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    if not exists:
        return []
    return [dict(r) for r in con.execute(f"SELECT * FROM {table}").fetchall()]


def migrate_sqlite_into_store(sqlite_paths: list[str | Path], dst: Store) -> dict[str, int]:
    """Copy and merge all rows from sqlite_paths (oldest -> newest) into dst idempotently."""
    with dst._lock:
        c = dst.conn
        existing_cycles: set[tuple] = set()
        for r in c.execute(
            "SELECT user_id, mode, symbol, buy_order_id, sell_order_id, created_at FROM cycles"
        ).fetchall():
            existing_cycles.add((
                str(r["user_id"]),
                str(r["mode"]),
                str(r["symbol"]),
                r["buy_order_id"],
                r["sell_order_id"],
                round(float(r["created_at"]), 6),
            ))

        for sp in sqlite_paths:
            p = Path(sp)
            if not p.exists():
                continue
            src = sqlite3.connect(str(p))
            src.row_factory = sqlite3.Row
            try:
                for r in _sqlite_rows(src, "users"):
                    c.execute(
                        "INSERT INTO users(user_id, key_id, encrypted_key, connected_at, updated_at) "
                        "VALUES(?,?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET "
                        "key_id=CASE WHEN excluded.updated_at >= users.updated_at THEN excluded.key_id ELSE users.key_id END, "
                        "encrypted_key=CASE WHEN excluded.updated_at >= users.updated_at THEN excluded.encrypted_key ELSE users.encrypted_key END, "
                        "connected_at=MIN(users.connected_at, excluded.connected_at), "
                        "updated_at=MAX(users.updated_at, excluded.updated_at)",
                        (str(r["user_id"]), r["key_id"], r["encrypted_key"],
                         float(r["connected_at"]), float(r["updated_at"])),
                    )

                for r in _sqlite_rows(src, "bot_users"):
                    c.execute(
                        "INSERT INTO bot_users(user_id, username, first_name, first_seen, last_seen, interaction_count) "
                        "VALUES(?,?,?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET "
                        "username=COALESCE(excluded.username, bot_users.username), "
                        "first_name=COALESCE(excluded.first_name, bot_users.first_name), "
                        "first_seen=MIN(bot_users.first_seen, excluded.first_seen), "
                        "last_seen=MAX(bot_users.last_seen, excluded.last_seen), "
                        "interaction_count=MAX(bot_users.interaction_count, excluded.interaction_count)",
                        (str(r["user_id"]), r.get("username"), r.get("first_name"),
                         float(r["first_seen"]), float(r["last_seen"]), int(r.get("interaction_count") or 0)),
                    )

                for r in _sqlite_rows(src, "user_daily_activity"):
                    c.execute(
                        "INSERT INTO user_daily_activity(user_id, day, interactions) VALUES(?,?,?) "
                        "ON CONFLICT(user_id, day) DO UPDATE SET "
                        "interactions=MAX(user_daily_activity.interactions, excluded.interactions)",
                        (str(r["user_id"]), str(r["day"]), int(r.get("interactions") or 1)),
                    )

                for r in _sqlite_rows(src, "orders"):
                    c.execute(
                        "INSERT INTO orders("
                        "id, user_id, mode, symbol, side, type, price, qty, filled_qty, avg_price, "
                        "fee, status, liquidity, source, realized_pnl, points, note, created_at, "
                        "updated_at, maker_notional, requote_count"
                        ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(id) DO UPDATE SET "
                        "filled_qty=CASE WHEN excluded.updated_at >= orders.updated_at THEN excluded.filled_qty ELSE orders.filled_qty END, "
                        "avg_price=CASE WHEN excluded.updated_at >= orders.updated_at THEN excluded.avg_price ELSE orders.avg_price END, "
                        "fee=CASE WHEN excluded.updated_at >= orders.updated_at THEN excluded.fee ELSE orders.fee END, "
                        "status=CASE WHEN excluded.updated_at >= orders.updated_at THEN excluded.status ELSE orders.status END, "
                        "liquidity=CASE WHEN excluded.updated_at >= orders.updated_at THEN excluded.liquidity ELSE orders.liquidity END, "
                        "realized_pnl=CASE WHEN excluded.updated_at >= orders.updated_at THEN excluded.realized_pnl ELSE orders.realized_pnl END, "
                        "points=CASE WHEN excluded.updated_at >= orders.updated_at THEN excluded.points ELSE orders.points END, "
                        "note=CASE WHEN excluded.updated_at >= orders.updated_at THEN excluded.note ELSE orders.note END, "
                        "maker_notional=COALESCE(excluded.maker_notional, orders.maker_notional), "
                        "requote_count=MAX(orders.requote_count, excluded.requote_count), "
                        "updated_at=MAX(orders.updated_at, excluded.updated_at)",
                        (
                            str(r["id"]), str(r.get("user_id", "0")), str(r["mode"]), str(r["symbol"]),
                            str(r["side"]), str(r["type"]), r.get("price"), str(r["qty"]),
                            str(r.get("filled_qty", "0")), r.get("avg_price"), str(r.get("fee", "0")),
                            str(r["status"]), r.get("liquidity"), str(r.get("source", "manual")),
                            r.get("realized_pnl"), r.get("points"), r.get("note"),
                            float(r["created_at"]), float(r["updated_at"]),
                            r.get("maker_notional"), int(r.get("requote_count") or 0),
                        ),
                    )

                for r in _sqlite_rows(src, "cycles"):
                    sig = (
                        str(r.get("user_id", "0")),
                        str(r["mode"]),
                        str(r["symbol"]),
                        r.get("buy_order_id"),
                        r.get("sell_order_id"),
                        round(float(r["created_at"]), 6),
                    )
                    if sig in existing_cycles:
                        continue
                    existing_cycles.add(sig)
                    c.execute(
                        "INSERT INTO cycles("
                        "user_id, mode, symbol, buy_order_id, sell_order_id, qty, buy_price, "
                        "sell_price, pnl, points, status, created_at, requote_count, spread_bps"
                        ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            str(r.get("user_id", "0")), str(r["mode"]), str(r["symbol"]),
                            r.get("buy_order_id"), r.get("sell_order_id"), r.get("qty"),
                            r.get("buy_price"), r.get("sell_price"), r.get("pnl"), r.get("points"),
                            str(r["status"]), float(r["created_at"]),
                            int(r.get("requote_count") or 0), r.get("spread_bps"),
                        ),
                    )

                for r in _sqlite_rows(src, "auto_loops"):
                    c.execute(
                        "INSERT INTO auto_loops("
                        "user_id, symbol, mode, usd_per_trade, delay_sec, max_cycles, cycles_done, "
                        "strategy, position_qty, buy_price, chat_id, active, updated_at, rotate_top_n, current_symbol"
                        ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(user_id, symbol) DO UPDATE SET "
                        "mode=CASE WHEN excluded.updated_at >= auto_loops.updated_at THEN excluded.mode ELSE auto_loops.mode END, "
                        "usd_per_trade=CASE WHEN excluded.updated_at >= auto_loops.updated_at THEN excluded.usd_per_trade ELSE auto_loops.usd_per_trade END, "
                        "delay_sec=CASE WHEN excluded.updated_at >= auto_loops.updated_at THEN excluded.delay_sec ELSE auto_loops.delay_sec END, "
                        "max_cycles=CASE WHEN excluded.updated_at >= auto_loops.updated_at THEN excluded.max_cycles ELSE auto_loops.max_cycles END, "
                        "cycles_done=MAX(auto_loops.cycles_done, excluded.cycles_done), "
                        "strategy=CASE WHEN excluded.updated_at >= auto_loops.updated_at THEN excluded.strategy ELSE auto_loops.strategy END, "
                        "position_qty=CASE WHEN excluded.updated_at >= auto_loops.updated_at THEN excluded.position_qty ELSE auto_loops.position_qty END, "
                        "buy_price=CASE WHEN excluded.updated_at >= auto_loops.updated_at THEN excluded.buy_price ELSE auto_loops.buy_price END, "
                        "chat_id=COALESCE(excluded.chat_id, auto_loops.chat_id), "
                        "active=CASE WHEN excluded.updated_at >= auto_loops.updated_at THEN excluded.active ELSE auto_loops.active END, "
                        "rotate_top_n=CASE WHEN excluded.updated_at >= auto_loops.updated_at THEN excluded.rotate_top_n ELSE auto_loops.rotate_top_n END, "
                        "current_symbol=CASE WHEN excluded.updated_at >= auto_loops.updated_at THEN excluded.current_symbol ELSE auto_loops.current_symbol END, "
                        "updated_at=MAX(auto_loops.updated_at, excluded.updated_at)",
                        (
                            str(r["user_id"]), str(r["symbol"]), str(r["mode"]), str(r["usd_per_trade"]),
                            float(r["delay_sec"]), int(r.get("max_cycles") or 0), int(r.get("cycles_done") or 0),
                            str(r.get("strategy", "maker")), str(r.get("position_qty", "0")),
                            r.get("buy_price"), r.get("chat_id"), int(r.get("active", 1)),
                            float(r["updated_at"]), int(r.get("rotate_top_n") or 0), r.get("current_symbol"),
                        ),
                    )

                for r in _sqlite_rows(src, "settings"):
                    c.execute(
                        "INSERT INTO settings(key, value) VALUES(?,?) "
                        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (str(r["key"]), str(r["value"])),
                    )

                for r in _sqlite_rows(src, "referral_codes"):
                    c.execute(
                        "INSERT INTO referral_codes(user_id, code, created_at, updated_at) "
                        "VALUES(?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET "
                        "code=excluded.code, updated_at=MAX(referral_codes.updated_at, excluded.updated_at)",
                        (str(r["user_id"]), str(r["code"]), float(r["created_at"]), float(r["updated_at"])),
                    )

                for r in _sqlite_rows(src, "referrals"):
                    c.execute(
                        "INSERT INTO referrals(referred_user_id, referrer_user_id, code_used, created_at) "
                        "VALUES(?,?,?,?) ON CONFLICT(referred_user_id) DO NOTHING",
                        (str(r["referred_user_id"]), str(r["referrer_user_id"]),
                         str(r["code_used"]), float(r["created_at"])),
                    )

                for r in _sqlite_rows(src, "user_preferences"):
                    c.execute(
                        "INSERT INTO user_preferences("
                        "user_id, leaderboard_public, loop_alerts, daily_recap, recap_last_sent_day, "
                        "active_preset, inventory_skew_enabled, menu_layout, menu_buttons_json, "
                        "quick_sizes_json, auto_rotate_top_n, updated_at"
                        ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(user_id) DO UPDATE SET "
                        "leaderboard_public=excluded.leaderboard_public, "
                        "loop_alerts=excluded.loop_alerts, "
                        "daily_recap=excluded.daily_recap, "
                        "recap_last_sent_day=COALESCE(excluded.recap_last_sent_day, user_preferences.recap_last_sent_day), "
                        "active_preset=excluded.active_preset, "
                        "inventory_skew_enabled=excluded.inventory_skew_enabled, "
                        "menu_layout=excluded.menu_layout, "
                        "menu_buttons_json=excluded.menu_buttons_json, "
                        "quick_sizes_json=excluded.quick_sizes_json, "
                        "auto_rotate_top_n=excluded.auto_rotate_top_n, "
                        "updated_at=MAX(user_preferences.updated_at, excluded.updated_at)",
                        (
                            str(r["user_id"]), int(r.get("leaderboard_public") or 0),
                            int(r.get("loop_alerts", 1)), int(r.get("daily_recap", 1)),
                            r.get("recap_last_sent_day"), r.get("active_preset"),
                            int(r.get("inventory_skew_enabled", 1)), str(r.get("menu_layout", "trader")),
                            r.get("menu_buttons_json"), r.get("quick_sizes_json"),
                            int(r.get("auto_rotate_top_n") or 3), float(r["updated_at"]),
                        ),
                    )
            finally:
                src.close()

        if dst.backend == "postgres":
            c.execute(
                "SELECT setval(pg_get_serial_sequence('cycles', 'id'), "
                "COALESCE((SELECT MAX(id) FROM cycles), 1), true)"
            )
        c.commit()

        counts: dict[str, int] = {}
        for t in TABLES:
            counts[t] = int(c.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] or 0)
        return counts


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Migrate local SQLite DB(s) into PostgreSQL")
    parser.add_argument("sqlite_paths", nargs="*", help="SQLite DB paths in oldest-to-newest order")
    parser.add_argument("--pg-url", default=os.environ.get("DATABASE_URL", ""), help="Target PostgreSQL URL")
    parser.add_argument("--pg-schema", default=os.environ.get("PG_SCHEMA", ""), help="Optional target Postgres schema")
    args = parser.parse_args(argv)

    pg_url = args.pg_url.strip()
    if not pg_url:
        print("Error: set DATABASE_URL or pass --pg-url", file=sys.stderr)
        return 2

    sources = args.sqlite_paths or [
        "/workspace/catz-truemarket-bot-data/truemarket.db",
        "/workspace/catz-truemarket-bot/truemarket.db",
    ]
    dst = Store(database_url=pg_url, pg_schema=args.pg_schema or None)
    try:
        counts = migrate_sqlite_into_store(sources, dst)
        print("Migration complete. Row counts:")
        for t, n in counts.items():
            print(f"  {t}: {n}")
    finally:
        dst.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
