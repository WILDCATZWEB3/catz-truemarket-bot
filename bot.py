"""True Markets Orderbook Arena Telegram trading bot.

Limit-order manual trading + automated 2-minute buy/sell loop, dry-run by default.
"""
from __future__ import annotations

import asyncio
import secrets
import io
import base64
import html
import json
import logging
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import datetime, timezone
from decimal import Decimal

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, KeyboardButton, ReplyKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.ext import (Application, CallbackQueryHandler, CommandHandler, ContextTypes,
                          MessageHandler, filters)

import rules
from engine import Engine, ROTATE_SYMBOL, STRATEGY_PRESETS, TradeError, maker_share, to_dec, usd
from rules import D, fmt
from store import (
    DEFAULT_MENU_LAYOUT,
    MENU_BUTTON_LABELS,
    MENU_CORE_BUTTONS,
    MENU_OPTIONAL_BUTTONS,
    Store,
)
import pnl_card
import deposit
import withdraw
from tmauth import AuthError, TrueMarketsAuth, load_key_from_env, parse_key_bundle
from tmclient import ARENA_SYMBOLS, LOW_LIQ_SYMBOLS, TMError, TrueMarketsClient

logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("truemarket.bot")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))


def env_bool(name: str, default: bool) -> bool:
    v = os.environ.get(name)
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "on")


def allowed_ids_list_from_env() -> list[int]:
    raw = os.environ.get("ALLOWED_TELEGRAM_USER_IDS", "")
    out: list[int] = []
    for part in raw.replace(";", ",").split(","):
        part = part.strip()
        if part.isdigit():
            uid = int(part)
            if uid not in out:
                out.append(uid)
    return out


def allowed_ids_from_env() -> set[int]:
    return set(allowed_ids_list_from_env())


def is_public_mode() -> bool:
    return env_bool("PUBLIC_MODE", True)


class KeyRateLimitError(AuthError):
    def __init__(self, retry_after: int):
        self.retry_after = max(1, int(retry_after))
        super().__init__(f"Too many API key attempts. Please wait {self.retry_after}s before trying again.")


class KeyRateLimiter:
    """Per-user sliding-window + cooldown rate limiter for API key submission/validation attempts."""

    def __init__(self, max_attempts: int = 5, window_sec: float = 300.0, cooldown_sec: float = 300.0,
                 clock=time.monotonic):
        self.max_attempts = max(1, int(max_attempts))
        self.window_sec = float(window_sec)
        self.cooldown_sec = float(cooldown_sec)
        self._clock = clock
        self._attempts: dict[int, list[float]] = {}
        self._blocked_until: dict[int, float] = {}

    def check_and_record(self, user_id: int) -> None:
        now = self._clock()
        until = self._blocked_until.get(user_id, 0.0)
        if now < until:
            raise KeyRateLimitError(int(until - now) + 1)
        hist = [t for t in self._attempts.get(user_id, []) if now - t < self.window_sec]
        if len(hist) >= self.max_attempts:
            self._blocked_until[user_id] = now + self.cooldown_sec
            self._attempts[user_id] = hist
            raise KeyRateLimitError(int(self.cooldown_sec))
        hist.append(now)
        self._attempts[user_id] = hist


def get_encryption_secrets(application: Application) -> tuple[str, str | None]:
    """Return (primary_secret, legacy_fallback_secret) for encrypting/decrypting user API keys.

    Uses dedicated KEY_ENCRYPTION_SECRET when configured, with the Telegram bot token as a
    one-way migration fallback for previously encrypted records.
    """
    dedicated = (application.bot_data.get("key_encryption_secret")
                 or os.environ.get("KEY_ENCRYPTION_SECRET", "")).strip()
    token = (application.bot_data.get("token") or "").strip()
    if dedicated:
        fallback = token if (token and token != dedicated) else None
        return dedicated, fallback
    if token and not application.bot_data.get("_warned_legacy_enc"):
        application.bot_data["_warned_legacy_enc"] = True
        log.warning("KEY_ENCRYPTION_SECRET is not set; falling back to bot token for key encryption. "
                    "Set KEY_ENCRYPTION_SECRET in production so token rotation does not break saved keys.")
    return token, None


def strategy_label(strategy: str) -> str:
    return "🎯 Maker-First (3× pts)" if strategy == "maker" else "⚡ Taker / Fast"


def owner_user_id(store: Store) -> int | None:
    raw = os.environ.get("OWNER_TELEGRAM_USER_ID", "").strip()
    if raw.isdigit():
        return int(raw)
    env_list = allowed_ids_list_from_env()
    if env_list:
        return env_list[0]
    owner = store.get_setting("owner_id")
    if owner and owner.isdigit():
        return int(owner)
    return None


def is_owner(store: Store, user_id: int) -> bool:
    oid = owner_user_id(store)
    return oid is not None and user_id == oid


# ---------------- access control ----------------
def is_authorized(store: Store, user_id: int) -> bool:
    env_ids = allowed_ids_from_env()
    if env_ids:
        return user_id in env_ids
    owner = store.get_setting("owner_id")
    if owner:
        return user_id == int(owner)
    first = store.get_setting("first_user_id")
    if not first:
        store.set_setting("first_user_id", str(user_id))
        return True
    return user_id == int(first)


_TRACKED_UPDATES: dict[int, None] = {}  # recent Telegram update_ids


async def guard(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    store: Store = context.application.bot_data["store"]
    user = update.effective_user
    chat = update.effective_chat
    if not user or not chat:
        return False
    allowed = _guard_allowed(store, user, chat)
    upd_id = getattr(update, "update_id", None)
    # Commands pass guard twice (handler + group-1 remember_chat); count each Telegram update once.
    fresh = upd_id is None or upd_id not in _TRACKED_UPDATES
    if allowed and fresh:
        if upd_id is not None:
            _TRACKED_UPDATES[upd_id] = None
            if len(_TRACKED_UPDATES) > 2000:
                for k in list(_TRACKED_UPDATES)[:1000]:
                    _TRACKED_UPDATES.pop(k, None)
        try:
            await record_activity_debounced(store, user.id, getattr(user, "username", None),
                                            getattr(user, "first_name", None))
        except Exception as exc:  # noqa: BLE001
            log.warning("activity tracking failed: %s", type(exc).__name__)
    return allowed


ACTIVITY_DEBOUNCE_SEC = 60.0
# user_id -> {"last_write": monotonic, "count": pending interactions, "username", "first_name", "ts": last seen}
_ACTIVITY_PENDING: dict[str, dict] = {}
_ACTIVITY_LOCK = threading.Lock()


def _activity_take_due(uid: str, username: str | None, first_name: str | None, now_mono: float) -> dict | None:
    """Count this interaction. Return the batch to write now, or None if it was buffered."""
    with _ACTIVITY_LOCK:
        st = _ACTIVITY_PENDING.get(uid)
        if st is None:
            # First interaction from this user in this process: write immediately (new users show up at once).
            _ACTIVITY_PENDING[uid] = {"last_write": now_mono, "count": 0, "username": None,
                                      "first_name": None, "ts": None}
            return {"count": 1, "username": username, "first_name": first_name}
        st["count"] += 1
        if username:
            st["username"] = username
        if first_name:
            st["first_name"] = first_name
        st["ts"] = time.time()
        if now_mono - st["last_write"] < ACTIVITY_DEBOUNCE_SEC:
            return None
        batch = {"count": st["count"], "username": st["username"], "first_name": st["first_name"]}
        st.update(last_write=now_mono, count=0, username=None, first_name=None)
        return batch


def _activity_write(store: Store, uid: str, batch: dict) -> None:
    store.record_user_activity(uid, batch.get("username"), batch.get("first_name"), count=int(batch["count"]))


async def record_activity_debounced(store: Store, user_id: int | str, username: str | None = None,
                                   first_name: str | None = None) -> None:
    """Record a user interaction without a cross-region DB write on every tap.

    The first interaction per user per process is written immediately; later ones are buffered and
    written (with their full count) at most once per ACTIVITY_DEBOUNCE_SEC, by the periodic flush,
    before admin analytics is read, or at shutdown. The DB write runs off the event loop.
    """
    uid = str(user_id)
    if not uid or uid in ("0", "None"):
        return
    batch = _activity_take_due(uid, username, first_name, time.monotonic())
    if batch is not None:
        await asyncio.to_thread(_activity_write, store, uid, batch)


def flush_user_activity(store: Store) -> int:
    """Write all buffered interactions. Returns the number of users flushed."""
    batches: list[tuple[str, dict]] = []
    with _ACTIVITY_LOCK:
        for uid, st in _ACTIVITY_PENDING.items():
            if st["count"] > 0:
                batches.append((uid, {"count": st["count"], "username": st["username"],
                                      "first_name": st["first_name"]}))
                st.update(count=0, username=None, first_name=None, last_write=time.monotonic())
    for uid, batch in batches:
        try:
            _activity_write(store, uid, batch)
        except Exception as exc:  # noqa: BLE001
            log.warning("activity flush failed: %s", type(exc).__name__)
    return len(batches)


def _guard_allowed(store: Store, user, chat) -> bool:
    if is_public_mode():
        # Private DM only so users never accidentally paste API keys or trade in a group chat.
        chat_type = getattr(chat, "type", "private")
        if chat_type != "private":
            return False
        return True
    if is_authorized(store, user.id):
        return True
    log.warning("ignored unauthorized user %s", user.id)
    return False


# ---------------- keyboards ----------------
def main_menu(engine: Engine | None = None, owner: bool = True, admin: bool | None = None) -> InlineKeyboardMarkup:
    rows = []
    if engine is not None and not engine.client.has_key:
        rows.append([InlineKeyboardButton("🔑 Connect API Key", callback_data="connect")])
    rows.extend([
        [InlineKeyboardButton("📊 Markets", callback_data="m:all"),
         InlineKeyboardButton("🔥 10× books", callback_data="m:10x")],
        [InlineKeyboardButton("📑 Orders", callback_data="orders"),
         InlineKeyboardButton("💰 Balance", callback_data="balance")],
        [InlineKeyboardButton("💰 Deposit", callback_data="deposit"),
         InlineKeyboardButton("💸 Withdraw", callback_data="withdraw")],
        [InlineKeyboardButton("📦 Positions", callback_data="positions"),
         InlineKeyboardButton("📊 Volume", callback_data="volume")],
        [InlineKeyboardButton("📈 Stats", callback_data="stats"),
         InlineKeyboardButton("⚙️ Limits", callback_data="limits")],
        [InlineKeyboardButton("🔗 Referral", callback_data="referral:refresh"),
         InlineKeyboardButton("🏆 Leaderboard", callback_data="lb:volume:all")],
        [InlineKeyboardButton("🔔 Alerts", callback_data="alerts:view"),
         InlineKeyboardButton("🎛 Presets", callback_data="preset:menu")],
        [InlineKeyboardButton("🎯 Execution", callback_data="exec:all"),
         InlineKeyboardButton("📄 Export CSV", callback_data="export:menu")],
        [InlineKeyboardButton("🤖 Auto Trade", callback_data="auto"),
         InlineKeyboardButton("🛑 Stop Auto", callback_data="autostop")],
        [InlineKeyboardButton("🤖 Auto status", callback_data="autostatus"),
         InlineKeyboardButton("🛑 STOP ALL (kill switch)", callback_data="stop")],
        [InlineKeyboardButton("⚙️ Settings", callback_data="set:main")],
    ])
    if engine is not None and engine.client.has_key and not owner:
        rows.append([InlineKeyboardButton("🔌 Disconnect Key", callback_data="disconnect")])
    # Admin-only analytics. `owner` historically means "uses the server key"; callers pass `admin`
    # explicitly from is_owner(), and the default falls back to `owner` for direct calls.
    if admin if admin is not None else owner:
        rows.append([InlineKeyboardButton("📈 Analytics", callback_data="analytics:overview")])
    return InlineKeyboardMarkup(rows)




def build_main_menu(store: Store, user_id: int | str) -> ReplyKeyboardMarkup:
    """Build the user's personalized persistent Telegram ReplyKeyboardMarkup."""
    enabled = store.get_menu_buttons(user_id)
    rows: list[list[KeyboardButton]] = []
    cur_row: list[KeyboardButton] = []
    for key in enabled:
        label = MENU_BUTTON_LABELS.get(key)
        if not label:
            continue
        cur_row.append(KeyboardButton(label))
        if len(cur_row) == 2:
            rows.append(cur_row)
            cur_row = []
    if cur_row:
        rows.append(cur_row)
    # Core safety & trading buttons are always accessible at the bottom.
    rows.append([KeyboardButton(label) for _, label in MENU_CORE_BUTTONS])
    return ReplyKeyboardMarkup(rows, resize_keyboard=True, is_persistent=True)


main_reply_keyboard = build_main_menu


REPLY_BUTTON_ACTIONS: dict[str, str] = {
    label: key for key, label in [*MENU_CORE_BUTTONS, *MENU_OPTIONAL_BUTTONS]
}


def positions_keyboard(held_symbols: list[str]) -> InlineKeyboardMarkup:
    rows = [[InlineKeyboardButton(f"💸 Sell {s} (limit)", callback_data=f"ps:{s}")] for s in held_symbols]
    rows.append([InlineKeyboardButton("🔄 Refresh", callback_data="positions"),
                 InlineKeyboardButton("🏠 Menu", callback_data="menu")])
    return InlineKeyboardMarkup(rows)


def markets_keyboard(symbols: list[str], which: str = "all", sort_by: str = "maker") -> InlineKeyboardMarkup:
    w = "10x" if which == "10x" else "all"
    sb = sort_by if sort_by in ("maker", "spread", "depth") else "maker"
    rows = [
        [
            InlineKeyboardButton(f"⚡ Best 3×{' ✓' if sb == 'maker' else ''}", callback_data=f"m:{w}:maker"),
            InlineKeyboardButton(f"🎯 Spread{' ✓' if sb == 'spread' else ''}", callback_data=f"m:{w}:spread"),
            InlineKeyboardButton(f"💧 Depth{' ✓' if sb == 'depth' else ''}", callback_data=f"m:{w}:depth"),
        ],
        [
            InlineKeyboardButton(f"All{' ✓' if w == 'all' else ''}", callback_data=f"m:all:{sb}"),
            InlineKeyboardButton(f"10× only{' ✓' if w == '10x' else ''}", callback_data=f"m:10x:{sb}"),
            InlineKeyboardButton("🔄 Refresh", callback_data=f"m:{w}:{sb}"),
        ],
        [
            InlineKeyboardButton("🤖 Auto Trade", callback_data="auto"),
            InlineKeyboardButton("🔄 Auto-Rotate", callback_data="arot:menu"),
        ],
    ]
    row = []
    for s in symbols:
        label = f"{s} 10×" if s in LOW_LIQ_SYMBOLS else s
        row.append(InlineKeyboardButton(label, callback_data=f"s:{s}"))
        if len(row) == 4:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton("🏠 Menu", callback_data="menu")])
    return InlineKeyboardMarkup(rows)


def _effective_quick_sizes(engine: Engine, fallback: list[Decimal]) -> list[Decimal]:
    lim = engine.limits()["max_order"]
    saved = engine.quick_sizes()
    usable = [a for a in saved if a <= lim]
    if usable:
        return usable[:6]
    fb = [a for a in fallback if a <= lim]
    return fb[:6] or [lim]


def _size_rows(buttons: list[InlineKeyboardButton]) -> list[list[InlineKeyboardButton]]:
    # Legacy four-button custom sets are shown as two balanced rows.
    width = 2 if len(buttons) == 4 else 3
    return [buttons[i:i + width] for i in range(0, len(buttons), width)]


def symbol_keyboard(sym: str, engine: Engine) -> InlineKeyboardMarkup:
    amounts = _effective_quick_sizes(engine, list(rules.DEFAULT_QUICK_SIZES))
    rows = _size_rows([InlineKeyboardButton(f"Buy ${fmt(a)}", callback_data=f"b:{sym}:{fmt(a)}") for a in amounts])
    rows.append([InlineKeyboardButton("Sell 50% (limit)", callback_data=f"s50:{sym}"),
                 InlineKeyboardButton("Sell all (limit)", callback_data=f"sa:{sym}")])
    rows.append([InlineKeyboardButton("⚡ Market sell all", callback_data=f"ms:{sym}"),
                 InlineKeyboardButton("🤖 Auto…", callback_data=f"au:{sym}")])
    rows.append([InlineKeyboardButton("⬅️ Markets", callback_data="m:all"),
                 InlineKeyboardButton("🏠 Menu", callback_data="menu")])
    return InlineKeyboardMarkup(rows)


AUTO_MARKETS = ["NVDAC", "TSLAC", "AMZNC", "AAPLC", "GOOGLC", "MSTRC", "METAC", "PLTRC", "SPCXC", "MUC",
                "NVDA", "TSLA", "MSFTC", "AMDC", "HOODC", "QQQ", "SPY", "MSTR", "SNDKC", "ANTC"]
AUTO_SIZES = list(rules.DEFAULT_QUICK_SIZES)
AUTO_DELAYS = [(30, "30s"), (60, "1 min"), (120, "2 min"), (300, "5 min")]


def auto_running_rows(engine: Engine) -> list[list[InlineKeyboardButton]]:
    rows = []
    for j in engine.auto_status():
        rows.append([InlineKeyboardButton(f"🛑 Stop {j['symbol']} auto", callback_data=f"axs:{j['symbol']}")])
    return rows


def preset_buttons_row(engine: Engine) -> list[InlineKeyboardButton]:
    active = engine.active_preset()
    btns = []
    for key in ("safe", "balanced", "fast"):
        label = STRATEGY_PRESETS[key]["label"]
        if active == key:
            label = f"{label} ✓"
        btns.append(InlineKeyboardButton(label, callback_data=f"preset:apply:{key}"))
    return btns


def auto_market_keyboard(engine: Engine) -> InlineKeyboardMarkup:
    strat = engine.auto_strategy()
    rows = [
        preset_buttons_row(engine),
        [InlineKeyboardButton(f"🔄 Auto-Rotate (Top {engine.auto_rotate_top_n()} Active Pairs)", callback_data="arot:menu")],
        [InlineKeyboardButton(f"Execution: {strategy_label(strat)} (switch)", callback_data="amode:toggle")],
        [InlineKeyboardButton(f"⚖️ Maker Skew: {'ON' if engine.inventory_skew_enabled() else 'OFF'} (toggle)", callback_data="askew:toggle")],
    ]
    row = []
    for sym in AUTO_MARKETS:
        row.append(InlineKeyboardButton(sym, callback_data=f"am:{sym}"))
        if len(row) == 4:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows += auto_running_rows(engine)
    rows.append([InlineKeyboardButton("🤖 Auto status", callback_data="autostatus"),
                 InlineKeyboardButton("🏠 Menu", callback_data="menu")])
    return InlineKeyboardMarkup(rows)


def arot_size_keyboard(engine: Engine) -> InlineKeyboardMarkup:
    sizes = _effective_quick_sizes(engine, AUTO_SIZES)
    rows = _size_rows([InlineKeyboardButton("$" + fmt(a), callback_data=f"arot:s:{fmt(a)}") for a in sizes])
    rows.append([InlineKeyboardButton("⬅️ Auto Trade", callback_data="auto"),
                 InlineKeyboardButton("🏠 Menu", callback_data="menu")])
    return InlineKeyboardMarkup(rows)


def arot_delay_keyboard(amt: str) -> InlineKeyboardMarkup:
    rows = [[InlineKeyboardButton(label, callback_data=f"arot:d:{amt}:{sec}") for sec, label in AUTO_DELAYS[:2]],
            [InlineKeyboardButton(label, callback_data=f"arot:d:{amt}:{sec}") for sec, label in AUTO_DELAYS[2:]]]
    rows.append([InlineKeyboardButton("⬅️ Size", callback_data="arot:menu"),
                 InlineKeyboardButton("🏠 Menu", callback_data="menu")])
    return InlineKeyboardMarkup(rows)


def arot_confirm_keyboard(amt: str, delay: str, top_n: int = 3, engine: Engine | None = None) -> InlineKeyboardMarkup:
    strat = engine.auto_strategy() if engine is not None else "maker"
    n_btns = [InlineKeyboardButton(f"Top {n}{' ✓' if n == top_n else ''}", callback_data=f"arot:n:{amt}:{delay}:{n}")
              for n in (2, 3, 4, 5)]
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(f"▶️ Start Auto-Rotate (Top {top_n})", callback_data=f"arot:g:{amt}:{delay}:{top_n}")],
        n_btns,
        [InlineKeyboardButton(f"Mode: {strategy_label(strat)} (switch)", callback_data=f"arot:mode:{amt}:{delay}:{top_n}")],
        [InlineKeyboardButton("⬅️ Delay", callback_data=f"arot:s:{amt}"),
         InlineKeyboardButton("❌ Cancel", callback_data="menu")],
    ])


def auto_size_keyboard(sym: str, engine: Engine) -> InlineKeyboardMarkup:
    sizes = _effective_quick_sizes(engine, AUTO_SIZES)
    rows = _size_rows([InlineKeyboardButton(f"${fmt(a)}", callback_data=f"as:{sym}:{fmt(a)}") for a in sizes])
    rows.append([InlineKeyboardButton("⬅️ Markets", callback_data="auto"),
                 InlineKeyboardButton("🏠 Menu", callback_data="menu")])
    return InlineKeyboardMarkup(rows)


def auto_delay_keyboard(sym: str, amt: str) -> InlineKeyboardMarkup:
    rows = [[InlineKeyboardButton(label, callback_data=f"ad:{sym}:{amt}:{sec}") for sec, label in AUTO_DELAYS[:2]],
            [InlineKeyboardButton(label, callback_data=f"ad:{sym}:{amt}:{sec}") for sec, label in AUTO_DELAYS[2:]]]
    rows.append([InlineKeyboardButton("⬅️ Size", callback_data=f"am:{sym}"),
                 InlineKeyboardButton("🏠 Menu", callback_data="menu")])
    return InlineKeyboardMarkup(rows)


def auto_confirm_keyboard(sym: str, amt: str, delay: str, engine: Engine | None = None) -> InlineKeyboardMarkup:
    strat = engine.auto_strategy() if engine is not None else "maker"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("▶️ Start Auto Trade", callback_data=f"ag:{sym}:{amt}:{delay}")],
        [InlineKeyboardButton(f"Mode: {strategy_label(strat)} (switch)", callback_data=f"amode:confirm:{sym}:{amt}:{delay}")],
        [InlineKeyboardButton("⬅️ Delay", callback_data=f"as:{sym}:{amt}"),
         InlineKeyboardButton("❌ Cancel", callback_data="menu")],
    ])


def auto_running_keyboard(engine: Engine) -> InlineKeyboardMarkup:
    rows = auto_running_rows(engine)
    rows.append([InlineKeyboardButton("🤖 Start another", callback_data="auto"),
                 InlineKeyboardButton("🛑 Stop Auto", callback_data="autostop")])
    rows.append([InlineKeyboardButton("🏠 Menu", callback_data="menu")])
    return InlineKeyboardMarkup(rows)


def delay_label(sec) -> str:
    sec = int(float(sec))
    return f"{sec}s" if sec < 60 else (f"{sec // 60} min" if sec % 60 == 0 else f"{sec // 60}m {sec % 60}s")


def auto_menu_text(engine: Engine) -> str:
    strat = engine.auto_strategy()
    if strat == "maker":
        flow = ("passive limit <b>buy at best bid</b> (never crossing ask) → hold → "
                "passive limit <b>sell at best ask</b> (3× Arena maker points, auto-requoting on BBO drift)")
    else:
        flow = "limit <b>buy at the live ask</b> → hold for the delay → limit <b>sell at the live bid</b>"
    active_p = engine.active_preset()
    p_line = f" · Preset: <b>{STRATEGY_PRESETS[active_p]['label']}</b>" if active_p else ""
    skew_tag = "ON (auto-rebalance)" if engine.inventory_skew_enabled() else "OFF"
    text = (f"<b>🤖 Auto Trade</b> · {mode_tag(engine)}{p_line}\n"
            f"Execution: <b>{strategy_label(strat)}</b> · Maker Skew: <b>{skew_tag}</b>\n\n"
            f"The bot trades by itself: {flow} → repeat until you tap 🛑 Stop Auto.\n\n"
            "<b>Step 1/3:</b> tap a <b>Preset</b> (Safe / Balanced / Fast), start <b>🔄 Auto-Rotate</b> across the top active Arena pairs, "
            "or pick a single market below 👇")
    jobs = engine.auto_status()
    if jobs:
        text += "\n\n" + auto_status_text(engine)
    text += "\n\nOr type: <code>/auto rotate 10 120</code> · <code>/auto TSLAC 10 120</code> · <code>/preset safe|balanced|fast</code>"
    return text


# ---------------- formatting ----------------
def esc(s) -> str:
    return html.escape(str(s))


def mode_tag(engine: Engine) -> str:
    return "🧪 DRY-RUN (paper)" if engine.is_dry else "🔴 LIVE (real funds)"


def order_line(o: dict) -> str:
    px = fmt(o["price"]) if o["price"] else "mkt"
    filled = f" filled {fmt(o['filled_qty'])}" if o["filled_qty"] else ""
    return (f"<code>{esc(o['id'])}</code> {esc(o['side'].upper())} {esc(o['symbol'])} {esc(o['type'])} "
            f"{fmt(o['qty'])} @ {px} · {esc(o['status'])}{filled}")


def order_result(o: dict, engine: Engine) -> str:
    tag = "🧪 " if o["mode"] == "dry" else "🔴 "
    px = o["avg_price"] or o["price"]
    val = (o["filled_qty"] or o["qty"]) * (px or D(0))
    lines = [f"{tag}<b>{esc(o['side'].upper())} {esc(o['symbol'])}</b> ({esc(o['type'])})",
             f"Order <code>{esc(o['id'])}</code> · status <b>{esc(o['status'])}</b>",
             f"Qty {fmt(o['qty'])}" + (f" · price {fmt(o['price'])}" if o["price"] else "")
             + (f" · avg fill {fmt(o['avg_price'])}" if o["avg_price"] else ""),
             f"Value ≈ {usd(val)}"]
    q = o.get("quote")
    if q:
        def f(v):
            return fmt(v) if v else "-"
        lines.append(f"Live book: bid {f(q.get('bid'))} · ask {f(q.get('ask'))} · mid {f(q.get('mid'))}")
        basis = o.get("price_basis")
        if o.get("price") and basis and basis != "market":
            label = "your price" if basis == "explicit" else basis
            lines.append(f"Limit price {fmt(o['price'])} ({label})")
    if o["status"] == "active":
        lines.append("Resting on the book. /orders to track, /cancel " + esc(o["id"]) + " to cancel.")
    return "\n".join(lines)


HELP = """<b>True Markets Arena trading bot</b>

<b>Manual (limit orders)</b>
/markets [10x|all] – the 20 Arena books with live prices
/buy &lt;symbol&gt; &lt;usd&gt; [price] – limit buy (price defaults to live price)
/sell &lt;symbol&gt; &lt;qty|all&gt; [price] – limit sell
/msell &lt;symbol&gt; &lt;qty|all&gt; – market sell
/orders – open orders
/cancel &lt;id|all&gt; – cancel order(s)
/balance · /positions · /volume · /stats

<b>Automation</b>
🤖 Tap <b>Auto Trade</b> below to start with buttons
/auto – open the Auto Trade picker
/auto &lt;symbol&gt; &lt;usd&gt; [delay_sec=120] [max_cycles=0] – start directly
/auto stop [symbol|all] · /auto status
🛑 Stop Auto – stops loops (a held position is sold first)
/stop – emergency kill switch (stops loops, cancels all orders)

<b>Account &amp; Safety</b>
/connect – connect your own True Markets API key (DM only)
/disconnect – remove your saved API key &amp; stop your loops
/mode [dry|live] · /limits · /setlimit &lt;max_order|max_vol|max_loss&gt; &lt;usd&gt;
"""


# ---------------- views ----------------
def _fmt_depth_usd(d: Decimal | None) -> str:
    if d is None or d <= 0:
        return "-"
    v = float(d)
    if v >= 1_000_000:
        return f"$" + f"{v / 1_000_000:.1f}M"
    if v >= 1_000:
        return f"$" + f"{v / 1_000:.1f}K"
    return f"$" + f"{v:.0f}"


async def markets_text(engine: Engine, which: str = "all", sort_by: str = "maker") -> tuple[str, list[str]]:
    w = "10x" if which == "10x" else "all"
    sb = sort_by if sort_by in ("maker", "spread", "depth") else "maker"
    rows = await engine.scan_arena_markets(which=w, sort_by=sb)
    syms = [r["symbol"] for r in rows]
    sort_labels = {"maker": "Best for 3× Maker", "spread": "Tightest Spread", "depth": "Top Depth"}
    scope_label = "10× Books" if w == "10x" else "All 20 Arena Pairs"
    lines = [
        f"<b>📊 Live Market &amp; Spread Scanner</b> · {mode_tag(engine)}",
        f"Filter: <b>{scope_label}</b> · Sort: <b>{sort_labels[sb]}</b>",
        "<pre>SYM     BID      ASK     SPRD   DEPTH",
    ]
    top_picks: list[str] = []
    for r in rows:
        sym = r["symbol"]
        bid_s = f"{r['bid']:.2f}" if r["bid"] is not None else (f"~{r['mid']:.2f}" if r["mid"] is not None else "-")
        ask_s = f"{r['ask']:.2f}" if r["ask"] is not None else ("REST" if r["source"] == "rest" else "-")
        sprd_s = f"{r['spread_bps']:.1f}bp" if r["spread_bps"] is not None else ("OFF" if not r["tradeable"] else "-")
        dep_s = _fmt_depth_usd(r["depth_usd"])
        mark = "⭐" if r["top_maker"] else ("10x" if r["is_10x"] else "")
        if r["top_maker"] and r["is_10x"]:
            mark = "⭐10x"
        lines.append(f"{sym:<7}{bid_s:>8} {ask_s:>8} {sprd_s:>7} {dep_s:>6} {mark}".rstrip())
        if r["top_maker"] and r["spread_bps"] is not None:
            top_picks.append(f"<b>{esc(sym)}</b> ({r['spread_bps']:.1f}bps)")
    lines.append("</pre>")
    if top_picks:
        lines.append("⭐ <b>Best for 3× Maker now:</b> " + " · ".join(top_picks))
    lines.append("10x = low-liquidity book (10× Arena points). Tap a pair to trade or start Auto-Rotate.")
    return "\n".join(lines), syms


async def symbol_text(engine: Engine, sym: str) -> str:
    a = await engine.arena_asset(sym)
    p = await engine.client.price(sym)
    held = await engine.available(sym, "sell")
    badge = " · 🔥 10× low-liquidity book" if sym in LOW_LIQ_SYMBOLS else ""
    chg = f" ({p['change_24h_pct']:+.2f}% 24h)" if p.get("change_24h_pct") is not None else ""
    return (f"<b>{esc(sym)}</b> – {esc(a.get('name', ''))}{badge}\n"
            f"Live price {fmt(p['last'])}{chg}\n"
            f"Tradeable: {'yes' if a.get('tradeable') else 'NO'} · {mode_tag(engine)}\n"
            f"You hold {fmt(max(held, D(0)))} {esc(sym)}\n\n"
            f"Or type: /buy {esc(sym)} 10   /sell {esc(sym)} all   /msell {esc(sym)} all")


async def orders_text(engine: Engine) -> str:
    orders = await engine.open_orders()
    if not orders:
        return f"No open orders. · {mode_tag(engine)}"
    return f"<b>Open orders</b> · {mode_tag(engine)}\n" + "\n".join(order_line(o) for o in orders)


async def balance_text(engine: Engine) -> str:
    if engine.is_dry:
        cash, qty, cost = engine.paper_state()
        res_usdc, _ = engine.paper_reserved()
        lines = [f"<b>Balance</b> · {mode_tag(engine)}",
                 f"USDC total {usd(cash)} · available {usd(cash - res_usdc)}"]
        for s, q in sorted(qty.items()):
            if q > 0:
                lines.append(f"{esc(s)}: {fmt(q)}")
        return "\n".join(lines)
    bals = await engine.client.balances()
    lines = [f"<b>Balance</b> · {mode_tag(engine)}"]
    for b in bals:
        tot = D(str(b.get("total") or 0))
        if tot == 0:
            continue
        venue = b.get("venue") or ""
        lines.append(f"{esc(b.get('symbol'))} ({esc(venue)}): {fmt(tot)} · avail {fmt(D(str(b.get('available') or 0)))}")
    return "\n".join(lines) if len(lines) > 1 else lines[0] + "\nNo balances."


async def positions_view(engine: Engine) -> tuple[str, list[str]]:
    lines = [f"<b>Positions</b> · {mode_tag(engine)}"]
    holdings: dict[str, D] = {}
    cost: dict[str, D] = {}
    tracked_qty: dict[str, D] = {}
    if engine.is_dry:
        _, holdings, cost = engine.paper_state()
    else:
        for b in await engine.client.balances():
            s = str(b.get("symbol", "")).upper()
            if s in ARENA_SYMBOLS:
                holdings[s] = holdings.get(s, D(0)) + D(str(b.get("total") or 0))
        q: dict[str, D] = {}
        c: dict[str, D] = {}
        for o in engine.store.filled_orders_chrono("live"):
            fq = D(o["filled_qty"])
            px = D(o["avg_price"] or o["price"] or 0)
            if o["side"] == "buy":
                q[o["symbol"]] = q.get(o["symbol"], D(0)) + fq
                c[o["symbol"]] = c.get(o["symbol"], D(0)) + fq * px
            else:
                held = q.get(o["symbol"], D(0))
                if held > 0:
                    c[o["symbol"]] = c.get(o["symbol"], D(0)) * max(held - fq, D(0)) / held
                q[o["symbol"]] = max(held - fq, D(0))
        cost = c
        tracked_qty = q
    held_symbols: list[str] = []
    for s, qty in sorted(holdings.items()):
        if qty <= 0:
            continue
        held_symbols.append(s)
        try:
            last = (await engine.quote(s))["mid"]
        except Exception:  # noqa: BLE001
            last = None
        basis_qty = qty if engine.is_dry else tracked_qty.get(s, D(0))
        avg = (cost.get(s, D(0)) / basis_qty) if basis_qty > 0 else None
        line = f"{esc(s)}: {fmt(qty)}"
        if last is not None:
            line += f" · {usd(qty * last)}"
        if avg is not None:
            line += f" · avg {fmt(avg)}"
            if last is not None:
                line += f" · uPnL {usd((last - avg) * min(qty, basis_qty))}"
        lines.append(line)
    if not held_symbols:
        lines.append("No open positions.")
    return "\n".join(lines), held_symbols


async def positions_text(engine: Engine) -> str:
    text, _ = await positions_view(engine)
    return text


def _signed_usd(x) -> str:
    x = D(x)
    return ("+" if x > 0 else ("-" if x < 0 else "")) + usd(abs(x))


def _per_1k(x) -> str:
    return f"{_signed_usd(x)} / $1k"


def normalize_timeframe(raw: str | None) -> str | None:
    if not raw:
        return None
    r = raw.strip().lower()
    if r in ("today", "day", "1d", "daily"):
        return "today"
    if r in ("all", "all-time", "alltime", "total"):
        return "all"
    return None


def timeframe_label(tf: str) -> str:
    return "Today (UTC)" if tf == "today" else "All-time"


async def dashboard_stats(engine: Engine, timeframe: str | None = None, refresh: bool = False) -> dict:
    """Performance stats for the engine's current mode (live and dry-run never mixed).

    Serves the stored fills immediately and refreshes them from the exchange in the background,
    unless refresh=True (explicit Refresh tap), which waits for a fast incremental sync.
    """
    if not engine.is_dry:
        if refresh:
            try:
                await engine.sync_live_fills(max_age=0)
            except Exception as exc:  # noqa: BLE001
                log.warning("stats live fill sync failed: %s", type(exc).__name__)
        else:
            engine.request_live_fill_sync(max_age=60)
    mode = engine.mode

    def load() -> dict:
        if timeframe is None:
            today = engine.store.performance_stats(mode, "today")
            tf = "today" if today["fills"] else "all"
            out = today if tf == "today" else engine.store.performance_stats(mode, "all")
        else:
            tf = timeframe
            out = engine.store.performance_stats(mode, tf)
        out["mode"] = mode
        return out

    return await asyncio.to_thread(load)
    st["mode"] = mode
    return st


def stats_keyboard(tf: str) -> InlineKeyboardMarkup:
    today_lbl = "• Today •" if tf == "today" else "Today"
    all_lbl = "• All-Time •" if tf == "all" else "All-Time"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(today_lbl, callback_data="stats:today"),
         InlineKeyboardButton(all_lbl, callback_data="stats:all")],
        [InlineKeyboardButton("🔄 Refresh", callback_data=f"stats:refresh:{tf}"),
         InlineKeyboardButton("📸 Share P&L Card", callback_data=f"pnlcard:{tf}")],
        [InlineKeyboardButton("🏠 Menu", callback_data="menu")],
    ])


def pnl_card_keyboard(tf: str) -> InlineKeyboardMarkup:
    other = "all" if tf == "today" else "today"
    other_lbl = "All-Time card" if other == "all" else "Today card"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(f"📸 {other_lbl}", callback_data=f"pnlcard:{other}"),
         InlineKeyboardButton("📊 Stats", callback_data=f"stats:{tf}")],
        [InlineKeyboardButton("🏠 Menu", callback_data="menu")],
    ])


async def stats_text(engine: Engine, timeframe: str | None = None, refresh: bool = False) -> tuple[str, str]:
    st = await dashboard_stats(engine, timeframe, refresh=refresh)
    tf = st["timeframe"]
    lines = [f"<b>📊 Stats · {timeframe_label(tf)}</b> · {mode_tag(engine)}", ""]
    if not st["fills"]:
        lines.append("No completed fills in this period yet.")
        lines.append("")
    pnl = D(st["realized_pnl"])
    bps = D(st["pnl_bps"])
    lines.append(f"<b>Realized P&amp;L:</b> {_signed_usd(pnl)}  ({'+' if bps > 0 else ''}{bps:,.1f} bps)")
    lines.append(f"<b>Volume:</b> {usd(st['volume'])}")
    lines.append(f"<b>Maker / Taker:</b> {usd(st['maker_volume'])} / {usd(st['taker_volume'])}  ·  "
                 f"maker ratio <b>{D(st['maker_ratio']):,.1f}%</b>")
    lines.append(f"<b>Net per $1k volume:</b> {_per_1k(st['pnl_per_1k'])}")
    pts_line = (f"<b>Arena points:</b> {D(st['points']):,.1f}  "
                f"(3× maker {D(st['maker_points']):,.1f} · 1× taker {D(st['taker_points']):,.1f})")
    lines.append(pts_line)
    if st.get("points_per_cost") is not None:
        lines.append(f"<b>Points per $1 cost:</b> {D(st['points_per_cost']):,.0f}")
    lines.append(f"<b>Fills:</b> {st['fills']}  ({st['buys']} buys · {st['sells']} sells)  ·  fees {usd(st['fees'])}")
    if st["pairs"]:
        lines.append("")
        lines.append("<b>Per pair</b> (by volume):")
        lines.append("<pre>")
        lines.append(f"{'Pair':<7}{'Volume':>10}{'Mkr%':>6}{'PnL':>9}{'Points':>9}")
        for p in st["pairs"][:10]:
            lines.append(f"{p['symbol']:<7}{usd(p['volume']):>10}{D(p['maker_ratio']):>5.0f}%"
                         f"{_signed_usd(p['realized_pnl']):>9}{D(p['points']):>9,.0f}")
        lines.append("</pre>")
        if len(st["pairs"]) > 10:
            lines.append(f"<i>+{len(st['pairs']) - 10} more pairs</i>")
    lines.append("")
    lines.append("<i>Realized P&amp;L uses average cost incl. fees. Points: 3/$ maker, 1/$ taker, ×10 on "
                 "low-liquidity books. Live and dry-run are tracked separately.</i>")
    return "\n".join(lines), tf


async def send_pnl_card(update: Update, engine: Engine, timeframe: str | None = None) -> None:
    st = await dashboard_stats(engine, timeframe)
    tf = st["timeframe"]
    png = await asyncio.to_thread(
        pnl_card.render_pnl_card, st, "TODAY" if tf == "today" else "ALL-TIME",
        "DRY-RUN" if engine.is_dry else "LIVE", "@Truemarketautobot")
    caption = (f"📸 <b>P&amp;L Card · {timeframe_label(tf)}</b> · {mode_tag(engine)}\n"
               f"Realized P&amp;L {_signed_usd(st['realized_pnl'])} · Volume {usd(st['volume'])} · "
               f"Arena points {D(st['points']):,.0f}")
    chat = update.effective_chat
    await chat.send_photo(photo=io.BytesIO(png), caption=caption, parse_mode=ParseMode.HTML,
                          reply_markup=pnl_card_keyboard(tf),
                          filename=f"pnl-card-{tf}.png")


async def volume_text(engine: Engine, refresh: bool = False) -> str:
    synced = True
    if not engine.is_dry:
        if refresh:
            synced = await engine.sync_live_fills(max_age=0)
        else:
            engine.request_live_fill_sync(max_age=60)
            # Stored fills are shown right away; only flag a warning if the last background sync failed.
            synced = bool(engine._sync_ok) or not engine._sync_at
    import datetime
    today_start = datetime.datetime.now(datetime.timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    ).timestamp()

    def summarize(mode: str) -> dict:
        rows = engine.store.filled_orders_chrono(mode)
        total = buy_v = sell_v = maker_v = taker_v = today_v = pts = D(0)
        by_sym: dict[str, list] = {}
        for o in rows:
            fq = D(o["filled_qty"] or 0)
            px = D(o["avg_price"] or o["price"] or 0)
            v = fq * px
            total += v
            if o["side"] == "buy":
                buy_v += v
            else:
                sell_v += v
            m = maker_share(o, v)
            maker_v += m
            taker_v += v - m
            if (o.get("updated_at") or o.get("created_at") or 0) >= today_start:
                today_v += v
            if o.get("points"):
                pts += D(o["points"])
            sym = o["symbol"]
            entry = by_sym.setdefault(sym, [D(0), 0])
            entry[0] += v
            entry[1] += 1
        return {
            "total": total, "buy": buy_v, "sell": sell_v,
            "maker": maker_v, "taker": taker_v, "today": today_v,
            "pts": pts, "fills": len(rows), "by_sym": by_sym,
        }

    cur_mode = engine.mode
    other_mode = "live" if cur_mode == "dry" else "dry"

    def load():
        return summarize(cur_mode), summarize(other_mode), engine.limits()

    cur, other, lim = await asyncio.to_thread(load)

    lines = [
        f"<b>📊 Total Volume</b> · {mode_tag(engine)}",
        f"<b>All-time volume:</b> {usd(cur['total'])} ({cur['fills']} fills)",
        f"  Buy: {usd(cur['buy'])} · Sell: {usd(cur['sell'])}",
        f"  Maker: {usd(cur['maker'])} · Taker: {usd(cur['taker'])}",
        f"<b>Today (UTC):</b> {usd(cur['today'])} / {usd(lim['max_vol'])} cap",
        f"<b>Est. Arena points:</b> {cur['pts']:,.1f}",
    ]
    if not engine.is_dry:
        lines.append("<i>From your True Markets CeFi order history (all filled orders on this account).</i>" if synced
                     else "<i>⚠️ Couldn't reach True Markets order history; showing this bot's locally recorded fills only.</i>")
    if cur["by_sym"]:
        lines.append("\n<b>By token:</b>")
        for sym, (vol, cnt) in sorted(cur["by_sym"].items(), key=lambda kv: kv[1][0], reverse=True)[:8]:
            badge = " 10×" if sym in LOW_LIQ_SYMBOLS else ""
            lines.append(f"  {esc(sym)}{badge}: {usd(vol)} ({cnt} fills)")
    else:
        lines.append("\nNo filled trades yet in this mode.")

    other_label = "Live" if other_mode == "live" else "Demo"
    lines.append(f"\n<i>{other_label} mode total: {usd(other['total'])} ({other['fills']} fills)</i>")
    return "\n".join(lines)


def _skew_badge(skew: dict | None) -> str:
    if not skew:
        return "neutral"
    bias = skew.get("bias") or "neutral"
    if bias == "heavy_base":
        return f"heavy base (+{skew.get('buy_extra_ticks', 0)}t bid / tight ask)"
    if bias == "heavy_quote":
        return f"heavy quote (tight bid / +{skew.get('sell_extra_ticks', 0)}t ask)"
    return "neutral"


def auto_status_text(engine: Engine) -> str:
    jobs = engine.auto_status()
    skew_state = "ON" if engine.inventory_skew_enabled() else "OFF"
    lines = [f"<b>Auto loops</b> · {mode_tag(engine)} · ⚖️ Maker Skew: <b>{skew_state}</b>"]
    if not jobs:
        lines.append("None running.")
    for j in jobs:
        mc = j["max_cycles"] or "∞"
        st_tag = "maker" if j.get("strategy", "maker") == "maker" else "taker"
        if j.get("rotate"):
            cur_s = j.get("current_symbol") or "-"
            pairs_s = ", ".join(j.get("rotate_pairs") or []) or "-"
            lines.append(f"🔄 ROTATE ({st_tag}, top {j.get('rotate_top_n') or 3}): now <b>{esc(cur_s)}</b> [{esc(pairs_s)}] · "
                         f"{usd(j['usd'])}/trade · delay {int(j['delay'])}s · cycles {j['done']}/{mc} · {esc(j['state'])}")
        else:
            skew_s = f" · skew: {_skew_badge(j.get('last_skew'))}" if j.get("skew_enabled") and j.get("last_skew") else ""
            lines.append(f"{esc(j['symbol'])} ({st_tag}): {usd(j['usd'])}/trade · delay {int(j['delay'])}s · cycles {j['done']}/{mc} · {esc(j['state'])}{skew_s}")
    if engine.kill_switch:
        lines.append("🛑 Kill switch is active (cleared by /auto start).")
    recent = engine.store.list_cycles(engine.mode, 5)
    if recent:
        lines.append("\nRecent cycles:")
        for c in recent:
            lines.append(f"#{c['id']} {esc(c['symbol'])} {esc(c['status'])} buy {esc(c['buy_price'])} sell {esc(c['sell_price'] or '-')} "
                         f"PnL {usd(D(c['pnl'])) if c['pnl'] else '-'}")
    return "\n".join(lines)


def limits_text(engine: Engine) -> str:
    lim = engine.limits()
    return (f"<b>Safety limits</b>\nMax order: {usd(lim['max_order'])}\nMax daily volume: {usd(lim['max_vol'])}\n"
            f"Max daily loss: {usd(lim['max_loss'])}\n\nChange with /setlimit max_order 500")


# ---------------- command handlers ----------------
def loop_alert_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🤖 Auto Trade", callback_data="auto"),
         InlineKeyboardButton("⚙️ Limits", callback_data="limits")],
        [InlineKeyboardButton("🔇 Mute Loop Alerts", callback_data="alerts:toggle:loop"),
         InlineKeyboardButton("🔔 Alert Settings", callback_data="alerts:view")],
    ])


def _attach_user_notify(application: Application, engine: Engine, owner: bool) -> None:
    env_chat = os.environ.get("NOTIFY_CHAT_ID") if owner else None

    async def notify(text: str):
        target = env_chat or engine.store.get_setting("notify_chat_id")
        if target:
            await application.bot.send_message(int(target), text)

    async def alert_notify(kind: str, symbol: str, reason: str):
        target = env_chat or engine.store.get_setting("notify_chat_id")
        if not target:
            return
        tag = mode_tag(engine)
        title_map = {
            "limit": "Daily limit reached",
            "api_error": "Repeated API errors",
            "buy_failed": "Buy failed",
            "sell_failed": "Sell failed",
            "partial_sell": "Partial sell — position still held",
            "untradeable": "Market unavailable",
            "error": "Loop stopped unexpectedly",
        }
        title = title_map.get(kind, "Loop stopped")
        msg = (f"🚨 <b>Loop Alert: {esc(title)}</b> · {tag}\n"
               f"<b>Market:</b> {esc(symbol)}\n"
               f"<b>Reason:</b> {esc(reason)}")
        await application.bot.send_message(
            int(target), msg, reply_markup=loop_alert_keyboard(), parse_mode=ParseMode.HTML)

    engine.notify = notify
    engine.alert_notify = alert_notify


def get_user_engine(application: Application, user_id: int) -> Engine:
    store: Store = application.bot_data["store"]
    owner_engine: Engine = application.bot_data["owner_engine"]
    # The owner (and, outside public mode, every allowed user) uses the server env key only when one
    # is actually configured. Without TRUEMARKET_API_KEY_JSON the owner can bring their own key via /connect.
    if owner_engine.client.has_key and (is_owner(store, user_id) or not is_public_mode()):
        return owner_engine
    engines: dict[int, Engine] = application.bot_data.setdefault("engines", {})
    if user_id in engines:
        return engines[user_id]
    shared: TrueMarketsClient = application.bot_data["shared_client"]
    base_url = shared.base_url
    primary_secret, fallback_secret = get_encryption_secrets(application)
    auth = None
    if is_owner(store, user_id):
        # Share the owner engine's store view so existing owner history/settings stay visible.
        user_store = owner_engine.store
    else:
        user_store = store.for_user(user_id)
    if primary_secret:
        saved = store.load_user_key(user_id, primary_secret, fallback_secret=fallback_secret)
        if saved:
            try:
                key_id, priv_key = parse_key_bundle(json.loads(saved[1]))
                auth = TrueMarketsAuth(key_id, priv_key, base_url)
            except Exception as exc:  # noqa: BLE001
                log.warning("could not restore saved key for user %s: %s", user_id, type(exc).__name__)
    # Public BYO-key users must explicitly confirm live mode before trading real funds.
    live_confirmed = user_store.get_setting("live_confirmed") == "1"
    if not live_confirmed and user_store.get_setting("mode") == "live":
        user_store.set_setting("mode", "dry")
    client = TrueMarketsClient(auth, base_url, shared_market=shared)
    eng = Engine(client, user_store, dry_run_default=True,
                 fill_timeout=owner_engine.fill_timeout, poll_interval=owner_engine.poll_interval)
    if not live_confirmed:
        eng.mode = "dry"
    _attach_user_notify(application, eng, owner=False)
    engines[user_id] = eng
    return eng


def E(context, update: Update | None = None) -> Engine:
    if update is not None and update.effective_user is not None:
        return get_user_engine(context.application, update.effective_user.id)
    return context.application.bot_data["engine"]


def menu_uses_server_key(context, engine: Engine) -> bool:
    """True when this engine trades with the server env API key (so no Disconnect button)."""
    return engine is context.application.bot_data.get("owner_engine") and bool(engine.client.has_key)


def menu_for(context, update: Update, engine: Engine | None = None) -> InlineKeyboardMarkup:
    eng = engine or E(context, update)
    uid = update.effective_user.id if update is not None and update.effective_user else None
    admin = uid is not None and is_owner(context.application.bot_data["store"], uid)
    return main_menu(eng, owner=menu_uses_server_key(context, eng), admin=admin)


async def reply(update: Update, text: str, kb=None):
    target = update.effective_message
    if update.callback_query:
        try:
            await update.callback_query.edit_message_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)
            return
        except Exception as exc:  # noqa: BLE001
            if "not modified" in str(exc).lower():
                return
    await target.reply_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    store: Store = context.application.bot_data["store"]
    uid = update.effective_user.id
    engine = E(context, update)
    owner = menu_uses_server_key(context, engine)
    if not is_public_mode() and not allowed_ids_from_env() and not store.get_setting("owner_id"):
        extra = (f"\n\nYour Telegram user ID is <code>{uid}</code>. "
                 "Tap 🔒 Lock to restrict this bot to you, or set ALLOWED_TELEGRAM_USER_IDS.")
        kb = list(main_menu(engine, owner=menu_uses_server_key(context, engine), admin=is_owner(store, uid)).inline_keyboard) + [[InlineKeyboardButton("🔒 Lock bot to me", callback_data="lock")]]
        ref_note = referral_start_note(store, uid, list(context.args or []))
        await reply(update, HELP + f"\nMode: {mode_tag(engine)}" + extra + ref_note, InlineKeyboardMarkup(kb))
        return
    ref_note = referral_start_note(store, uid, list(context.args or []))
    extra = ref_note
    if not engine.client.has_key:
        extra += "\n\n🔑 <b>Not connected yet.</b> Tap <b>🔑 Connect API Key</b> below to link your own True Markets account, or try Dry Run right away."
    if not update.callback_query and update.effective_chat and hasattr(update.effective_chat, "send_message"):
        try:
            await update.effective_chat.send_message(
                "⌨️ Quick menu ready. Customize your buttons anytime in /settings.",
                reply_markup=build_main_menu(store, uid),
            )
        except Exception:  # noqa: BLE001
            pass
    await reply(update, HELP + f"\nMode: {mode_tag(engine)}" + extra,
                main_menu(engine, owner=owner, admin=is_owner(store, uid)))


async def cmd_markets(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    which = "all"
    sort_by = "maker"
    for arg in (context.args or []):
        a = arg.strip().lower()
        if a in ("10x", "10×", "low"):
            which = "10x"
        elif a in ("spread", "tight", "bps"):
            sort_by = "spread"
        elif a in ("depth", "liq", "liquidity"):
            sort_by = "depth"
        elif a in ("maker", "3x", "best"):
            sort_by = "maker"
    text, syms = await markets_text(E(context, update), which, sort_by=sort_by)
    await reply(update, text, markets_keyboard(syms, which=which, sort_by=sort_by))


async def cmd_buy(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    if len(context.args) < 2:
        await reply(update, "Usage: /buy &lt;symbol&gt; &lt;usd&gt; [price]")
        return
    engine = E(context, update)
    try:
        price = to_dec(context.args[2], "price") if len(context.args) > 2 else None
        o = await engine.buy(context.args[0], to_dec(context.args[1], "usd"), price)
        await reply(update, order_result(o, engine), menu_for(context, update, engine))
    except (TradeError, TMError) as exc:
        await reply(update, "❌ " + esc(exc))


async def cmd_sell(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    if len(context.args) < 2:
        await reply(update, "Usage: /sell &lt;symbol&gt; &lt;qty|all&gt; [price]")
        return
    engine = E(context, update)
    try:
        price = to_dec(context.args[2], "price") if len(context.args) > 2 else None
        o = await engine.sell(context.args[0], context.args[1], price)
        await reply(update, order_result(o, engine), menu_for(context, update, engine))
    except (TradeError, TMError) as exc:
        await reply(update, "❌ " + esc(exc))


async def cmd_msell(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    if len(context.args) < 2:
        await reply(update, "Usage: /msell &lt;symbol&gt; &lt;qty|all&gt;")
        return
    engine = E(context, update)
    try:
        o = await engine.sell(context.args[0], context.args[1], None, market=True)
        await reply(update, order_result(o, engine), menu_for(context, update, engine))
    except (TradeError, TMError) as exc:
        await reply(update, "❌ " + esc(exc))


async def cmd_orders(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    try:
        await reply(update, await orders_text(engine), menu_for(context, update, engine))
    except (TradeError, TMError) as exc:
        await reply(update, "❌ " + esc(exc))


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    if not context.args:
        await reply(update, "Usage: /cancel &lt;id|all&gt;")
        return
    engine = E(context, update)
    try:
        if context.args[0].lower() == "all":
            n = await engine.cancel_all()
            await reply(update, f"Canceled {n} open order(s).", menu_for(context, update, engine))
        else:
            o = await engine.cancel(context.args[0])
            await reply(update, "Canceled:\n" + order_line(o), menu_for(context, update, engine))
    except (TradeError, TMError) as exc:
        await reply(update, "❌ " + esc(exc))


async def cmd_balance(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    try:
        await reply(update, await balance_text(engine), menu_for(context, update, engine))
    except (TradeError, TMError) as exc:
        await reply(update, "❌ " + esc(exc))


async def cmd_positions(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    try:
        text, held = await positions_view(engine)
        await reply(update, text, positions_keyboard(held))
    except (TradeError, TMError) as exc:
        await reply(update, "❌ " + esc(exc))


async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    args = list(context.args or [])
    tf = normalize_timeframe(args[0]) if args else None
    if args and tf is None:
        await reply(update, "Usage: /stats [today|all]")
        return
    text, tf = await stats_text(engine, tf)
    await reply(update, text, stats_keyboard(tf))


async def cmd_pnlcard(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    args = list(context.args or [])
    tf = normalize_timeframe(args[0]) if args else None
    if args and tf is None:
        await reply(update, "Usage: /pnlcard [today|all]")
        return
    try:
        await send_pnl_card(update, engine, tf)
    except Exception as exc:  # noqa: BLE001
        log.exception("pnl card failed")
        await reply(update, f"❌ Could not render the P&amp;L card ({esc(type(exc).__name__)}).")


async def start_auto_rotate_and_reply(update: Update, engine: Engine, amount: Decimal, delay: float,
                                      top_n: int = 3, max_cycles: int = 0, strategy: str | None = None):
    chat_id = update.effective_chat.id if update.effective_chat else None
    job = await engine.auto_start_rotate(amount, delay, top_n=top_n, max_cycles=max_cycles,
                                         chat_id=chat_id, strategy=strategy)
    mc = f"{max_cycles} cycles" if max_cycles else "until you stop"
    pairs_str = ", ".join(job.rotate_pairs)
    await reply(update,
                f"🔄 <b>Auto-Rotate started</b> · {mode_tag(engine)}\n"
                f"Top {job.rotate_top_n} pairs: <b>{esc(pairs_str)}</b>\n"
                f"Size: <b>{usd(job.usd_per_trade)}</b>/trade · Hold: <b>{delay_label(job.delay_sec)}</b> · "
                f"Mode: <b>{strategy_label(job.strategy)}</b> ({mc}).\n\n"
                "Re-scans the 20 Arena books automatically and respects all safety caps.",
                auto_running_keyboard(engine))


async def start_auto_and_reply(update: Update, engine: Engine, sym: str, amount: Decimal, delay: float,
                              max_cycles: int = 0, strategy: str | None = None):
    job = await engine.auto_start(sym, amount, delay, max_cycles, update.effective_chat.id, strategy=strategy)
    cycle_desc = ("passive maker buy at best bid → hold → passive maker sell at best ask (3× pts)"
                  if job.strategy == "maker" else "limit buy at live ask → hold → limit sell at live bid")
    await reply(update, f"🤖 <b>Auto Trade started: {esc(job.symbol)}</b> · {mode_tag(engine)}\n"
                        f"Mode: <b>{strategy_label(job.strategy)}</b>\n"
                        f"{usd(job.usd_per_trade)} per trade · delay {delay_label(job.delay_sec)} · "
                        f"max cycles {job.max_cycles or '∞'}\n"
                        f"Each cycle: {cycle_desc}.\n"
                        "You'll get an update after every buy and every completed cycle.\n\n"
                        "Tap 🛑 Stop Auto to stop.",
                auto_running_keyboard(engine))


def parse_delay(raw: str) -> float:
    raw = raw.strip().lower()
    if raw.endswith("m"):
        return float(raw[:-1]) * 60
    if raw.endswith("s"):
        return float(raw[:-1])
    return float(raw)


async def cmd_auto(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    args = list(context.args or [])
    sub = args[0].lower() if args else ""
    try:
        if not args:
            await reply(update, auto_menu_text(engine), auto_market_keyboard(engine))
        elif sub == "stop":
            stopped = await engine.auto_stop(args[1] if len(args) > 1 else "all")
            await reply(update, (("🛑 Stopped: " + ", ".join(stopped)) if stopped else "No matching auto loop running.")
                        + "\n" + auto_status_text(engine), auto_running_keyboard(engine))
        elif sub == "status":
            await reply(update, auto_status_text(engine), auto_running_keyboard(engine))
        elif sub == "rotate":
            rest = args[1:]
            if not rest:
                await reply(update,
                            f"<b>🔄 Multi-Pair Auto-Rotate</b> · {mode_tag(engine)}\n\n"
                            "Scans live True Markets Arena orderbooks across all 20 pairs, picks the tightest &amp; most active books, "
                            "and rotates Maker-First quoting automatically.\n\n"
                            "<b>Step 1/3:</b> pick USD size per trade 👇",
                            arot_size_keyboard(engine))
            else:
                amt = to_dec(rest[0], "usd_per_trade")
                delay = parse_delay(rest[1]) if len(rest) > 1 else 120.0
                top_n = int(rest[2]) if len(rest) > 2 else 3
                strat = rest[3] if len(rest) > 3 else None
                await start_auto_rotate_and_reply(update, engine, amt, delay, top_n=top_n, strategy=strat)
        elif sub == "mode":
            if len(args) < 2:
                await reply(update, f"Current Auto Trade mode: <b>{strategy_label(engine.auto_strategy())}</b>\n"
                                    "Use <code>/auto mode maker</code> or <code>/auto mode taker</code>.",
                            auto_market_keyboard(engine))
            else:
                s = engine.set_auto_strategy(args[1])
                await reply(update, f"✅ Auto Trade execution set to <b>{strategy_label(s)}</b>.",
                            auto_market_keyboard(engine))
        else:
            if sub == "start":
                args = args[1:]
            if len(args) < 2:
                await reply(update, auto_menu_text(engine) + "\n\nUsage: /auto &lt;symbol&gt; &lt;usd&gt; [delay_sec] [max_cycles] [maker|taker]",
                            auto_market_keyboard(engine))
                return
            delay = parse_delay(args[2]) if len(args) > 2 else 120.0
            max_cycles = int(args[3]) if len(args) > 3 else 0
            strat = args[4] if len(args) > 4 else None
            await start_auto_and_reply(update, engine, args[0], to_dec(args[1], "usd_per_trade"), delay, max_cycles, strategy=strat)
    except (TradeError, TMError, ValueError) as exc:
        await reply(update, "❌ " + esc(exc), auto_market_keyboard(engine))


async def cmd_stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    await update.effective_message.reply_text("🛑 Kill switch: stopping all your loops and canceling your open orders…")
    res = await engine.emergency_stop()
    held = ", ".join(f"{fmt(D(v))} {s}" for s, v in res["held"].items())
    text = (f"🛑 <b>Emergency stop done</b>\nLoops stopped: {esc(', '.join(res['loops']) or 'none')}\n"
            f"Open orders canceled: {esc(res['canceled'])}")
    if held:
        text += f"\n⚠️ Still held from a loop: {esc(held)}"
    await update.effective_message.reply_text(text, reply_markup=menu_for(context, update, engine), parse_mode=ParseMode.HTML)


def live_confirm_prompt(engine: Engine, intro: str = "") -> tuple[str, InlineKeyboardMarkup]:
    lim = engine.limits()
    header = (intro + "\n\n") if intro else ""
    text = (
        f"{header}⚠️ <b>Confirm LIVE trading?</b>\n"
        "Orders will execute with <b>real funds</b> on your True Markets account.\n\n"
        f"<b>Active safety caps:</b>\n"
        f"• Max order: {usd(lim['max_order'])}\n"
        f"• Max daily volume: {usd(lim['max_vol'])}\n"
        f"• Max daily loss: {usd(lim['max_loss'])}\n\n"
        "You stay in 🧪 DRY-RUN until you tap <b>✅ Yes, trade real funds</b>."
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ Yes, trade real funds", callback_data="live:yes"),
         InlineKeyboardButton("🧪 Stay in Dry-Run", callback_data="live:no")],
    ])
    return text, kb


async def cmd_mode(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    if not context.args:
        await reply(update, f"Current mode: {mode_tag(engine)}\nUse /mode dry or /mode live.", menu_for(context, update, engine))
        return
    want = context.args[0].lower()
    if want in ("dry", "paper", "dry-run"):
        try:
            engine.set_mode("dry")
            await reply(update, "Switched to 🧪 DRY-RUN (paper).", menu_for(context, update, engine))
        except TradeError as exc:
            await reply(update, "❌ " + esc(exc))
        return
    if want == "live":
        if not engine.client.has_key:
            kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔑 Connect API Key", callback_data="connect")],
                                       [InlineKeyboardButton("🏠 Menu", callback_data="menu")]])
            await reply(update, "🔑 Live mode needs your True Markets API key.\nTap <b>🔑 Connect API Key</b> below (or send /connect) to link your account.", kb)
            return
        try:
            await engine.client.auth.access_token()
        except Exception as exc:  # noqa: BLE001
            await reply(update, f"❌ API key check failed ({esc(type(exc).__name__)}). Live mode not enabled.")
            return
        text, kb = live_confirm_prompt(engine)
        await reply(update, text, kb)
        return
    await reply(update, "Usage: /mode [dry|live]")


async def cmd_volume(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    await reply(update, await volume_text(engine), menu_for(context, update, engine))


async def cmd_limits(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    await reply(update, limits_text(E(context, update)))


async def cmd_setlimit(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    if len(context.args) < 2:
        await reply(update, "Usage: /setlimit &lt;max_order|max_vol|max_loss&gt; &lt;usd&gt;")
        return
    try:
        engine = E(context, update)
        engine.set_limit(context.args[0].lower(), to_dec(context.args[1], "usd"))
        await reply(update, limits_text(engine))
    except TradeError as exc:
        await reply(update, "❌ " + esc(exc))


CONNECT_PROMPT = (
    "🔑 <b>Connect your True Markets API Key</b>\n\n"
    "1. Create an ES256 API key at <b>app.truemarkets.co</b> and download your <code>api-key.json</code>.\n"
    "2. <b>Upload the .json file</b> here in DM, or <b>paste the JSON</b> as a message.\n\n"
    "🔒 Your message will be deleted immediately after reading, your key is encrypted at rest, "
    "and you can wipe it anytime with /disconnect."
)


async def cmd_connect(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    store: Store = context.application.bot_data["store"]
    uid = update.effective_user.id
    if is_owner(store, uid):
        engine = E(context, update)
        if engine.client.has_key:
            await reply(update, "✅ Your owner True Markets API key is already connected from the server environment.",
                        menu_for(context, update, engine))
            return
    context.user_data["awaiting_key"] = True
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="menu")]])
    await reply(update, CONNECT_PROMPT, kb)


async def disconnect_user(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    store: Store = context.application.bot_data["store"]
    uid = update.effective_user.id
    context.user_data["awaiting_key"] = False
    owner_engine_env: Engine = context.application.bot_data["owner_engine"]
    if is_owner(store, uid) and owner_engine_env.client.has_key and not store.has_user_key(uid):
        engine = E(context, update)
        await reply(update, "ℹ️ Your owner API key is loaded from the server environment, not stored in the database.",
                    menu_for(context, update, engine))
        return
    engines: dict[int, Engine] = context.application.bot_data.setdefault("engines", {})
    old = engines.pop(uid, None)
    stopped: list[str] = []
    if old is not None:
        try:
            stopped = await old.auto_stop("all")
        except Exception:  # noqa: BLE001
            pass
        try:
            await old.client.close()
        except Exception:  # noqa: BLE001
            pass
    removed = store.delete_user_key(uid)
    new_engine = get_user_engine(context.application, uid)
    new_engine.store.set_setting("live_confirmed", "0")
    new_engine.store.set_setting("mode", "dry")
    new_engine.mode = "dry"
    extra = f" Stopped loops: {', '.join(stopped)}." if stopped else ""
    msg = ("🔌 <b>Disconnected.</b> Your saved API key has been wiped and you're back in 🧪 DRY-RUN." + extra
           if removed else "No saved API key found for your account." + extra)
    await reply(update, msg, menu_for(context, update, new_engine))


async def cmd_disconnect(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    await disconnect_user(update, context)


def _decode_key_payload(raw_text: str) -> tuple[str, dict]:
    raw = raw_text.strip()
    if not raw.startswith("{"):
        try:
            raw = base64.b64decode(raw + "=" * (-len(raw) % 4)).decode("utf-8").strip()
        except Exception as exc:  # noqa: BLE001
            raise AuthError("That does not look like a True Markets API key JSON file.") from exc
    try:
        bundle = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise AuthError("Invalid JSON. Please upload api-key.json or paste the full JSON object.") from exc
    if not isinstance(bundle, dict):
        raise AuthError("API key JSON must be a JSON object.")
    key_id, _ = parse_key_bundle(bundle)
    return key_id, bundle


async def connect_user_key_raw(application: Application, user_id: int, chat_id: int, raw_text: str,
                               validate_remote: bool = True, check_rate_limit: bool = True) -> tuple[Engine, str]:
    """Validate, encrypt, save, and link a user's True Markets API key. Never logs key material.

    Stays in DRY-RUN until the user explicitly confirms live trading via live:yes.
    """
    if check_rate_limit:
        limiter: KeyRateLimiter | None = application.bot_data.get("key_rate_limiter")
        if limiter is not None:
            limiter.check_and_record(user_id)
    store: Store = application.bot_data["store"]
    owner_engine: Engine = application.bot_data["owner_engine"]
    shared: TrueMarketsClient = application.bot_data["shared_client"]
    primary_secret, _ = get_encryption_secrets(application)
    key_id, bundle = _decode_key_payload(raw_text)
    key_id, priv_key = parse_key_bundle(bundle)
    auth = TrueMarketsAuth(key_id, priv_key, shared.base_url)
    test_client = TrueMarketsClient(auth, shared.base_url, shared_market=shared)
    if validate_remote:
        try:
            await test_client.auth.access_token()
            await test_client.balances()
        except Exception as exc:
            await test_client.close()
            raise AuthError(f"True Markets rejected this API key ({type(exc).__name__}).") from exc
    canonical = json.dumps(bundle, separators=(",", ":"))
    store.save_user_key(user_id, key_id, canonical, primary_secret)
    try:
        # Same True Markets key previously used from another Telegram account (e.g. a migrated
        # account): bring that account's order/cycle history over so stats stay complete.
        moved = store.adopt_history_from_same_key(user_id)
        if moved.get("from"):
            log.info("user %s adopted history from %s: %d orders, %d cycles", user_id,
                     ",".join(moved["from"]), moved["orders"], moved["cycles"])
    except Exception as exc:  # noqa: BLE001
        log.warning("history adoption on connect failed for user %s: %s", user_id, type(exc).__name__)
    engines: dict[int, Engine] = application.bot_data.setdefault("engines", {})
    old = engines.pop(user_id, None)
    if old is not None:
        try:
            await old.auto_stop("all")
        except Exception:  # noqa: BLE001
            pass
        try:
            await old.client.close()
        except Exception:  # noqa: BLE001
            pass
    user_store = store.for_user(user_id)
    user_store.set_setting("notify_chat_id", str(chat_id))
    user_store.set_setting("live_confirmed", "0")
    user_store.set_setting("mode", "dry")
    eng = Engine(test_client, user_store, dry_run_default=True,
                 fill_timeout=owner_engine.fill_timeout, poll_interval=owner_engine.poll_interval)
    _attach_user_notify(application, eng, owner=False)
    engines[user_id] = eng
    return eng, key_id


async def on_key_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    msg = update.effective_message
    if not msg or not update.effective_user or not update.effective_chat:
        return
    if await handle_reply_keyboard_button(update, context):
        return
    awaiting = bool(context.user_data.get("awaiting_key"))
    if not awaiting and await handle_settings_text(update, context):
        return
    if not awaiting and await handle_withdraw_text(update, context):
        return
    if (context.user_data.get("awaiting_referral_code") and msg.text and not awaiting
            and not ("key_id" in msg.text and "private_key" in msg.text)):
        await apply_referral_code(update, context, msg.text.strip())
        return
    raw_text = None
    if msg.document:
        fname = (msg.document.file_name or "").lower()
        if not awaiting and not fname.endswith(".json"):
            return
        if (msg.document.file_size or 0) > 32_768:
            await msg.reply_text("❌ File is too large for an API key JSON (max 32 KB).")
            return
        try:
            f = await msg.document.get_file()
            data = await f.download_as_bytearray()
            raw_text = bytes(data).decode("utf-8", errors="strict")
        except Exception:  # noqa: BLE001
            await msg.reply_text("❌ Could not read that file. Please upload your UTF-8 api-key.json.")
            return
    elif msg.text:
        txt = msg.text.strip()
        looks_like_key = ("key_id" in txt and "private_key" in txt and "{" in txt)
        if not awaiting and not looks_like_key:
            return
        raw_text = txt
    else:
        return

    try:
        await msg.delete()
    except Exception:  # noqa: BLE001
        pass

    store: Store = context.application.bot_data["store"]
    uid = update.effective_user.id
    owner_engine_env: Engine = context.application.bot_data["owner_engine"]
    if is_owner(store, uid) and owner_engine_env.client.has_key:
        context.user_data["awaiting_key"] = False
        engine = E(context, update)
        await update.effective_chat.send_message(
            "ℹ️ Your owner account already uses the server's API key from Render environment variables.",
            reply_markup=menu_for(context, update, engine))
        return

    try:
        engine, key_id = await connect_user_key_raw(context.application, uid, update.effective_chat.id, raw_text)
        context.user_data["awaiting_key"] = False
        intro = (f"✅ <b>API Key connected!</b> (key <code>{esc(key_id[:8])}…</code>)\n"
                 f"Mode: {mode_tag(engine)}\n"
                 "Your key message was deleted and stored encrypted. Use /disconnect anytime to remove it.")
        confirm_text, confirm_kb = live_confirm_prompt(engine, intro=intro)
        await update.effective_chat.send_message(
            confirm_text,
            reply_markup=confirm_kb,
            parse_mode=ParseMode.HTML)
    except KeyRateLimitError as exc:
        await update.effective_chat.send_message(
            f"⏳ <b>Rate limit reached:</b> {esc(exc)}",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Menu", callback_data="menu")]]),
            parse_mode=ParseMode.HTML)
    except AuthError as exc:
        await update.effective_chat.send_message(
            f"❌ <b>Could not connect key:</b> {esc(exc)}\nTry uploading your <code>api-key.json</code> again or tap Cancel.",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="menu")]]),
            parse_mode=ParseMode.HTML)



# ---------------- referrals ----------------
REFERRAL_FALLBACK_USERNAME = "truemarketorderbot"
REFERRAL_SHARE_TEXT = "Trade True Markets Arena orderbooks with this Telegram bot. Join with my link:"


def bot_username(context) -> str:
    bot = getattr(context, "bot", None)
    name = (getattr(bot, "username", None) or "").strip().lstrip("@")
    return name or REFERRAL_FALLBACK_USERNAME


def referral_link(context, code: str) -> str:
    return f"https://t.me/{bot_username(context)}?start=ref_{code}"


def referral_share_url(link: str) -> str:
    from urllib.parse import quote
    return f"https://t.me/share/url?url={quote(link, safe='')}&text={quote(REFERRAL_SHARE_TEXT, safe='')}"


def referral_text(store: Store, user_id: int, context) -> tuple[str, InlineKeyboardMarkup]:
    s = store.get_referral_stats(user_id)
    link = referral_link(context, s["code"])
    lines = [
        "🔗 <b>Your Referral Link</b>",
        "",
        f"<code>{esc(link)}</code>",
        "",
        f"Your code: <code>{esc(s['code'])}</code>",
        "Tap the link to copy it, or use <b>📤 Share Link</b> to send it to friends.",
        "",
        "<b>Your referrals</b>",
        f"👥 Invited: <b>{s['invited_count']}</b>",
        f"🔑 Connected keys: <b>{s['connected_count']}</b>",
        f"📈 Active traders: <b>{s['active_traders']}</b>",
        f"💵 Referred volume: <b>{usd(s['total_referred_volume'])}</b>",
    ]
    if s["invited_count"]:
        lines.append(f"🆕 Joined in the last 7 days: <b>{s['recent_count_7d']}</b>")
        recent = s.get("recent_referrals") or []
        if recent:
            lines += ["", "<b>Latest joins</b>"]
            now = time.time()
            for r in recent:
                lines.append(f"• {_user_label(r)} · {_ago(r['created_at'], now)}")
    lines += [
        "",
        "Want a personal code? Send <code>/referral set yourcode</code>",
        "<i>Codes are 3–24 characters: letters, numbers, _ or -.</i>",
    ]
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("📤 Share Link", url=referral_share_url(link))],
        [InlineKeyboardButton("✏️ Customize Code", callback_data="referral:customize"),
         InlineKeyboardButton("🔄 Refresh", callback_data="referral:refresh")],
        [InlineKeyboardButton("⬅️ Back", callback_data="menu")],
    ])
    return "\n".join(lines), kb


def referral_customize_prompt() -> tuple[str, InlineKeyboardMarkup]:
    text = ("✏️ <b>Customize your referral code</b>\n\n"
            "Send your new code now, or type it as a command:\n"
            "<code>/referral set yourcode</code>\n\n"
            "<i>3–24 characters: letters, numbers, underscores (_) or hyphens (-). "
            "Codes are not case-sensitive and must be unique.</i>")
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="referral:refresh")]])
    return text, kb


async def apply_referral_code(update: Update, context: ContextTypes.DEFAULT_TYPE, raw_code: str) -> None:
    from store import ReferralCodeError
    store: Store = context.application.bot_data["store"]
    uid = update.effective_user.id
    try:
        code = store.set_referral_code(uid, raw_code)
    except ReferralCodeError as exc:
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("✏️ Try another code", callback_data="referral:customize")],
            [InlineKeyboardButton("⬅️ Back to Referral", callback_data="referral:refresh")],
        ])
        await reply(update, f"❌ {esc(exc)}", kb)
        return
    context.user_data["awaiting_referral_code"] = False
    link = referral_link(context, code)
    text, kb = referral_text(store, uid, context)
    await reply(update, f"✅ <b>Referral code updated to</b> <code>{esc(code)}</code>\n"
                        f"Your new link: <code>{esc(link)}</code>\n\n" + text, kb)


async def cmd_referral(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    store: Store = context.application.bot_data["store"]
    uid = update.effective_user.id
    args = list(context.args or [])
    if args:
        sub = args[0].lower()
        if sub == "set":
            if len(args) < 2:
                context.user_data["awaiting_referral_code"] = True
                text, kb = referral_customize_prompt()
                await reply(update, "Usage: <code>/referral set yourcode</code>\n\n" + text, kb)
                return
            if len(args) > 2:
                await reply(update, "❌ Referral codes can't contain spaces. Usage: <code>/referral set yourcode</code>")
                return
            await apply_referral_code(update, context, args[1])
            return
        await reply(update, "Usage: /referral or <code>/referral set yourcode</code>")
        return
    context.user_data["awaiting_referral_code"] = False
    text, kb = referral_text(store, uid, context)
    await reply(update, text, kb)


def referral_start_note(store: Store, uid: int, args) -> str:
    """Handle /start ref_<code> deep links. Returns a short note (may be empty)."""
    if not args:
        return ""
    payload = str(args[0] or "").strip()
    if not payload.lower().startswith("ref_"):
        return ""
    code = payload[4:]
    try:
        res = store.record_referral(uid, code)
    except Exception as exc:  # noqa: BLE001
        log.warning("referral attribution failed: %s", type(exc).__name__)
        return ""
    if res.get("status") == "attributed":
        return f"\n\n🔗 <b>Welcome!</b> You joined through a referral link (code <code>{esc(res['code'])}</code>)."
    return ""

# ---------------- admin analytics ----------------
ANALYTICS_VIEWS = ("overview", "daily", "weekly", "monthly")


def _ago(ts: float, now: float) -> str:
    if not ts:
        return "unknown"
    sec = max(0.0, now - float(ts))
    if sec < 60:
        return "just now"
    if sec < 3600:
        return f"{int(sec // 60)}m ago"
    if sec < 86400:
        return f"{int(sec // 3600)}h ago"
    return f"{int(sec // 86400)}d ago"


def _user_label(u: dict) -> str:
    if u.get("username"):
        return "@" + esc(u["username"])
    uid = str(u.get("user_id") or "")
    masked = ("…" + uid[-4:]) if len(uid) > 4 else uid
    name = esc(u.get("first_name") or "")
    return (name + " · " if name else "") + f"ID {masked}"


def referrals_analytics_lines(store: Store) -> list[str]:
    try:
        r = store.get_top_referrers(limit=5)
    except Exception as exc:  # noqa: BLE001
        log.warning("referral analytics failed: %s", type(exc).__name__)
        return []
    lines = ["", "🔗 <b>Referrals</b>",
             f"• Referred users: <b>{r['total_referred_users']}</b> · Referrers: <b>{r['total_referrers']}</b>"]
    if not r["top_referrers"]:
        lines.append("• No referrals yet.")
        return lines
    lines.append("<b>Top referrers</b>")
    for i, t in enumerate(r["top_referrers"], 1):
        code = f" · <code>{esc(t['code'])}</code>" if t.get("code") else ""
        lines.append(f"{i}. {_user_label(t)}{code} · {t['invited_count']} invited · "
                     f"{t['connected_count']} connected · {usd(t['referred_volume'])}")
    return lines


async def analytics_text(store: Store, view: str = "overview") -> str:
    await asyncio.to_thread(flush_user_activity, store)
    a = await asyncio.to_thread(store.user_analytics)
    now = a["now"]
    stamp = datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    lines = [f"📈 <b>User Analytics</b> · <i>admin only</i>", f"<i>{stamp}</i>", ""]
    if view == "daily":
        lines += [
            "<b>Daily active users</b>",
            f"• Today (UTC day): <b>{a['dau_today']}</b>",
            f"• Last 24 hours: <b>{a['dau_24h']}</b>",
            f"• New today: <b>{a['new_today']}</b>",
            "",
            "<b>Last 7 UTC days</b>",
            "<pre>Day         Users  Taps",
        ]
        for d in a["daily_breakdown"]:
            lines.append(f"{d['day']}  {d['unique_users']:>5}  {d['interactions']:>4}")
        lines.append("</pre>")
    elif view == "weekly":
        wk = a["daily_breakdown"]
        lines += [
            "<b>Weekly active users</b>",
            f"• Last 7 UTC days: <b>{a['wau_7d']}</b>",
            f"• Rolling last 7 days: <b>{a['wau_rolling']}</b>",
            f"• New in last 7 days: <b>{a['new_7d']}</b>",
            f"• Interactions this week: <b>{sum(d['interactions'] for d in wk)}</b>",
            f"• Avg daily users (7d): <b>{(sum(d['unique_users'] for d in wk) / 7):.1f}</b>",
            f"• Peak day: <b>{max(wk, key=lambda d: d['unique_users'])['day']}</b> "
            f"({max(d['unique_users'] for d in wk)} users)",
        ]
    elif view == "monthly":
        lines += [
            "<b>Monthly active users</b>",
            f"• Last 30 UTC days: <b>{a['mau_30d']}</b>",
            f"• Rolling last 30 days: <b>{a['mau_rolling']}</b>",
            f"• New in last 30 days: <b>{a['new_30d']}</b>",
            f"• Total users ever: <b>{a['total_users']}</b>",
            f"• Stickiness (DAU / MAU): <b>{(100.0 * a['dau_today'] / a['mau_30d']) if a['mau_30d'] else 0:.0f}%</b>",
        ]
    else:
        lines += [
            f"👥 <b>Daily active (today, UTC):</b> {a['dau_today']}",
            f"🕒 <b>Active last 24h:</b> {a['dau_24h']}",
            f"📅 <b>Weekly active (7d):</b> {a['wau_7d']}",
            f"🗓 <b>Monthly active (30d):</b> {a['mau_30d']}",
            f"🌍 <b>Total users:</b> {a['total_users']}",
            "",
            f"🆕 New: today <b>{a['new_today']}</b> · 7d <b>{a['new_7d']}</b> · 30d <b>{a['new_30d']}</b>",
            f"🔑 Connected API keys: <b>{a['connected_keys']}</b>",
            f"🔴 Live-confirmed users: <b>{a['live_confirmed_users']}</b>",
            f"🤖 Active auto loops: <b>{a['active_loops']}</b>",
        ]
        if a["recent_users"]:
            lines += ["", "<b>Recently active</b>"]
            for u in a["recent_users"]:
                lines.append(f"• {_user_label(u)} · {_ago(u['last_seen'], now)} · {u['interaction_count']} taps")
        lines += referrals_analytics_lines(store)
    return "\n".join(lines)


def analytics_keyboard(view: str = "overview") -> InlineKeyboardMarkup:
    def b(label: str, v: str) -> InlineKeyboardButton:
        return InlineKeyboardButton(("• " + label) if v == view else label, callback_data=f"analytics:{v}")
    return InlineKeyboardMarkup([
        [b("Overview", "overview"), b("Daily", "daily")],
        [b("Weekly", "weekly"), b("Monthly", "monthly")],
        [InlineKeyboardButton("🔄 Refresh", callback_data="analytics:refresh"),
         InlineKeyboardButton("🏠 Menu", callback_data="menu")],
    ])


async def cmd_analytics(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    store: Store = context.application.bot_data["store"]
    if not is_owner(store, update.effective_user.id):
        await reply(update, "⛔ Admin only.")
        return
    args = list(context.args or [])
    view = args[0].lower() if args else "overview"
    if view not in ANALYTICS_VIEWS:
        await reply(update, "Usage: /analytics [daily|weekly|monthly]", analytics_keyboard("overview"))
        return
    await reply(update, await analytics_text(store, view), analytics_keyboard(view))


# ---------------- deposit ----------------
DEPOSIT_CONNECT_TEXT = ("💰 <b>Deposit</b>\n\n🔑 Connect your True Markets API key first so I can load "
                        "<b>your own</b> deposit addresses from True Markets.\nTap <b>🔑 Connect API Key</b> "
                        "or send /connect.")


async def load_deposit_options(engine: Engine) -> tuple[dict, list[dict]]:
    setup = await engine.client.trading_setup()
    try:
        catalog = await engine.client.crypto_assets()
    except Exception as exc:  # noqa: BLE001
        log.warning("crypto catalog unavailable for deposit: %s", type(exc).__name__)
        catalog = []
    return setup, deposit.deposit_options(setup, catalog)


def deposit_menu_view(setup: dict, opts: list[dict]) -> tuple[str, InlineKeyboardMarkup]:
    addrs = deposit.main_wallet_addresses(setup)
    lines = ["💰 <b>Deposit to True Markets</b>", "",
             "Pick the asset and network you want to send. You'll get <b>your own</b> deposit address, "
             "the same one shown on app.truemarkets.co.", ""]
    if addrs.get("solana"):
        lines += ["<b>Solana address</b>", f"<code>{esc(addrs['solana']['address'])}</code>"]
    if addrs.get("evm"):
        lines += ["<b>EVM address</b> (same on every EVM chain)", f"<code>{esc(addrs['evm']['address'])}</code>"]
    if not opts:
        lines += ["", "⚠️ No deposit networks were returned right now. Tap Refresh to try again."]
    lines += ["", "⚠️ Match the network to the address. Tokens sent on the wrong network can be lost."]
    rows = []
    row = []
    for o in opts:
        oid = deposit.option_id(o)
        row.append(InlineKeyboardButton(f"{o['symbol']} · {deposit.chain_label(o['chain'])}",
                                        callback_data=f"dep:{oid}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton("🔄 Check Deposits", callback_data="depstatus"),
                 InlineKeyboardButton("🏠 Menu", callback_data="menu")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def deposit_option_view(o: dict) -> tuple[str, InlineKeyboardMarkup]:
    oid = deposit.option_id(o)
    net = deposit.chain_label(o["chain"])
    fam = "Solana" if o["family"] == "solana" else "EVM"
    lines = [f"💰 <b>Deposit {esc(o['symbol'])} on {esc(net)}</b>", "",
             f"Send only <b>{esc(o['symbol'])}</b> on the <b>{esc(net)}</b> network to your {fam} address:",
             "", f"<code>{esc(o['address'])}</code>", "<i>Tap the address to copy it.</i>"]
    if o.get("token_contract"):
        lines += ["", f"Token contract on {esc(net)}: <code>{esc(o['token_contract'])}</code>"]
    lines += ["", f"⚠️ Send only {esc(o['symbol'])} on {esc(net)}. Tokens sent on the wrong network can be lost.",
              "Your balance updates once the network confirms the transfer. "
              "Tap <b>🔄 Check Deposits</b> to see it arrive."]
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("📱 QR Code", callback_data=f"depqr:{oid}"),
         InlineKeyboardButton("🔄 Check Deposits", callback_data="depstatus")],
        [InlineKeyboardButton("⬅️ Deposit options", callback_data="deposit"),
         InlineKeyboardButton("🏠 Menu", callback_data="menu")],
    ])
    return "\n".join(lines), kb


def _short_time(value) -> str:
    if not value:
        return ""
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(timezone.utc)
        return dt.strftime("%b %d %H:%M UTC")
    except ValueError:
        return esc(str(value))


async def deposit_status_view(engine: Engine) -> tuple[str, InlineKeyboardMarkup]:
    setup = await engine.client.trading_setup()
    addrs = deposit.main_wallet_addresses(setup)
    bals = deposit.stable_balances(await engine.client.balances())
    txs = await engine.client.transactions(limit=50, types=["transfer"])
    deps = deposit.incoming_deposits(txs, addrs, limit=5)
    lines = ["🔄 <b>Deposit status</b>", ""]
    if bals:
        lines.append("<b>Stablecoin balances</b>")
        for b in bals:
            where = deposit.chain_label(b["chain"]) if b.get("chain") else (b.get("venue") or "")
            lines.append(f"• {esc(b['symbol'])} ({esc(where)}): {fmt(b['total'])} · avail {fmt(b['available'])}")
    else:
        lines.append("No stablecoin balance yet.")
    lines += ["", "<b>Recent incoming deposits</b>"]
    if deps:
        for d in deps:
            net = f" on {esc(deposit.chain_label(d['chain']))}" if d.get("chain") else ""
            lines.append(f"• +{fmt(d['qty'])} {esc(d['symbol'])}{net} · {esc(d['status'])} · {_short_time(d['created_at'])}")
    else:
        lines.append("No incoming deposits found yet.")
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🔄 Refresh", callback_data="depstatus"),
         InlineKeyboardButton("⬅️ Deposit options", callback_data="deposit")],
        [InlineKeyboardButton("🏠 Menu", callback_data="menu")],
    ])
    return "\n".join(lines), kb


async def _deposit_guard(update: Update, engine: Engine) -> bool:
    if not engine.client.has_key:
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔑 Connect API Key", callback_data="connect")],
                                   [InlineKeyboardButton("🏠 Menu", callback_data="menu")]])
        await reply(update, DEPOSIT_CONNECT_TEXT, kb)
        return False
    return True


async def show_deposit_menu(update: Update, engine: Engine) -> None:
    if not await _deposit_guard(update, engine):
        return
    try:
        setup, opts = await load_deposit_options(engine)
    except Exception as exc:  # noqa: BLE001
        log.warning("deposit setup failed: %s", exc)
        await reply(update, "❌ Couldn't load your deposit addresses from True Markets right now. Try again shortly.")
        return
    if not deposit.main_wallet_addresses(setup):
        await reply(update, "⚠️ True Markets didn't return a wallet address for your account. "
                            "Check your deposit address on app.truemarkets.co.")
        return
    text, kb = deposit_menu_view(setup, opts)
    await reply(update, text, kb)


async def show_deposit_option(update: Update, engine: Engine, oid: str) -> dict | None:
    if not await _deposit_guard(update, engine):
        return None
    try:
        setup, opts = await load_deposit_options(engine)
    except Exception as exc:  # noqa: BLE001
        log.warning("deposit option failed: %s", exc)
        await reply(update, "❌ Couldn't load your deposit address from True Markets right now. Try again shortly.")
        return None
    o = deposit.find_option(opts, oid)
    if o is None:
        text, kb = deposit_menu_view(setup, opts)
        await reply(update, "That deposit option isn't available right now. Pick one below.\n\n" + text, kb)
        return None
    text, kb = deposit_option_view(o)
    await reply(update, text, kb)
    return o


async def send_deposit_qr(update: Update, engine: Engine, oid: str) -> None:
    o = await show_deposit_option(update, engine, oid)
    if o is None:
        return
    png = await asyncio.to_thread(deposit.qr_png, o["address"])
    chat = update.effective_chat
    caption = (f"📱 <b>{esc(o['symbol'])} on {esc(deposit.chain_label(o['chain']))}</b>\n"
               f"<code>{esc(o['address'])}</code>\n"
               f"⚠️ Only send {esc(o['symbol'])} on {esc(deposit.chain_label(o['chain']))}.")
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Check Deposits", callback_data="depstatus"),
                                InlineKeyboardButton("⬅️ Deposit options", callback_data="deposit")]])
    await chat.send_photo(photo=io.BytesIO(png), caption=caption, parse_mode=ParseMode.HTML,
                          reply_markup=kb, filename=f"deposit-{o['chain']}-{o['symbol']}.png")


async def cmd_deposit(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    await show_deposit_menu(update, E(context, update))



# ---------------- withdrawals ----------------
WITHDRAW_STATE = "withdraw_flow"
WITHDRAW_CONNECT_TEXT = ("💸 <b>Withdraw</b>\n\n🔑 Connect your True Markets API key first so I can load "
                         "<b>your own</b> balances and send withdrawals from your wallet.\n"
                         "Tap <b>🔑 Connect API Key</b> or send /connect.")
WITHDRAW_DRY_TEXT = ("💸 <b>Withdraw</b>\n\nWithdrawals move <b>real funds</b>, so they only work in "
                     "<b>🔴 Live Mode</b>. You're currently in 🧪 DRY-RUN (paper).\n\n"
                     "Send /mode live and confirm live trading, then send /withdraw again.")


def clear_withdraw(context) -> None:
    try:
        context.user_data.pop(WITHDRAW_STATE, None)
    except Exception:  # noqa: BLE001
        pass


def _wd_cancel_kb(back: str | None = None) -> InlineKeyboardMarkup:
    row = []
    if back:
        row.append(InlineKeyboardButton("⬅️ Back", callback_data=back))
    row.append(InlineKeyboardButton("❌ Cancel", callback_data="wd:cancel"))
    return InlineKeyboardMarkup([row])


async def _withdraw_guard(update: Update, engine: Engine) -> bool:
    if not engine.client.has_key:
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔑 Connect API Key", callback_data="connect")],
                                   [InlineKeyboardButton("🏠 Menu", callback_data="menu")]])
        await reply(update, WITHDRAW_CONNECT_TEXT, kb)
        return False
    if engine.is_dry:
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Menu", callback_data="menu")]])
        await reply(update, WITHDRAW_DRY_TEXT, kb)
        return False
    return True


async def load_withdrawable(engine: Engine) -> list[dict]:
    balances = await engine.client.balances()
    catalog = await engine.client.list_gateway_assets()
    return withdraw.withdrawable_assets(balances, catalog)


def withdraw_assets_view(assets: list[dict]) -> tuple[str, InlineKeyboardMarkup]:
    lines = ["💸 <b>Withdraw</b>", "",
             "Send funds from your True Markets wallet to an external wallet address."]
    rows = []
    if assets:
        lines += ["", "<b>Step 1 of 5:</b> pick the asset to withdraw 👇"]
        for i, a in enumerate(assets):
            rows.append([InlineKeyboardButton(withdraw.asset_button_label(a), callback_data=f"wd:a:{i}")])
    else:
        lines += ["", "You have no withdrawable balance right now. Deposit funds first with /deposit."]
    rows.append([InlineKeyboardButton("📜 Recent Withdrawals", callback_data="wd:recent")])
    rows.append([InlineKeyboardButton("⬅️ Back", callback_data="menu")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def withdraw_networks_view(a: dict) -> tuple[str, InlineKeyboardMarkup]:
    nets = a["networks"]
    lines = ["💸 <b>Withdraw</b>", "",
             f"<b>Asset:</b> {esc(a['symbol'])} · available {withdraw.plain(a['available'])}",
             "", "<b>Step 2 of 5:</b> pick the destination network 👇",
             "Choose the network your receiving wallet uses. Sending on the wrong network can lose funds."]
    rows = []
    row = []
    for i, n in enumerate(nets):
        row.append(InlineKeyboardButton(withdraw.chain_label(n), callback_data=f"wd:n:{i}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([InlineKeyboardButton("⬅️ Back", callback_data="withdraw"),
                 InlineKeyboardButton("❌ Cancel", callback_data="wd:cancel")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def withdraw_address_prompt(st: dict) -> tuple[str, InlineKeyboardMarkup]:
    a = st["asset"]
    fam = withdraw.network_family(st["network"])
    hint = {"solana": "Solana addresses are 32–44 letters and numbers.",
            "evm": f"{withdraw.chain_label(st['network'])} addresses start with 0x followed by 40 characters.",
            "bitcoin": "Bitcoin addresses start with bc1, 1 or 3."}.get(fam, "")
    text = ("💸 <b>Withdraw</b>\n\n"
            f"<b>Asset:</b> {esc(a['symbol'])}\n"
            f"<b>Network:</b> {esc(withdraw.chain_label(st['network']))}\n\n"
            "<b>Step 3 of 5:</b> paste the <b>destination wallet address</b> below.\n"
            + (hint + "\n" if hint else "")
            + "Make sure the address belongs to you and supports this network.")
    return text, _wd_cancel_kb("wd:nets")


def withdraw_amount_prompt(st: dict) -> tuple[str, InlineKeyboardMarkup]:
    a = st["asset"]
    text = ("💸 <b>Withdraw</b>\n\n"
            f"<b>Asset:</b> {esc(a['symbol'])}\n"
            f"<b>Network:</b> {esc(withdraw.chain_label(st['network']))}\n"
            f"<b>Destination:</b>\n<code>{esc(st['address'])}</code>\n\n"
            f"<b>Available:</b> {withdraw.plain(a['available'])} {esc(a['symbol'])}\n\n"
            "<b>Step 4 of 5:</b> choose an amount below, or type a custom amount.")
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("25%", callback_data="wd:p:25"),
         InlineKeyboardButton("50%", callback_data="wd:p:50"),
         InlineKeyboardButton("MAX", callback_data="wd:p:max")],
        [InlineKeyboardButton("⬅️ Back", callback_data="wd:addr"),
         InlineKeyboardButton("❌ Cancel", callback_data="wd:cancel")],
    ])
    return text, kb


def withdraw_confirm_view(st: dict) -> tuple[str, InlineKeyboardMarkup]:
    text = "<b>Step 5 of 5</b>\n\n" + withdraw.confirm_text(st["asset"], st["network"], st["address"], st["amount"])
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ Confirm Withdrawal", callback_data=f"wd:confirm:{st['nonce']}")],
        [InlineKeyboardButton("⬅️ Change Amount", callback_data="wd:amt"),
         InlineKeyboardButton("❌ Cancel", callback_data="wd:cancel")],
    ])
    return text, kb


def withdraw_receipt_kb(tid: str) -> InlineKeyboardMarkup:
    rows = []
    if tid:
        rows.append([InlineKeyboardButton("🔄 Check Status", callback_data=f"wd:st:{tid}")])
    rows.append([InlineKeyboardButton("📜 Recent Withdrawals", callback_data="wd:recent"),
                 InlineKeyboardButton("⬅️ Back", callback_data="withdraw")])
    rows.append([InlineKeyboardButton("🏠 Menu", callback_data="menu")])
    return InlineKeyboardMarkup(rows)


async def show_withdraw_menu(update: Update, context: ContextTypes.DEFAULT_TYPE, engine: Engine) -> None:
    clear_withdraw(context)
    if not await _withdraw_guard(update, engine):
        return
    try:
        assets = await load_withdrawable(engine)
    except Exception as exc:  # noqa: BLE001
        log.warning("withdraw balances failed: %s", exc)
        await reply(update, "❌ Couldn't load your balances from True Markets right now. Try again shortly.")
        return
    context.user_data[WITHDRAW_STATE] = {"step": "asset", "assets": assets}
    text, kb = withdraw_assets_view(assets)
    await reply(update, text, kb)


async def show_recent_withdrawals(update: Update, engine: Engine) -> None:
    if not engine.client.has_key:
        await _withdraw_guard(update, engine)
        return
    try:
        rows = await engine.client.list_transfers(limit=20)
    except Exception as exc:  # noqa: BLE001
        log.warning("list transfers failed: %s", exc)
        await reply(update, "❌ Couldn't load your withdrawals right now. Try again shortly.")
        return
    kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔄 Refresh", callback_data="wd:recent"),
                                InlineKeyboardButton("⬅️ Back", callback_data="withdraw")]])
    await reply(update, withdraw.recent_text(rows, limit=10), kb)


async def handle_withdraw_callback(update: Update, context: ContextTypes.DEFAULT_TYPE, engine: Engine,
                                   data: str) -> None:
    if data == "withdraw":
        await show_withdraw_menu(update, context, engine)
        return
    if data == "wd:recent":
        clear_withdraw(context)
        await show_recent_withdrawals(update, engine)
        return
    if data == "wd:cancel":
        clear_withdraw(context)
        await reply(update, "❌ Withdrawal cancelled. Nothing was sent.", menu_for(context, update, engine))
        return
    if data.startswith("wd:st:"):
        tid = data[6:]
        if not engine.client.has_key:
            await _withdraw_guard(update, engine)
            return
        try:
            t = await engine.client.get_transfer(tid)
        except Exception as exc:  # noqa: BLE001
            log.warning("get transfer failed: %s", exc)
            await reply(update, "❌ Couldn't check this withdrawal right now. Try again shortly.",
                        withdraw_receipt_kb(tid))
            return
        await reply(update, withdraw.receipt_text(t), withdraw_receipt_kb(str(t.get("id") or tid)))
        return

    if not await _withdraw_guard(update, engine):
        clear_withdraw(context)
        return
    st = context.user_data.get(WITHDRAW_STATE)
    if not isinstance(st, dict):
        await show_withdraw_menu(update, context, engine)
        return

    if data.startswith("wd:a:"):
        try:
            idx = int(data[5:])
            a = st["assets"][idx]
        except (ValueError, KeyError, IndexError, TypeError):
            await show_withdraw_menu(update, context, engine)
            return
        st.update({"step": "network", "asset": a})
        for k in ("network", "address", "amount", "nonce"):
            st.pop(k, None)
        text, kb = withdraw_networks_view(a)
        await reply(update, text, kb)
        return

    if data == "wd:nets":
        a = st.get("asset")
        if not a:
            await show_withdraw_menu(update, context, engine)
            return
        st["step"] = "network"
        text, kb = withdraw_networks_view(a)
        await reply(update, text, kb)
        return

    if data.startswith("wd:n:"):
        a = st.get("asset")
        try:
            n = a["networks"][int(data[5:])]
        except (ValueError, KeyError, IndexError, TypeError):
            await reply(update, "That network isn't available. Start again with /withdraw.")
            return
        st["network"] = n
        st["step"] = "address"
        st.pop("address", None)
        st.pop("amount", None)
        text, kb = withdraw_address_prompt(st)
        await reply(update, text, kb)
        return

    if data == "wd:addr":
        if not st.get("network"):
            await show_withdraw_menu(update, context, engine)
            return
        st["step"] = "address"
        text, kb = withdraw_address_prompt(st)
        await reply(update, text, kb)
        return

    if data == "wd:amt":
        if not st.get("address"):
            await show_withdraw_menu(update, context, engine)
            return
        st["step"] = "amount"
        st.pop("nonce", None)
        text, kb = withdraw_amount_prompt(st)
        await reply(update, text, kb)
        return

    if data.startswith("wd:p:"):
        if st.get("step") not in ("amount",) or not st.get("address"):
            await reply(update, "That withdrawal step has expired. Start again with /withdraw.")
            return
        a = st["asset"]
        amt = withdraw.percent_amount(a["available"], data[5:], a.get("decimals"))
        if amt <= 0:
            text, kb = withdraw_amount_prompt(st)
            await reply(update, "That amount rounds down to 0. Type a custom amount instead.\n\n" + text, kb)
            return
        st["amount"] = amt
        st["step"] = "confirm"
        st["nonce"] = secrets.token_hex(4)
        text, kb = withdraw_confirm_view(st)
        await reply(update, text, kb)
        return

    if data.startswith("wd:confirm:"):
        nonce = data[len("wd:confirm:"):]
        if st.get("step") != "confirm" or not nonce or nonce != st.get("nonce"):
            await reply(update, "This confirmation is no longer active. Nothing was sent. Start again with /withdraw.")
            return
        # Lock immediately so a double tap can never send twice.
        st["step"] = "executing"
        st.pop("nonce", None)
        a = st["asset"]
        network = st["network"]
        address = st["address"]
        amount = st["amount"]
        await reply(update, "⏳ Submitting your withdrawal…")
        # Re-check the live available balance right before sending.
        try:
            fresh = await load_withdrawable(engine)
            current = next((x for x in fresh if x["asset_id"] == a["asset_id"]), None)
        except Exception as exc:  # noqa: BLE001
            log.warning("withdraw balance recheck failed: %s", exc)
            current = None
            fresh = None
        if fresh is not None and (current is None or amount > current["available"]):
            clear_withdraw(context)
            avail = withdraw.plain(current["available"]) if current else "0"
            await reply(update, f"❌ Your available {esc(a['symbol'])} balance is now {avail}, which is less than "
                                f"{withdraw.plain(amount)}. Nothing was sent. Start again with /withdraw.",
                        withdraw_receipt_kb(""))
            return
        send_network = network if a.get("send_network") else None
        try:
            result = await engine.client.withdraw(a["asset_id"], withdraw.plain(amount), address, network=send_network)
        except Exception as exc:  # noqa: BLE001
            clear_withdraw(context)
            created = getattr(exc, "transfer", None)
            log.warning("withdrawal failed for user %s: %s", getattr(update.effective_user, "id", "?"),
                        type(exc).__name__)
            text = "❌ " + withdraw.friendly_error(exc)
            tid = str((created or {}).get("id") or "")
            if tid:
                text += (f"\n\nA transfer was created but not completed (ID <code>{esc(tid)}</code>). "
                         "Check its status before trying again so you don't send twice.")
            else:
                text += "\n\nIf you're unsure whether it went through, check 📜 Recent Withdrawals before retrying."
            await reply(update, text, withdraw_receipt_kb(tid))
            return
        clear_withdraw(context)
        tid = str(result.get("id") or "")
        await reply(update, withdraw.receipt_text(result, a, network, address, amount), withdraw_receipt_kb(tid))
        return

    await reply(update, "That withdrawal step isn't available. Start again with /withdraw.")


async def handle_withdraw_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """Handle pasted address / typed amount while a withdrawal is in progress. Returns True if handled."""
    st = context.user_data.get(WITHDRAW_STATE)
    if not isinstance(st, dict) or st.get("step") not in ("address", "amount"):
        return False
    msg = update.effective_message
    if not msg or not msg.text:
        return False
    engine = E(context, update)
    if not engine.client.has_key or engine.is_dry:
        clear_withdraw(context)
        await _withdraw_guard(update, engine)
        return True
    text_in = msg.text.strip()
    if st["step"] == "address":
        ok, value = withdraw.validate_address(st.get("network"), text_in)
        if not ok:
            _, kb = withdraw_address_prompt(st)
            await msg.reply_text("❌ " + esc(value), reply_markup=kb, parse_mode=ParseMode.HTML)
            return True
        st["address"] = value
        st["step"] = "amount"
        text, kb = withdraw_amount_prompt(st)
        await msg.reply_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)
        return True
    a = st["asset"]
    ok, amount, err = withdraw.validate_amount(text_in, a["available"], a.get("decimals"))
    if not ok:
        _, kb = withdraw_amount_prompt(st)
        await msg.reply_text("❌ " + esc(err), reply_markup=kb, parse_mode=ParseMode.HTML)
        return True
    st["amount"] = amount
    st["step"] = "confirm"
    st["nonce"] = secrets.token_hex(4)
    text, kb = withdraw_confirm_view(st)
    await msg.reply_text(text, reply_markup=kb, parse_mode=ParseMode.HTML)
    return True


async def cmd_withdraw(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    context.user_data["awaiting_key"] = False
    context.user_data["awaiting_referral_code"] = False
    await show_withdraw_menu(update, context, E(context, update))


# ---------------- callbacks ----------------

# ---------------- public /leaderboard ----------------
def _lb_tf_label(tf: str) -> str:
    return {"today": "Today", "7d": "7D", "all": "All-Time"}.get(tf, "All-Time")


def leaderboard_keyboard(view: str, tf: str, caller_public: bool) -> InlineKeyboardMarkup:
    v = "referrals" if view == "referrals" else "volume"
    t = tf if tf in ("today", "7d", "all") else "all"
    priv_label = "🙈 Stay anonymous" if caller_public else "👁 Show my @handle"
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton(f"📊 Top Traders{' ✓' if v == 'volume' else ''}", callback_data=f"lb:volume:{t}"),
            InlineKeyboardButton(f"🔗 Top Referrers{' ✓' if v == 'referrals' else ''}", callback_data=f"lb:referrals:{t}"),
        ],
        [
            InlineKeyboardButton(f"Today{' ✓' if t == 'today' else ''}", callback_data=f"lb:{v}:today"),
            InlineKeyboardButton(f"7D{' ✓' if t == '7d' else ''}", callback_data=f"lb:{v}:7d"),
            InlineKeyboardButton(f"All-Time{' ✓' if t == 'all' else ''}", callback_data=f"lb:{v}:all"),
        ],
        [InlineKeyboardButton(priv_label, callback_data=f"lb:privacy:{v}:{t}")],
        [
            InlineKeyboardButton("🔄 Refresh", callback_data=f"lb:{v}:{t}"),
            InlineKeyboardButton("🏠 Menu", callback_data="menu"),
        ],
    ])


def leaderboard_view(store: Store, caller_user_id: int | str, view: str = "volume",
                     timeframe: str = "all", now: float | None = None) -> tuple[str, InlineKeyboardMarkup]:
    v = "referrals" if (view or "").strip().lower() in ("referrals", "ref", "referrers") else "volume"
    tf_raw = (timeframe or "all").strip().lower()
    tf = "today" if tf_raw in ("today", "day", "daily", "24h", "1d") else ("7d" if tf_raw in ("7d", "week", "weekly") else "all")
    medals = {1: "🥇", 2: "🥈", 3: "🥉"}

    if v == "volume":
        data = store.get_volume_leaderboard(timeframe=tf, limit=10, caller_user_id=caller_user_id, now=now)
        lines = [f"<b>🏆 Top Traders · Live Volume ({_lb_tf_label(data['timeframe'])})</b>"]
        if not data["entries"]:
            lines.append("\nNo live filled volume recorded in this timeframe yet.")
        else:
            lines.append("")
            for e in data["entries"]:
                prefix = medals.get(e["rank"], f"#{e['rank']}")
                lines.append(f"{prefix} <b>{esc(e['display_name'])}</b> — {usd(e['live_volume'])} ({e['fills']} fills)")
        c = data["caller"]
        rank_s = f"#{c['rank']} of {data['total_traders']}" if c["rank"] else "Unranked"
        vis_s = "Public (@handle)" if c["is_public"] else "Anonymous"
        lines.append(f"\n<b>Your rank:</b> {rank_s} · {esc(c['display_name'])}")
        lines.append(f"<b>Your live volume:</b> {usd(c['live_volume'])} ({c['fills']} fills)")
        lines.append(f"<b>Privacy:</b> {vis_s}")
        return "\n".join(lines), leaderboard_keyboard(v, data["timeframe"], bool(c["is_public"]))

    data = store.get_referral_leaderboard(timeframe=tf, limit=10, caller_user_id=caller_user_id, now=now)
    lines = [f"<b>🏆 Top Referrers · Referred Live Volume ({_lb_tf_label(data['timeframe'])})</b>"]
    if not data["entries"]:
        lines.append("\nNo referrals recorded yet. Share your link with /referral.")
    else:
        lines.append("")
        for e in data["entries"]:
            prefix = medals.get(e["rank"], f"#{e['rank']}")
            lines.append(
                f"{prefix} <b>{esc(e['display_name'])}</b> — {usd(e['referred_volume'])} "
                f"({e['active_traders']} active / {e['invited_count']} invited)"
            )
    c = data["caller"]
    rank_s = f"#{c['rank']} of {data['total_referrers']}" if c["rank"] else "Unranked"
    vis_s = "Public (@handle)" if c["is_public"] else "Anonymous"
    lines.append(f"\n<b>Your rank:</b> {rank_s} · {esc(c['display_name'])}")
    lines.append(
        f"<b>Your referred volume:</b> {usd(c['referred_volume'])} "
        f"({c['active_traders']} active / {c['invited_count']} invited)"
    )
    lines.append(f"<b>Privacy:</b> {vis_s}")
    return "\n".join(lines), leaderboard_keyboard(v, data["timeframe"], bool(c["is_public"]))


async def cmd_leaderboard(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    store: Store = context.application.bot_data["store"]
    uid = update.effective_user.id
    args = [a.lower() for a in (context.args or [])]
    view = "volume"
    tf = "all"
    for a in args:
        if a in ("ref", "refs", "referral", "referrals", "referrers"):
            view = "referrals"
        elif a in ("vol", "volume", "traders"):
            view = "volume"
        elif a in ("today", "day", "daily", "24h", "1d", "7d", "week", "weekly", "all"):
            tf = a
    text, kb = leaderboard_view(store, uid, view=view, timeframe=tf)
    await reply(update, text, kb)


# ---------------- /alerts & daily recap ----------------
def alerts_keyboard(prefs: dict) -> InlineKeyboardMarkup:
    recap_s = "ON" if prefs["daily_recap"] else "OFF"
    loop_s = "ON" if prefs["loop_alerts"] else "OFF"
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(f"🔔 Daily Recap: {recap_s}", callback_data="alerts:toggle:recap")],
        [InlineKeyboardButton(f"🚨 Loop Alerts: {loop_s}", callback_data="alerts:toggle:loop")],
        [InlineKeyboardButton("📊 Send Recap Now", callback_data="alerts:recap_now")],
        [InlineKeyboardButton("🏠 Menu", callback_data="menu")],
    ])


def alerts_view(store: Store, user_id: int | str) -> tuple[str, InlineKeyboardMarkup]:
    prefs = store.get_user_preferences(user_id)
    recap_s = "✅ ON (daily ~21:00 WAT / 20:00 UTC)" if prefs["daily_recap"] else "🔇 OFF"
    loop_s = "✅ ON (instant ping on limits/errors)" if prefs["loop_alerts"] else "🔇 OFF"
    text = (
        "<b>🔔 Alerts &amp; Daily Recap</b>\n\n"
        f"<b>Daily Recap:</b> {recap_s}\n"
        f"<b>Loop Alerts:</b> {loop_s}\n\n"
        "• <b>Loop Alerts</b> ping you immediately if an auto loop hits your daily volume/loss limit, the $200,000 cap, or repeated API errors.\n"
        "• <b>Daily Recap</b> summarizes your fills, live volume farmed, net PnL, and active referrals."
    )
    return text, alerts_keyboard(prefs)


def build_daily_recap_text(store: Store, user_id: int | str, active_loops: int = 0,
                           now: float | None = None) -> tuple[str, dict]:
    uid = str(user_id)
    ts = now if now is not None else time.time()
    day_label = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%d")
    perf = store.performance_stats("live", timeframe="today", user_id=uid, now=ts)
    all_perf = store.performance_stats("live", timeframe="all", user_id=uid, now=ts)
    ref = store.get_referral_stats(uid, recent_limit=0)

    fills = int(perf["fills"])
    vol = perf["volume"]
    net_pnl = perf["realized_pnl"]
    pts = perf["points"]
    maker_pct = f"{perf['maker_ratio']:.1f}%" if vol > 0 else "—"
    has_activity = fills > 0 or vol > 0 or ref["active_traders"] > 0 or active_loops > 0

    lines = [
        f"<b>📊 Daily Recap · {day_label} (UTC)</b>",
        "",
        f"<b>Today's Live Volume:</b> {usd(vol)}",
        f"<b>Fills:</b> {fills} · <b>Maker Share:</b> {maker_pct}",
        f"<b>Net Realized PnL:</b> {_signed_usd(net_pnl)}",
        f"<b>Est. Arena Points:</b> {pts:,.1f}",
        f"<b>Active Loops:</b> {active_loops}",
        "",
        f"<b>Referrals:</b> {ref['active_traders']} active / {ref['invited_count']} invited · "
        f"Referred Vol: {usd(ref['total_referred_volume'])}",
        f"<b>All-Time Live Volume:</b> {usd(all_perf['volume'])}",
    ]
    return "\n".join(lines), {
        "day": day_label,
        "fills": fills,
        "volume": vol,
        "net_pnl": net_pnl,
        "est_points": pts,
        "active_referrals": ref["active_traders"],
        "referred_volume": ref["total_referred_volume"],
        "has_activity": has_activity,
    }


async def send_daily_recaps(application: Application, now: float | None = None, force: bool = False) -> dict:
    """Send daily recap digests to opted-in users who haven't received today's recap yet."""
    store: Store = application.bot_data["store"]
    ts = now if now is not None else time.time()
    dt = datetime.fromtimestamp(ts, tz=timezone.utc)
    day_str = dt.strftime("%Y-%m-%d")
    recap_hour_utc = int(os.environ.get("DAILY_RECAP_UTC_HOUR", "20"))
    if not force and dt.hour < recap_hour_utc:
        return {"day": day_str, "sent": 0, "skipped": 0, "reason": "before_schedule"}

    targets = store.list_recap_targets(day_str)
    sent = 0
    skipped = 0
    errors = 0
    engines_map: dict[int, Engine] = application.bot_data.get("engines") or {}
    owner_eng: Engine | None = application.bot_data.get("owner_engine")

    for t in targets:
        uid = t["user_id"]
        chat_id = t["chat_id"]
        eng = engines_map.get(int(uid)) if uid.isdigit() else None
        if eng is None and owner_eng is not None and (uid == "0" or (uid.isdigit() and is_owner(store, int(uid)))):
            eng = owner_eng
        active_loops = len(eng.auto_status()) if eng is not None else 0
        text, meta = build_daily_recap_text(store, uid, active_loops=active_loops, now=ts)
        if not force and not meta["has_activity"] and not store.has_user_key(uid):
            skipped += 1
            continue
        try:
            await application.bot.send_message(
                int(chat_id), text,
                reply_markup=InlineKeyboardMarkup([
                    [InlineKeyboardButton("📈 Full Stats", callback_data="stats"),
                     InlineKeyboardButton("🔔 Alert Settings", callback_data="alerts:view")]
                ]),
                parse_mode=ParseMode.HTML,
            )
            store.set_user_preferences(uid, recap_last_sent_day=day_str)
            sent += 1
        except Exception as exc:  # noqa: BLE001
            log.warning("daily recap send failed for user %s: %s", uid, exc)
            errors += 1
    return {"day": day_str, "sent": sent, "skipped": skipped, "errors": errors}




async def _daily_recap_loop(application: Application) -> None:
    interval = float(os.environ.get("DAILY_RECAP_POLL_SEC", "60"))
    try:
        while True:
            try:
                res = await send_daily_recaps(application)
                if res.get("sent"):
                    log.info("daily recaps sent: %s", res)
            except Exception:  # noqa: BLE001
                log.exception("daily recap scheduler error")
            await asyncio.sleep(max(10.0, interval))
    except asyncio.CancelledError:
        return


async def cmd_alerts(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    store: Store = context.application.bot_data["store"]
    text, kb = alerts_view(store, update.effective_user.id)
    await reply(update, text, kb)


# ---------------- /preset (Safe / Balanced / Fast) ----------------
def preset_menu_view(engine: Engine) -> tuple[str, InlineKeyboardMarkup]:
    active = engine.active_preset()
    lines = [
        f"<b>🎛 Strategy Presets</b> · {mode_tag(engine)}",
        f"Active preset: <b>{STRATEGY_PRESETS[active]['label'] if active else 'Custom'}</b>",
        "",
    ]
    for key in ("safe", "balanced", "fast"):
        p = STRATEGY_PRESETS[key]
        mark = " ← active" if active == key else ""
        lines.append(
            f"<b>{p['label']}</b>{mark}\n"
            f"• {esc(p['summary'])}\n"
            f"• Order: <b>{usd(p['usd_per_trade'])}</b> (max {usd(p['max_order'])}) · Hold: <b>{delay_label(p['delay_sec'])}</b>\n"
            f"• Requotes on book changes (up to {p['maker_max_requotes']}×) · Offset: <b>{p['maker_spread_ticks']} tick</b>\n"
            f"• Daily caps: Vol <b>{usd(p['max_vol'])}</b> · Loss <b>{usd(p['max_loss'])}</b>\n"
        )
    kb = InlineKeyboardMarkup([
        preset_buttons_row(engine),
        [InlineKeyboardButton("🤖 Open Auto Trade", callback_data="auto"),
         InlineKeyboardButton("🏠 Menu", callback_data="menu")],
    ])
    return "\n".join(lines), kb


def preset_applied_view(engine: Engine, p: dict) -> tuple[str, InlineKeyboardMarkup]:
    amt_s = fmt(p["usd_per_trade"])
    delay_s = str(int(p["delay_sec"]))
    text = (
        f"✅ <b>Preset Applied: {p['label']}</b> · {mode_tag(engine)}\n\n"
        f"<b>Execution:</b> {strategy_label(p['strategy'])}\n"
        f"<b>Default Order Size:</b> {usd(p['usd_per_trade'])} (Max order: {usd(p['max_order'])})\n"
        f"<b>Hold Delay:</b> {delay_label(p['delay_sec'])}\n"
        f"<b>Maker Requote:</b> when another order beats the price (up to {p['maker_max_requotes']}×)\n"
        f"<b>Spread Offset:</b> {p['maker_spread_ticks']} tick{'s' if p['maker_spread_ticks'] != 1 else ''}\n"
        f"<b>Daily Volume Cap:</b> {usd(p['max_vol'])}\n"
        f"<b>Daily Loss Limit:</b> {usd(p['max_loss'])}\n\n"
        "Ready to farm with one tap 👇"
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton(f"🔄 Start Auto-Rotate ({usd(p['usd_per_trade'])} · {delay_label(p['delay_sec'])})",
                              callback_data=f"arot:g:{amt_s}:{delay_s}:3")],
        [InlineKeyboardButton("🤖 Pick a Single Market", callback_data="auto")],
        preset_buttons_row(engine),
        [InlineKeyboardButton("🏠 Menu", callback_data="menu")],
    ])
    return text, kb


async def cmd_preset(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    args = list(context.args or [])
    if not args:
        text, kb = preset_menu_view(engine)
        await reply(update, text, kb)
        return
    try:
        p = engine.apply_preset(args[0])
        text, kb = preset_applied_view(engine, p)
        await reply(update, text, kb)
    except TradeError as exc:
        text, kb = preset_menu_view(engine)
        await reply(update, "❌ " + esc(exc) + "\n\n" + text, kb)



# ---------------- /skew (Inventory-Aware Maker Skew) ----------------
async def skew_view(engine: Engine) -> tuple[str, InlineKeyboardMarkup]:
    enabled = engine.inventory_skew_enabled()
    state_s = "🟢 ON" if enabled else "⚪ OFF"
    lines = [
        f"<b>⚖️ Inventory-Aware Maker Skew</b> · {mode_tag(engine)}",
        f"Status: <b>{state_s}</b>",
        "",
        "Automatically adjusts Maker-First bid/ask quotes based on your base vs USDC balance:",
        "• <b>Heavy base (&gt;65%):</b> backs off the bid (+1 to +3 ticks) &amp; tightens the ask to best ask (strictly passive, never crosses).",
        "• <b>Heavy USDC (&gt;65%):</b> tightens the bid to best bid &amp; backs off the ask (+1 to +3 ticks).",
        "• <b>Balanced (35%–65%):</b> neutral quoting at standard maker ticks.",
    ]
    jobs = engine.auto_status()
    if jobs:
        lines.append("")
        lines.append("<b>Active loop inventory:</b>")
        for j in jobs:
            sym = j.get("current_symbol") or j["symbol"]
            if sym == ROTATE_SYMBOL:
                continue
            try:
                sk = await engine.inventory_skew_for(sym)
                pct = sk["base_ratio"] * D(100)
                lines.append(f"• <b>{esc(sym)}</b>: {pct:.0f}% base · {_skew_badge(sk)}")
            except Exception:  # noqa: BLE001
                pass
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton(
            "⚪ Turn Maker Skew OFF" if enabled else "🟢 Turn Maker Skew ON",
            callback_data="skew:toggle",
        )],
        [InlineKeyboardButton("🤖 Auto Trade", callback_data="auto"),
         InlineKeyboardButton("🏠 Menu", callback_data="menu")],
    ])
    return "\n".join(lines), kb


async def cmd_skew(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    args = [a.strip().lower() for a in (context.args or [])]
    if args:
        if args[0] in ("on", "enable", "true", "1"):
            engine.set_inventory_skew(True)
        elif args[0] in ("off", "disable", "false", "0"):
            engine.set_inventory_skew(False)
        elif args[0] == "toggle":
            engine.set_inventory_skew(not engine.inventory_skew_enabled())
    text, kb = await skew_view(engine)
    await reply(update, text, kb)


async def cmd_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    await reply(update, auto_status_text(engine), auto_running_keyboard(engine))


# ---------------- /execution (Execution Quality Telemetry) ----------------
def execution_keyboard(tf: str) -> InlineKeyboardMarkup:
    cur = tf if tf in ("today", "7d", "all") else "all"
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton(f"Today{' ✓' if cur == 'today' else ''}", callback_data="exec:today"),
            InlineKeyboardButton(f"7D{' ✓' if cur == '7d' else ''}", callback_data="exec:7d"),
            InlineKeyboardButton(f"All-Time{' ✓' if cur == 'all' else ''}", callback_data="exec:all"),
        ],
        [
            InlineKeyboardButton("🔄 Refresh", callback_data=f"exec:refresh:{cur}"),
            InlineKeyboardButton("📄 Export CSV", callback_data="export:live"),
        ],
        [InlineKeyboardButton("🏠 Menu", callback_data="menu")],
    ])


async def execution_view(engine: Engine, timeframe: str = "all", refresh: bool = False) -> tuple[str, InlineKeyboardMarkup]:
    tf = (timeframe or "all").strip().lower()
    if tf in ("day", "daily", "24h", "1d"):
        tf = "today"
    elif tf in ("week", "weekly", "7days"):
        tf = "7d"
    elif tf not in ("today", "7d", "all"):
        tf = "all"

    if not engine.is_dry and engine.client.has_key:
        if refresh:
            try:
                await engine.sync_live_fills(max_age=0)
            except Exception:  # noqa: BLE001
                pass
        else:
            engine.request_live_fill_sync(max_age=60)

    t = await asyncio.to_thread(engine.store.execution_telemetry, mode="live", timeframe=tf)
    tf_label = {"today": "Today (UTC)", "7d": "Last 7 Days", "all": "All-Time"}[tf]
    lines = [
        f"<b>🎯 Execution Quality Telemetry</b> · <b>{tf_label}</b>",
        f"Scope: <b>LIVE trades</b> · Current mode: {mode_tag(engine)}",
        "",
    ]

    if t["total_fills"] == 0:
        lines.append("No live fills recorded for this timeframe yet.")
        dry_t = await asyncio.to_thread(engine.store.execution_telemetry, mode="dry", timeframe=tf)
        if dry_t["total_fills"] > 0:
            dr_rate = f"{dry_t['maker_fill_rate_pct']:.1f}%" if dry_t["maker_fill_rate_pct"] is not None else "n/a"
            dr_sp = f"{dry_t['avg_spread_captured_bps']:+.2f} bps" if dry_t["avg_spread_captured_bps"] is not None else "n/a"
            lines.append(
                f"<i>🧪 Dry-run preview ({dry_t['total_fills']} fills): "
                f"Maker fill rate {dr_rate} · Avg spread {dr_sp} · Vol {usd(dry_t['total_volume_usd'])}</i>"
            )
        lines.append("")
        lines.append("Switch to Live Mode and run Maker-First quoting to build live execution telemetry.")
    else:
        m_rate = f"{t['maker_fill_rate_pct']:.1f}%" if t["maker_fill_rate_pct"] is not None else "n/a"
        m_vol_pct = f"{t['maker_volume_pct']:.1f}%" if t["maker_volume_pct"] is not None else "n/a"
        sp_s = f"{t['avg_spread_captured_bps']:+.2f} bps ({t['completed_cycles']} cycles)" if t["avg_spread_captured_bps"] is not None else "n/a (no completed cycles)"
        rq_s = f"{t['requote_to_fill_ratio']:.2f}× ({t['total_requotes']} requotes / {t['total_fills']} fills)" if t["requote_to_fill_ratio"] is not None else "n/a"
        mult_s = f"{t['effective_multiplier']:.2f}×" if t["effective_multiplier"] is not None else "1.00×"

        lines.extend([
            f"• <b>Maker Fill Rate:</b> {m_rate} ({t['maker_fills']}/{t['total_fills']} fills · {m_vol_pct} of volume)",
            f"• <b>Avg Spread Captured:</b> {sp_s}",
            f"• <b>Requote-to-Fill Ratio:</b> {rq_s}",
            f"• <b>Live Volume:</b> {usd(t['total_volume_usd'])} (Maker {usd(t['maker_volume_usd'])} · Taker {usd(t['taker_volume_usd'])})",
            "",
            "<b>⚡ Est. 3× Arena Points Impact:</b>",
            f"• Maker (3×) + Taker (1×): <b>{t['est_points_actual']:,.1f} pts</b> ({mult_s} effective)",
            f"• If all Taker (1×): {t['est_points_taker_only']:,.1f} pts",
            f"• Maker advantage: <b>+{t['est_points_gain']:,.1f} extra pts</b>",
        ])

    return "\n".join(lines), execution_keyboard(tf)


async def cmd_execution(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    tf = context.args[0].lower() if context.args else "all"
    text, kb = await execution_view(engine, tf)
    await reply(update, text, kb)


# ---------------- /export (One-Tap CSV Trade Export) ----------------
def export_view(engine: Engine) -> tuple[str, InlineKeyboardMarkup]:
    if not engine.is_dry and engine.client.has_key:
        engine.request_live_fill_sync(max_age=60)
    counts = engine.store.export_trade_counts()
    text = (
        f"<b>📄 CSV Trade Export</b> · {mode_tag(engine)}\n\n"
        "Download your filled trade history as a UTF-8 CSV file (timestamps, pair, side, "
        "maker/taker role, price, qty, notional, fee, realized PnL, and order ID).\n\n"
        f"• Live Trades: <b>{counts['live']}</b>\n"
        f"• All Trades (Live + Dry-Run): <b>{counts['all']}</b>\n"
        f"• Last 30 Days: <b>{counts['30d']}</b>\n\n"
        "Tap a filter below to download 👇"
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton(f"📄 Live Trades ({counts['live']})", callback_data="export:live")],
        [InlineKeyboardButton(f"📄 All Trades ({counts['all']})", callback_data="export:all"),
         InlineKeyboardButton(f"📄 Last 30 Days ({counts['30d']})", callback_data="export:30d")],
        [InlineKeyboardButton("🎯 Execution Telemetry", callback_data="exec:all"),
         InlineKeyboardButton("🏠 Menu", callback_data="menu")],
    ])
    return text, kb


async def send_export_csv(update: Update, engine: Engine, scope: str = "live") -> None:
    sc = (scope or "live").strip().lower()
    if sc not in ("live", "all", "30d"):
        sc = "live"
    if sc in ("live", "all", "30d") and not engine.is_dry and engine.client.has_key:
        engine.request_live_fill_sync(max_age=60)
    csv_bytes, count, filename = await asyncio.to_thread(engine.store.export_trades_csv, scope=sc)
    labels = {"live": "Live Trades", "all": "All Trades", "30d": "Last 30 Days"}
    if count == 0:
        _, kb = export_view(engine)
        await reply(
            update,
            f"<b>📄 CSV Trade Export</b>\n\nNo filled trades found for <b>{labels[sc]}</b> yet. "
            "Place a trade or run Auto Trade first, then export anytime.",
            kb,
        )
        return
    bio = io.BytesIO(csv_bytes)
    bio.name = filename
    msg = update.callback_query.message if update.callback_query else update.effective_message
    caption = f"📄 True Market Bot — {labels[sc]} ({count} fills)"
    await msg.reply_document(document=bio, filename=filename, caption=caption)


async def cmd_export(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    engine = E(context, update)
    args = [a.strip().lower() for a in (context.args or [])]
    if args:
        sc = "30d" if args[0] in ("30d", "month", "last30") else ("all" if args[0] == "all" else "live")
        await send_export_csv(update, engine, scope=sc)
        return
    text, kb = export_view(engine)
    await reply(update, text, kb)




# ---------------- unified /settings hub & custom buttons ----------------
SETTINGS_LIMIT_PRESETS: dict[str, list[Decimal]] = {
    "max_order": [D("25"), D("50"), D("100"), D("250"), D("500")],
    "max_vol": [D("1000"), D("5000"), D("15000"), D("30000"), D("100000"), D("200000")],
    "max_loss": [D("25"), D("50"), D("100"), D("250"), D("500")],
}

SETTINGS_LIMIT_META: dict[str, tuple[str, str]] = {
    "max_order": ("Max Order USD", "Maximum USD size of any single manual or auto order (default $500, min $1)."),
    "max_vol": ("Daily Volume Limit", "Maximum total trading volume per UTC day (hard cap $200,000)."),
    "max_loss": ("Daily Loss Limit", "Maximum realized daily loss before auto-trading halts."),
}


def clear_settings_input(context: ContextTypes.DEFAULT_TYPE) -> None:
    context.user_data.pop("awaiting_settings_input", None)


def _format_quick_sizes(sizes: list[Decimal]) -> str:
    return " / ".join(f"${fmt(s)}" for s in sizes)


def _layout_label(layout: str) -> str:
    return {"compact": "Compact", "trader": "Trader", "full": "Full", "custom": "Custom"}.get(layout, "Trader")


def settings_main_view(store: Store, uid: int | str, engine: Engine, owner: bool = False) -> tuple[str, InlineKeyboardMarkup]:
    prefs = store.get_user_preferences(uid)
    lim = engine.limits()
    sizes = engine.quick_sizes()
    preset = engine.active_preset()
    preset_lbl = STRATEGY_PRESETS[preset]["label"] if preset in STRATEGY_PRESETS else "Custom"
    key_meta = store.get_user_key_meta(uid)
    if key_meta:
        key_status = f"Connected (<code>{esc(key_meta['key_id'][:8])}…</code>)"
    elif owner and engine.client.has_key:
        key_status = "Connected (Server Owner Key)"
    else:
        key_status = "Not connected"

    text = (
        "⚙️ <b>Settings Hub</b>\n"
        "Configure your buttons, strategy, risk caps, alerts &amp; API key in one place.\n\n"
        f"• <b>Mode:</b> {mode_tag(engine)}\n"
        f"• <b>Strategy:</b> {strategy_label(engine.auto_strategy())} · Preset: <b>{esc(preset_lbl)}</b>\n"
        f"• <b>Maker Skew:</b> {'ON' if engine.inventory_skew_enabled() else 'OFF'} · "
        f"<b>Auto-Rotate:</b> Top {prefs['auto_rotate_top_n']} pairs\n"
        f"• <b>Limits:</b> Order {usd(lim['max_order'])} · Daily Vol {usd(lim['max_vol'])} · Loss {usd(lim['max_loss'])}\n"
        f"• <b>Quick Sizes:</b> <code>{esc(_format_quick_sizes(sizes))}</code>\n"
        f"• <b>Menu Keyboard:</b> {_layout_label(prefs['menu_layout'])} ({len(prefs['menu_buttons'])} shortcuts + 3 core)\n"
        f"• <b>Alerts:</b> Loop {'ON' if prefs['loop_alerts'] else 'OFF'} · Recap {'ON' if prefs['daily_recap'] else 'OFF'} · "
        f"LB: {'@handle' if prefs['leaderboard_public'] else 'Anonymous'}\n"
        f"• <b>API Key:</b> {key_status}"
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🎛 Customize Buttons", callback_data="set:buttons")],
        [InlineKeyboardButton("🤖 Trading & Strategy", callback_data="set:trading"),
         InlineKeyboardButton("🛡 Risk & Limits", callback_data="set:limits")],
        [InlineKeyboardButton("🔔 Alerts & Privacy", callback_data="set:alerts"),
         InlineKeyboardButton("🔑 Account & API", callback_data="set:account")],
        [InlineKeyboardButton("🏠 Main Menu", callback_data="menu")],
    ])
    return text, kb


def settings_buttons_view(store: Store, uid: int | str, engine: Engine) -> tuple[str, InlineKeyboardMarkup]:
    prefs = store.get_user_preferences(uid)
    sizes = engine.quick_sizes()
    text = (
        "🎛 <b>Customize Buttons</b>\n\n"
        f"⌨️ <b>Menu Keyboard:</b> {_layout_label(prefs['menu_layout'])} ({len(prefs['menu_buttons'])} optional shortcuts + 3 core buttons)\n"
        f"💵 <b>Quick Order Sizes:</b> <code>{esc(_format_quick_sizes(sizes))}</code>\n\n"
        "Choose what you want to customize:"
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("⌨️ Menu Keyboard Buttons", callback_data="set:menu")],
        [InlineKeyboardButton("💵 Quick Order Sizes", callback_data="set:sizes")],
        [InlineKeyboardButton("🔄 Refresh Keyboard Now", callback_data="set:menu:refresh")],
        [InlineKeyboardButton("⬅️ Back to Settings", callback_data="set:main")],
    ])
    return text, kb


def settings_menu_kb_view(store: Store, uid: int | str) -> tuple[str, InlineKeyboardMarkup]:
    prefs = store.get_user_preferences(uid)
    enabled = set(prefs["menu_buttons"])
    lay = prefs["menu_layout"]
    text = (
        "⌨️ <b>Menu Keyboard Customization</b>\n\n"
        f"Active layout: <b>{_layout_label(lay)}</b> ({len(enabled)} shortcuts enabled)\n"
        "Tap any shortcut below to toggle it on/off, or pick a one-tap layout preset. "
        "Your Telegram keyboard updates immediately.\n\n"
        "<i>Core buttons (🤖 Auto Trade, 🛑 Stop, ⚙️ Settings) always stay pinned for safety.</i>"
    )
    rows: list[list[InlineKeyboardButton]] = [
        [
            InlineKeyboardButton(f"Compact{' ✓' if lay == 'compact' else ''}", callback_data="set:menu:layout:compact"),
            InlineKeyboardButton(f"Trader{' ✓' if lay == 'trader' else ''}", callback_data="set:menu:layout:trader"),
            InlineKeyboardButton(f"Full{' ✓' if lay == 'full' else ''}", callback_data="set:menu:layout:full"),
        ],
    ]
    cur_row: list[InlineKeyboardButton] = []
    for key, label in MENU_OPTIONAL_BUTTONS:
        mark = "✅" if key in enabled else "⬜"
        cur_row.append(InlineKeyboardButton(f"{mark} {label}", callback_data=f"set:menu:tog:{key}"))
        if len(cur_row) == 2:
            rows.append(cur_row)
            cur_row = []
    if cur_row:
        rows.append(cur_row)
    rows.append([InlineKeyboardButton("♻️ Reset Defaults", callback_data="set:menu:reset")])
    rows.append([
        InlineKeyboardButton("⬅️ Customize Buttons", callback_data="set:buttons"),
        InlineKeyboardButton("⬅️ Back to Settings", callback_data="set:main"),
    ])
    return text, InlineKeyboardMarkup(rows)


def settings_quick_sizes_view(store: Store, uid: int | str, engine: Engine) -> tuple[str, InlineKeyboardMarkup]:
    sizes = engine.quick_sizes()
    lim = engine.limits()["max_order"]
    over = [s for s in sizes if s > lim]
    note = ""
    if over:
        note = (f"\n⚠️ <i>Note: sizes above your current Max Order ({usd(lim)}) are hidden on trade pickers "
                "until you raise Max Order in Risk &amp; Limits.</i>")
    text = (
        "💵 <b>Custom Quick-Size Buttons</b>\n\n"
        f"Current buttons: <b>{esc(_format_quick_sizes(sizes))}</b>\n"
        f"Active Max Order cap: <b>{usd(lim)}</b>{note}\n\n"
        "Pick a preset pack or enter 4 or 6 custom USD amounts:"
    )
    def _is_pack(name: str) -> bool:
        return list(rules.QUICK_SIZE_PRESETS[name]) == sizes
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton(f"Micro: $10/$25/$50/$100{' ✓' if _is_pack('micro') else ''}", callback_data="set:sizes:preset:micro")],
        [InlineKeyboardButton(f"Standard: $5/$10/$20/$30/$50/$100{' ✓' if _is_pack('standard') else ''}", callback_data="set:sizes:preset:standard")],
        [InlineKeyboardButton(f"Pro: $100/$250/$500/$1000{' ✓' if _is_pack('pro') else ''}", callback_data="set:sizes:preset:pro")],
        [InlineKeyboardButton("✏️ Enter Custom Sizes", callback_data="set:sizes:custom"),
         InlineKeyboardButton("♻️ Reset Defaults", callback_data="set:sizes:reset")],
        [InlineKeyboardButton("⬅️ Customize Buttons", callback_data="set:buttons"),
         InlineKeyboardButton("⬅️ Back to Settings", callback_data="set:main")],
    ])
    return text, kb


def settings_trading_view(store: Store, uid: int | str, engine: Engine) -> tuple[str, InlineKeyboardMarkup]:
    prefs = store.get_user_preferences(uid)
    strat = engine.auto_strategy()
    skew_on = engine.inventory_skew_enabled()
    rot_n = int(prefs.get("auto_rotate_top_n", 3))
    preset = engine.active_preset()
    preset_lbl = STRATEGY_PRESETS[preset]["label"] if preset in STRATEGY_PRESETS else "Custom"
    text = (
        "🤖 <b>Trading &amp; Strategy</b>\n\n"
        f"• <b>Mode:</b> {mode_tag(engine)}\n"
        f"• <b>Strategy Preset:</b> <b>{esc(preset_lbl)}</b>\n"
        f"• <b>Default Quote Mode:</b> <b>{strategy_label(strat)}</b>\n"
        f"• <b>Inventory-Aware Maker Skew:</b> <b>{'ON' if skew_on else 'OFF'}</b>\n"
        f"• <b>Auto-Rotate Pair Count:</b> <b>Top {rot_n} pairs</b>"
    )
    mode_btn = (
        InlineKeyboardButton("🟢 Switch to Live Mode", callback_data="set:mode:live")
        if engine.is_dry else
        InlineKeyboardButton("🧪 Switch to Dry-Run", callback_data="set:mode:dry")
    )
    preset_row = [
        InlineKeyboardButton(
            f"{STRATEGY_PRESETS[k]['label']}{' ✓' if preset == k else ''}",
            callback_data=f"set:preset:{k}",
        )
        for k in ("safe", "balanced", "fast")
    ]
    rot_row = [
        InlineKeyboardButton(f"Top {n}{' ✓' if rot_n == n else ''}", callback_data=f"set:rot:{n}")
        for n in (2, 3, 5)
    ]
    kb = InlineKeyboardMarkup([
        [mode_btn],
        preset_row,
        [InlineKeyboardButton(f"Quote Mode: {strategy_label(strat)} (switch)", callback_data="set:quote:toggle")],
        [InlineKeyboardButton(f"⚖️ Maker Skew: {'ON' if skew_on else 'OFF'} (toggle)", callback_data="set:skew:toggle")],
        rot_row,
        [InlineKeyboardButton("⬅️ Back to Settings", callback_data="set:main")],
    ])
    return text, kb


def settings_limits_view(engine: Engine) -> tuple[str, InlineKeyboardMarkup]:
    lim = engine.limits()
    used_vol = engine.daily_volume()
    text = (
        "🛡 <b>Risk &amp; Limits</b>\n\n"
        f"• <b>Max Order USD:</b> <b>{usd(lim['max_order'])}</b>\n"
        f"• <b>Daily Volume Limit:</b> <b>{usd(lim['max_vol'])}</b> (hard cap $200,000)\n"
        f"• <b>Daily Loss Limit:</b> <b>{usd(lim['max_loss'])}</b>\n"
        f"• <b>Today's Volume ({'DRY' if engine.is_dry else 'LIVE'}):</b> {usd(used_vol)}\n\n"
        "Select a limit to edit:"
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton(f"💵 Max Order ({usd(lim['max_order'])})", callback_data="set:lim:max_order")],
        [InlineKeyboardButton(f"📊 Daily Volume ({usd(lim['max_vol'])})", callback_data="set:lim:max_vol")],
        [InlineKeyboardButton(f"🛑 Daily Loss ({usd(lim['max_loss'])})", callback_data="set:lim:max_loss")],
        [InlineKeyboardButton("⬅️ Back to Settings", callback_data="set:main")],
    ])
    return text, kb


def settings_limit_edit_view(engine: Engine, limit_name: str) -> tuple[str, InlineKeyboardMarkup]:
    lim = engine.limits()
    cur = lim[limit_name]
    title, desc = SETTINGS_LIMIT_META[limit_name]
    text = (
        f"🛡 <b>Edit {esc(title)}</b>\n\n"
        f"Current value: <b>{usd(cur)}</b>\n"
        f"{esc(desc)}\n\n"
        "Pick a quick preset or enter a custom USD amount:"
    )
    presets = SETTINGS_LIMIT_PRESETS[limit_name]
    btn_row: list[InlineKeyboardButton] = []
    rows: list[list[InlineKeyboardButton]] = []
    for val in presets:
        lbl = f"${fmt(val)}{' ✓' if cur == val else ''}"
        btn_row.append(InlineKeyboardButton(lbl, callback_data=f"set:lim:set:{limit_name}:{fmt(val)}"))
        if len(btn_row) == 3:
            rows.append(btn_row)
            btn_row = []
    if btn_row:
        rows.append(btn_row)
    rows.append([InlineKeyboardButton("✏️ Enter Custom Amount", callback_data=f"set:lim:custom:{limit_name}")])
    rows.append([
        InlineKeyboardButton("⬅️ Risk & Limits", callback_data="set:limits"),
        InlineKeyboardButton("⬅️ Back to Settings", callback_data="set:main"),
    ])
    return text, InlineKeyboardMarkup(rows)


def settings_alerts_view(store: Store, uid: int | str) -> tuple[str, InlineKeyboardMarkup]:
    prefs = store.get_user_preferences(uid)
    loop_on = bool(prefs["loop_alerts"])
    recap_on = bool(prefs["daily_recap"])
    lb_pub = bool(prefs["leaderboard_public"])
    text = (
        "🔔 <b>Alerts &amp; Privacy</b>\n\n"
        f"• <b>Loop Alerts:</b> {'✅ ON' if loop_on else '🔕 OFF'} (instant ping on stop or cap hit)\n"
        f"• <b>Daily Recap Digest:</b> {'✅ ON' if recap_on else '🔕 OFF'} (daily volume, fills &amp; PnL)\n"
        f"• <b>Leaderboard Privacy:</b> {'🌐 Show @handle' if lb_pub else '🕶 Anonymous'}"
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton(f"Loop Alerts: {'ON ✅' if loop_on else 'OFF 🔕'}", callback_data="set:alerts:loop")],
        [InlineKeyboardButton(f"Daily Recap: {'ON ✅' if recap_on else 'OFF 🔕'}", callback_data="set:alerts:recap")],
        [InlineKeyboardButton("📊 Send Recap Now", callback_data="set:alerts:recap_now")],
        [InlineKeyboardButton(f"Leaderboard: {'Show @handle 🌐' if lb_pub else 'Anonymous 🕶'}", callback_data="set:alerts:lb")],
        [InlineKeyboardButton("⬅️ Back to Settings", callback_data="set:main")],
    ])
    return text, kb


def settings_account_view(store: Store, uid: int | str, engine: Engine, owner: bool = False) -> tuple[str, InlineKeyboardMarkup]:
    key_meta = store.get_user_key_meta(uid)
    if key_meta:
        conn_dt = datetime.fromtimestamp(key_meta["connected_at"], tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        status_block = (
            "🟢 <b>Status:</b> Connected (Encrypted User Key)\n"
            f"🔑 <b>Key Fingerprint:</b> <code>{esc(key_meta['key_id'][:8])}…{esc(key_meta['key_id'][-4:])}</code>\n"
            f"🕒 <b>Connected:</b> {esc(conn_dt)}"
        )
    elif owner and engine.client.has_key:
        status_block = (
            "🟢 <b>Status:</b> Connected (Server Owner Key)\n"
            "🔑 <b>Source:</b> Loaded from server environment"
        )
    else:
        status_block = (
            "⚪ <b>Status:</b> Not connected\n"
            "Connect your True Markets ES256 API key to trade live funds."
        )
    text = (
        "🔑 <b>Account &amp; API</b>\n\n"
        f"{status_block}\n"
        f"• <b>Active Mode:</b> {mode_tag(engine)}"
    )
    rows: list[list[InlineKeyboardButton]] = []
    if engine.client.has_key:
        rows.append([
            InlineKeyboardButton("🔄 Sync Account", callback_data="set:acct:sync"),
            InlineKeyboardButton("📥 Export CSV", callback_data="set:acct:export"),
        ])
        if key_meta:
            rows.append([InlineKeyboardButton("🔌 Disconnect API Key", callback_data="set:acct:disc_confirm")])
    else:
        rows.append([
            InlineKeyboardButton("🔑 Connect API Key", callback_data="connect"),
            InlineKeyboardButton("📥 Export CSV", callback_data="set:acct:export"),
        ])
    rows.append([InlineKeyboardButton("⬅️ Back to Settings", callback_data="set:main")])
    return text, InlineKeyboardMarkup(rows)


def settings_disconnect_confirm_view() -> tuple[str, InlineKeyboardMarkup]:
    text = (
        "⚠️ <b>Disconnect API Key?</b>\n\n"
        "This will stop any running Auto Trade loops, wipe your encrypted API key from the bot, "
        "and return your account to 🧪 DRY-RUN.\n\n"
        "Your funds on True Markets are untouched."
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ Yes, Disconnect Key", callback_data="set:acct:disc_yes")],
        [InlineKeyboardButton("⬅️ Cancel", callback_data="set:account")],
    ])
    return text, kb


async def cmd_settings(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    clear_settings_input(context)
    store: Store = context.application.bot_data["store"]
    uid = update.effective_user.id
    engine = E(context, update)
    owner = menu_uses_server_key(context, engine)
    text, kb = settings_main_view(store, uid, engine, owner=owner)
    await reply(update, text, kb)


async def handle_settings_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    pending = context.user_data.get("awaiting_settings_input")
    if not pending or not update.effective_message or not update.effective_message.text:
        return False
    raw = update.effective_message.text.strip()
    store: Store = context.application.bot_data["store"]
    uid = update.effective_user.id
    engine = E(context, update)

    if pending == "quick_sizes":
        try:
            sizes = rules.parse_quick_sizes(raw)
        except rules.RuleError as exc:
            await reply(update, f"❌ {esc(exc)}\n\nSend 4 or 6 USD amounts (e.g. <code>15, 40, 120, 300</code>) or tap Cancel.",
                        InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="set:sizes")]]))
            return True
        store.set_quick_sizes(uid, sizes)
        clear_settings_input(context)
        text, kb = settings_quick_sizes_view(store, uid, engine)
        await reply(update, f"✅ Quick sizes updated to <b>{esc(_format_quick_sizes(sizes))}</b>.\n\n" + text, kb)
        return True

    if isinstance(pending, str) and pending.startswith("limit:"):
        lim_name = pending.split(":", 1)[1]
        if lim_name not in SETTINGS_LIMIT_META:
            clear_settings_input(context)
            return False
        try:
            val = to_dec(raw.lstrip("$").replace(",", ""), "usd")
            engine.set_limit(lim_name, val)
        except TradeError as exc:
            await reply(update, f"❌ {esc(exc)}\n\nSend a valid USD amount or tap Cancel.",
                        InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data=f"set:lim:{lim_name}")]]))
            return True
        clear_settings_input(context)
        text, kb = settings_limits_view(engine)
        await reply(update, f"✅ Updated <b>{esc(SETTINGS_LIMIT_META[lim_name][0])}</b> to <b>{usd(val)}</b>.\n\n" + text, kb)
        return True

    return False


async def handle_reply_keyboard_button(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    msg = update.effective_message
    if not msg or not msg.text:
        return False
    action = REPLY_BUTTON_ACTIONS.get(msg.text.strip())
    if not action:
        return False
    clear_settings_input(context)
    context.user_data["awaiting_key"] = False
    context.user_data["awaiting_referral_code"] = False
    clear_withdraw(context)
    dispatch = {
        "auto": cmd_auto,
        "stop": cmd_stop,
        "settings": cmd_settings,
        "markets": cmd_markets,
        "balance": cmd_balance,
        "stats": cmd_stats,
        "leaderboard": cmd_leaderboard,
        "execution": cmd_execution,
        "referral": cmd_referral,
        "withdraw": cmd_withdraw,
        "export": cmd_export,
        "alerts": cmd_alerts,
        "deposit": cmd_deposit,
    }
    fn = dispatch.get(action)
    if fn is None:
        return False
    await fn(update, context)
    return True


async def on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    data0 = q.data or ""
    try:
        if data0.startswith("ps:"):
            await q.answer(f"⏳ Selling {data0[3:]}…")
        elif data0 == "positions":
            await q.answer("🔄 Refreshing…")
        elif data0.startswith("arot:g:"):
            await q.answer("⏳ Starting Auto-Rotate…")
        elif data0.startswith(("b:", "s50:", "sa:", "ms:", "ag:")):
            await q.answer("⏳ Placing order…")
        else:
            await q.answer()
    except Exception:  # noqa: BLE001
        pass
    if not await guard(update, context):
        return
    # Double-tap protection: ignore an identical trade tap repeated within 3 seconds.
    if data0.startswith(("b:", "s50:", "sa:", "ms:", "ag:", "arot:g:", "ps:")) and update.effective_user:
        taps = context.application.bot_data.setdefault("recent_taps", {})
        key = (update.effective_user.id, data0)
        now = time.monotonic()
        if now - taps.get(key, 0.0) < 3.0:
            log.info("ignored double tap %s", data0)
            return
        taps[key] = now
        for k in [k for k, t in taps.items() if now - t > 30]:
            taps.pop(k, None)
    engine = E(context, update)
    if update.effective_chat:
        engine.store.set_setting("notify_chat_id", str(update.effective_chat.id))
    store: Store = context.application.bot_data["store"]
    menu = menu_for(context, update, engine)
    data = data0
    try:
        if not (data == "withdraw" or data.startswith("wd:")):
            clear_withdraw(context)
        if not data.startswith("set:"):
            clear_settings_input(context)
        if not data.startswith("referral:"):
            context.user_data["awaiting_referral_code"] = False
        if data != "connect":
            context.user_data["awaiting_key"] = False
        if data == "menu":
            context.user_data["awaiting_key"] = False
            context.user_data["awaiting_referral_code"] = False
            await reply(update, HELP + f"\nMode: {mode_tag(engine)}", menu)
        elif data == "connect":
            await cmd_connect(update, context)
        elif data == "disconnect":
            await disconnect_user(update, context)
        elif data.startswith("m:"):
            parts = data.split(":")
            which = parts[1] if len(parts) > 1 else "all"
            sort_by = parts[2] if len(parts) > 2 else "maker"
            text, syms = await markets_text(engine, which, sort_by=sort_by)
            await reply(update, text, markets_keyboard(syms, which=which, sort_by=sort_by))
        elif data.startswith("s:"):
            sym = data[2:]
            await reply(update, await symbol_text(engine, sym), symbol_keyboard(sym, engine))
        elif data.startswith("b:"):
            _, sym, amt = data.split(":")
            o = await engine.buy(sym, D(amt))
            await reply(update, order_result(o, engine), symbol_keyboard(sym, engine))
        elif data.startswith("s50:") or data.startswith("sa:"):
            sym = data.split(":")[1]
            avail = await engine.available(sym, "sell")
            qty = avail / 2 if data.startswith("s50:") else avail
            if qty <= 0:
                await reply(update, f"No {esc(sym)} available to sell.", symbol_keyboard(sym, engine))
            else:
                o = await engine.sell(sym, fmt(qty))
                await reply(update, order_result(o, engine), symbol_keyboard(sym, engine))
        elif data.startswith("ps:"):
            sym = data.split(":", 1)[1]
            o = await engine.sell(sym, "all")
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton("📦 Positions", callback_data="positions"),
                 InlineKeyboardButton("🏠 Menu", callback_data="menu")],
            ])
            await reply(update, order_result(o, engine), kb)
        elif data.startswith("ms:"):
            sym = data.split(":")[1]
            o = await engine.sell(sym, "all", None, market=True)
            await reply(update, order_result(o, engine), symbol_keyboard(sym, engine))
        elif data.startswith("au:"):
            sym = data.split(":")[1]
            await reply(update, f"<b>🤖 Auto Trade {esc(sym)}</b> · {mode_tag(engine)}\n\n"
                                "<b>Step 2/3:</b> pick the USD size per trade 👇", auto_size_keyboard(sym, engine))
        elif data == "orders":
            await reply(update, await orders_text(engine), menu)
        elif data == "balance":
            await reply(update, await balance_text(engine), menu)
        elif data == "positions":
            text, held = await positions_view(engine)
            await reply(update, text, positions_keyboard(held))
        elif data == "volume":
            await reply(update, await volume_text(engine), menu)
        elif data == "stats" or data.startswith("stats:"):
            raw = data.split(":", 1)[1] if ":" in data else ""
            refresh = raw.startswith("refresh:")
            if refresh:
                raw = raw.split(":", 1)[1]
            tf = normalize_timeframe(raw) if raw else None
            text, tf = await stats_text(engine, tf, refresh=refresh)
            await reply(update, text, stats_keyboard(tf))
        elif data == "referral:refresh":
            context.user_data["awaiting_referral_code"] = False
            text, kb = referral_text(store, update.effective_user.id, context)
            await reply(update, text, kb)
        elif data == "referral:customize":
            context.user_data["awaiting_referral_code"] = True
            text, kb = referral_customize_prompt()
            await reply(update, text, kb)
        elif data == "deposit":
            await show_deposit_menu(update, engine)
        elif data == "withdraw" or data.startswith("wd:"):
            await handle_withdraw_callback(update, context, engine, data)
        elif data.startswith("dep:"):
            await show_deposit_option(update, engine, data[4:])
        elif data.startswith("depqr:"):
            try:
                await send_deposit_qr(update, engine, data[6:])
            except Exception as exc:  # noqa: BLE001
                log.exception("deposit QR failed")
                await reply(update, f"❌ Could not render the QR code ({esc(type(exc).__name__)}).")
        elif data == "depstatus":
            if await _deposit_guard(update, engine):
                try:
                    text, kb = await deposit_status_view(engine)
                    await reply(update, text, kb)
                except Exception as exc:  # noqa: BLE001
                    log.warning("deposit status failed: %s", exc)
                    await reply(update, "❌ Couldn't check deposits right now. Try again shortly.")
        elif data.startswith("pnlcard:"):
            tf = normalize_timeframe(data.split(":", 1)[1])
            try:
                await send_pnl_card(update, engine, tf)
            except Exception as exc:  # noqa: BLE001
                log.exception("pnl card failed")
                await reply(update, f"❌ Could not render the P&amp;L card ({esc(type(exc).__name__)}).")
        elif data == "analytics" or data.startswith("analytics:"):
            if not is_owner(store, update.effective_user.id):
                await reply(update, "⛔ Admin only.")
                return
            view = data.split(":", 1)[1] if ":" in data else "overview"
            if view not in ANALYTICS_VIEWS:
                view = "overview"  # refresh and anything unknown show the overview
            await reply(update, await analytics_text(store, view), analytics_keyboard(view))
        elif data == "limits":
            await reply(update, limits_text(engine), menu)
        elif data == "autostatus":
            await reply(update, auto_status_text(engine), auto_running_keyboard(engine))
        elif data == "auto":
            await reply(update, auto_menu_text(engine), auto_market_keyboard(engine))
        elif data.startswith("am:"):
            sym = data[3:].upper()
            await engine.arena_asset(sym)
            await reply(update, f"<b>🤖 Auto Trade {esc(sym)}</b> · {mode_tag(engine)}\n\n"
                                "<b>Step 2/3:</b> pick the USD size per trade 👇", auto_size_keyboard(sym, engine))
        elif data.startswith("as:"):
            _, sym, amt = data.split(":")
            await reply(update, f"<b>🤖 Auto Trade {esc(sym)}</b> · $" + f"{esc(amt)} per trade\n\n"
                                "<b>Step 3/3:</b> pick how long to hold between buy and sell 👇",
                        auto_delay_keyboard(sym, amt))
        elif data == "amode:toggle":
            next_strat = "taker" if engine.auto_strategy() == "maker" else "maker"
            engine.set_auto_strategy(next_strat)
            await reply(update, auto_menu_text(engine), auto_market_keyboard(engine))
        elif data == "askew:toggle":
            engine.set_inventory_skew(not engine.inventory_skew_enabled())
            await reply(update, auto_menu_text(engine), auto_market_keyboard(engine))
        elif data.startswith("skew:"):
            if data == "skew:toggle":
                engine.set_inventory_skew(not engine.inventory_skew_enabled())
            text, kb = await skew_view(engine)
            await reply(update, text, kb)
        elif data.startswith("exec:"):
            tf = data.split(":", 1)[1] if ":" in data else "all"
            refresh = tf.startswith("refresh:")
            if refresh:
                tf = tf.split(":", 1)[1] or "all"
            text, kb = await execution_view(engine, tf, refresh=refresh)
            await reply(update, text, kb)
        elif data.startswith("export:"):
            act = data.split(":", 1)[1] if ":" in data else "menu"
            if act == "menu":
                text, kb = export_view(engine)
                await reply(update, text, kb)
            else:
                await send_export_csv(update, engine, scope=act)
        elif data.startswith("amode:confirm:"):
            _, _, sym, amt, delay = data.split(":")
            next_strat = "taker" if engine.auto_strategy() == "maker" else "maker"
            engine.set_auto_strategy(next_strat)
            strat = engine.auto_strategy()
            cycle_line = ("passive limit buy at best bid → hold → passive limit sell at best ask (3× pts)"
                          if strat == "maker" else "limit buy at the live ask → hold → limit sell at the live bid")
            await reply(update, f"<b>🤖 Confirm Auto Trade</b> · {mode_tag(engine)}\n\n"
                                f"Market: <b>{esc(sym)}</b>\nSize: <b>$" + f"{esc(amt)}</b> per trade\n"
                                f"Hold: <b>{delay_label(delay)}</b> between buy and sell\n"
                                f"Execution: <b>{strategy_label(strat)}</b>\n"
                                f"Cycles: until you stop\n\n"
                                f"Each cycle: {cycle_line}.\n"
                                + ("⚠️ LIVE: this uses real funds.\n" if not engine.is_dry else "")
                                + "\nTap ▶️ Start Auto Trade to begin.",
                        auto_confirm_keyboard(sym, amt, delay, engine))
        elif data.startswith("ad:"):
            _, sym, amt, delay = data.split(":")
            strat = engine.auto_strategy()
            cycle_line = ("passive limit buy at best bid → hold → passive limit sell at best ask (3× pts)"
                          if strat == "maker" else "limit buy at the live ask → hold → limit sell at the live bid")
            await reply(update, f"<b>🤖 Confirm Auto Trade</b> · {mode_tag(engine)}\n\n"
                                f"Market: <b>{esc(sym)}</b>\nSize: <b>$" + f"{esc(amt)}</b> per trade\n"
                                f"Hold: <b>{delay_label(delay)}</b> between buy and sell\n"
                                f"Execution: <b>{strategy_label(strat)}</b>\n"
                                f"Cycles: until you stop\n\n"
                                f"Each cycle: {cycle_line}.\n"
                                + ("⚠️ LIVE: this uses real funds.\n" if not engine.is_dry else "")
                                + "\nTap ▶️ Start Auto Trade to begin.",
                        auto_confirm_keyboard(sym, amt, delay, engine))
        elif data.startswith("ag:"):
            _, sym, amt, delay = data.split(":")
            await start_auto_and_reply(update, engine, sym, D(amt), float(delay), 0)
        elif data == "autostop" or data.startswith("axs:"):
            target = data.split(":", 1)[1] if data.startswith("axs:") else "all"
            if not engine.auto_status():
                await reply(update, "No auto loop is running.\n\n" + auto_status_text(engine), auto_market_keyboard(engine))
            else:
                await reply(update, "🛑 Stopping auto… any position the loop holds is sold first.", None)
                stopped = await engine.auto_stop(target)
                await update.effective_message.reply_text(
                    (("🛑 Auto stopped: " + ", ".join(stopped)) if stopped else "No matching auto loop running.")
                    + "\n\n" + auto_status_text(engine),
                    reply_markup=auto_running_keyboard(engine), parse_mode=ParseMode.HTML)
        elif data == "stop":
            res = await engine.emergency_stop()
            await reply(update, f"🛑 Emergency stop done. Loops stopped: {esc(', '.join(res['loops']) or 'none')} · "
                                f"orders canceled: {esc(res['canceled'])}", menu)
        elif data == "lock":
            if allowed_ids_from_env():
                await reply(update, "Access is controlled by ALLOWED_TELEGRAM_USER_IDS.", menu)
            else:
                existing_owner = owner_user_id(store)
                if existing_owner is not None and existing_owner != update.effective_user.id:
                    await reply(update, "⛔ Bot is already locked to the owner.", menu)
                else:
                    store.set_setting("owner_id", str(update.effective_user.id))
                    await reply(update, f"🔒 Locked to user ID <code>{update.effective_user.id}</code>.", menu)
        elif data.startswith("lb:"):
            parts = data.split(":")
            uid = update.effective_user.id
            if len(parts) >= 4 and parts[1] == "privacy":
                cur_p = store.get_user_preferences(uid)
                store.set_user_preferences(uid, leaderboard_public=not cur_p["leaderboard_public"])
                view, tf = parts[2], parts[3]
            else:
                view = parts[1] if len(parts) > 1 else "volume"
                tf = parts[2] if len(parts) > 2 else "all"
            text, kb = leaderboard_view(store, uid, view=view, timeframe=tf)
            await reply(update, text, kb)
        elif data.startswith("alerts:"):
            parts = data.split(":")
            uid = update.effective_user.id
            act = parts[1] if len(parts) > 1 else "view"
            if act == "toggle" and len(parts) > 2:
                cur_p = store.get_user_preferences(uid)
                if parts[2] == "recap":
                    store.set_user_preferences(uid, daily_recap=not cur_p["daily_recap"])
                elif parts[2] == "loop":
                    store.set_user_preferences(uid, loop_alerts=not cur_p["loop_alerts"])
                text, kb = alerts_view(store, uid)
                await reply(update, text, kb)
            elif act == "recap_now":
                text, _ = build_daily_recap_text(store, uid, active_loops=len(engine.auto_status()))
                await reply(update, text, InlineKeyboardMarkup([
                    [InlineKeyboardButton("🔔 Back to Alerts", callback_data="alerts:view"),
                     InlineKeyboardButton("🏠 Menu", callback_data="menu")]
                ]))
            else:
                text, kb = alerts_view(store, uid)
                await reply(update, text, kb)
        elif data.startswith("preset:"):
            parts = data.split(":")
            if len(parts) >= 3 and parts[1] == "apply":
                p = engine.apply_preset(parts[2])
                text, kb = preset_applied_view(engine, p)
                await reply(update, text, kb)
            else:
                text, kb = preset_menu_view(engine)
                await reply(update, text, kb)
        elif data.startswith("arot:"):
            parts = data.split(":")
            act = parts[1] if len(parts) > 1 else "menu"
            if act == "menu":
                await reply(update,
                            f"<b>🔄 Multi-Pair Auto-Rotate</b> · {mode_tag(engine)}\n\n"
                            "Scans live Arena orderbooks across the 20 pairs and rotates Maker-First quoting across the top active markets.\n\n"
                            "<b>Step 1/3:</b> pick USD size per trade 👇",
                            arot_size_keyboard(engine))
            elif act == "s" and len(parts) >= 3:
                amt = parts[2]
                await reply(update,
                            f"<b>🔄 Auto-Rotate</b> · Size: <b>$" + f"{esc(amt)}</b>/trade\n\n"
                            "<b>Step 2/3:</b> how long to hold between buy and sell? 👇",
                            arot_delay_keyboard(amt))
            elif act in ("d", "n", "mode") and len(parts) >= 4:
                amt, delay = parts[2], parts[3]
                top_n = int(parts[4]) if len(parts) >= 5 else engine.auto_rotate_top_n()
                if act == "mode":
                    nxt = "taker" if engine.auto_strategy() == "maker" else "maker"
                    engine.set_auto_strategy(nxt)
                strat = engine.auto_strategy()
                await reply(update,
                            f"<b>🔄 Confirm Auto-Rotate</b> · {mode_tag(engine)}\n\n"
                            f"Pairs: <b>Top {top_n} most active Arena books</b>\n"
                            f"Size: <b>$" + f"{esc(amt)}</b> per trade\n"
                            f"Hold: <b>{delay_label(delay)}</b> between buy and sell\n"
                            f"Execution: <b>{strategy_label(strat)}</b>\n\n"
                            + ("⚠️ LIVE: this uses real funds.\n" if not engine.is_dry else "")
                            + "Tap ▶️ Start Auto-Rotate to begin.",
                            arot_confirm_keyboard(amt, delay, top_n=top_n, engine=engine))
            elif act == "g" and len(parts) >= 5:
                amt, delay, top_n = parts[2], parts[3], int(parts[4])
                await start_auto_rotate_and_reply(update, engine, D(amt), float(delay), top_n=top_n)
        elif data.startswith("set:"):
            uid = update.effective_user.id
            owner_flag = menu_uses_server_key(context, engine)
            parts = data.split(":")
            sec = parts[1] if len(parts) > 1 else "main"
            if sec == "main":
                clear_settings_input(context)
                text, kb = settings_main_view(store, uid, engine, owner=owner_flag)
                await reply(update, text, kb)
            elif sec == "buttons":
                clear_settings_input(context)
                text, kb = settings_buttons_view(store, uid, engine)
                await reply(update, text, kb)
            elif sec == "menu":
                clear_settings_input(context)
                sub = parts[2] if len(parts) > 2 else "view"
                refresh_kb = False
                toast = "⌨️ Menu keyboard updated."
                if sub == "tog" and len(parts) >= 4:
                    key = parts[3]
                    now_on, _ = store.toggle_menu_button(uid, key)
                    lbl = MENU_BUTTON_LABELS.get(key, key)
                    toast = f"⌨️ Menu keyboard updated ({lbl} {'added' if now_on else 'removed'})."
                    refresh_kb = True
                elif sub == "layout" and len(parts) >= 4:
                    lay = parts[3]
                    store.apply_menu_layout(uid, lay)
                    toast = f"⌨️ Menu keyboard updated ({_layout_label(lay)} layout)."
                    refresh_kb = True
                elif sub == "reset":
                    store.apply_menu_layout(uid, DEFAULT_MENU_LAYOUT)
                    toast = "⌨️ Menu keyboard reset to Trader defaults."
                    refresh_kb = True
                elif sub == "refresh":
                    toast = "⌨️ Menu keyboard refreshed."
                    refresh_kb = True
                text, kb = settings_menu_kb_view(store, uid)
                await reply(update, text, kb)
                if refresh_kb and update.effective_chat and hasattr(update.effective_chat, "send_message"):
                    try:
                        await update.effective_chat.send_message(toast, reply_markup=build_main_menu(store, uid))
                    except Exception:  # noqa: BLE001
                        pass
            elif sec == "sizes":
                sub = parts[2] if len(parts) > 2 else "view"
                if sub == "preset" and len(parts) >= 4 and parts[3] in rules.QUICK_SIZE_PRESETS:
                    clear_settings_input(context)
                    store.set_quick_sizes(uid, list(rules.QUICK_SIZE_PRESETS[parts[3]]))
                    text, kb = settings_quick_sizes_view(store, uid, engine)
                    await reply(update, text, kb)
                elif sub == "reset":
                    clear_settings_input(context)
                    store.set_quick_sizes(uid, list(rules.DEFAULT_QUICK_SIZES))
                    text, kb = settings_quick_sizes_view(store, uid, engine)
                    await reply(update, text, kb)
                elif sub == "custom":
                    context.user_data["awaiting_settings_input"] = "quick_sizes"
                    await reply(
                        update,
                        "✏️ <b>Enter 4 or 6 Custom Quick-Size USD Amounts</b>\n\n"
                        "Send 4 or 6 distinct USD amounts separated by commas or spaces, e.g.:\n"
                        "<code>15, 40, 120, 300</code>\n\n"
                        "Each amount must be between $1 and $200,000.",
                        InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="set:sizes")]]),
                    )
                else:
                    clear_settings_input(context)
                    text, kb = settings_quick_sizes_view(store, uid, engine)
                    await reply(update, text, kb)
            elif sec == "trading":
                clear_settings_input(context)
                text, kb = settings_trading_view(store, uid, engine)
                await reply(update, text, kb)
            elif sec == "mode" and len(parts) >= 3:
                clear_settings_input(context)
                want = parts[2]
                if want == "dry":
                    engine.set_mode("dry")
                    text, kb = settings_trading_view(store, uid, engine)
                    await reply(update, "✅ Switched to 🧪 DRY-RUN.\n\n" + text, kb)
                elif want == "live":
                    if not engine.client.has_key:
                        kb = InlineKeyboardMarkup([
                            [InlineKeyboardButton("🔑 Connect API Key", callback_data="connect")],
                            [InlineKeyboardButton("⬅️ Back to Settings", callback_data="set:trading")],
                        ])
                        await reply(update, "🔑 Live mode needs your True Markets API key first.", kb)
                    else:
                        try:
                            await engine.client.auth.access_token()
                        except Exception as exc:  # noqa: BLE001
                            await reply(
                                update,
                                f"❌ API key check failed ({esc(type(exc).__name__)}). Live mode not enabled.",
                                InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Trading & Strategy", callback_data="set:trading")]]),
                            )
                        else:
                            text, kb = live_confirm_prompt(engine)
                            await reply(update, text, kb)
            elif sec == "preset" and len(parts) >= 3:
                clear_settings_input(context)
                engine.apply_preset(parts[2])
                text, kb = settings_trading_view(store, uid, engine)
                await reply(update, text, kb)
            elif sec == "quote" and len(parts) >= 3 and parts[2] == "toggle":
                clear_settings_input(context)
                nxt = "taker" if engine.auto_strategy() == "maker" else "maker"
                engine.set_auto_strategy(nxt)
                text, kb = settings_trading_view(store, uid, engine)
                await reply(update, text, kb)
            elif sec == "skew" and len(parts) >= 3 and parts[2] == "toggle":
                clear_settings_input(context)
                engine.set_inventory_skew(not engine.inventory_skew_enabled())
                text, kb = settings_trading_view(store, uid, engine)
                await reply(update, text, kb)
            elif sec == "rot" and len(parts) >= 3:
                clear_settings_input(context)
                engine.set_auto_rotate_top_n(int(parts[2]))
                text, kb = settings_trading_view(store, uid, engine)
                await reply(update, text, kb)
            elif sec == "limits":
                clear_settings_input(context)
                text, kb = settings_limits_view(engine)
                await reply(update, text, kb)
            elif sec == "lim" and len(parts) >= 3:
                sub = parts[2]
                if sub in SETTINGS_LIMIT_META:
                    clear_settings_input(context)
                    text, kb = settings_limit_edit_view(engine, sub)
                    await reply(update, text, kb)
                elif sub == "set" and len(parts) >= 5 and parts[3] in SETTINGS_LIMIT_META:
                    clear_settings_input(context)
                    engine.set_limit(parts[3], D(parts[4]))
                    text, kb = settings_limits_view(engine)
                    await reply(update, text, kb)
                elif sub == "custom" and len(parts) >= 4 and parts[3] in SETTINGS_LIMIT_META:
                    lim_name = parts[3]
                    context.user_data["awaiting_settings_input"] = f"limit:{lim_name}"
                    title, desc = SETTINGS_LIMIT_META[lim_name]
                    await reply(
                        update,
                        f"✏️ <b>Enter Custom {esc(title)}</b>\n\n{esc(desc)}\n\nSend a USD amount (e.g. <code>75</code>):",
                        InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data=f"set:lim:{lim_name}")]]),
                    )
            elif sec == "alerts":
                clear_settings_input(context)
                sub = parts[2] if len(parts) > 2 else "view"
                prefs = store.get_user_preferences(uid)
                if sub == "loop":
                    store.set_user_preferences(uid, loop_alerts=not prefs["loop_alerts"])
                    text, kb = settings_alerts_view(store, uid)
                    await reply(update, text, kb)
                elif sub == "recap":
                    store.set_user_preferences(uid, daily_recap=not prefs["daily_recap"])
                    text, kb = settings_alerts_view(store, uid)
                    await reply(update, text, kb)
                elif sub == "lb":
                    store.set_user_preferences(uid, leaderboard_public=not prefs["leaderboard_public"])
                    text, kb = settings_alerts_view(store, uid)
                    await reply(update, text, kb)
                elif sub == "recap_now":
                    recap_txt, _ = build_daily_recap_text(store, uid, active_loops=len(engine.auto_status()))
                    await reply(update, recap_txt, InlineKeyboardMarkup([
                        [InlineKeyboardButton("⬅️ Alerts & Privacy", callback_data="set:alerts"),
                         InlineKeyboardButton("⬅️ Back to Settings", callback_data="set:main")],
                    ]))
                else:
                    text, kb = settings_alerts_view(store, uid)
                    await reply(update, text, kb)
            elif sec == "account":
                clear_settings_input(context)
                text, kb = settings_account_view(store, uid, engine, owner=owner_flag)
                await reply(update, text, kb)
            elif sec == "acct" and len(parts) >= 3:
                clear_settings_input(context)
                sub = parts[2]
                if sub == "sync":
                    synced = await engine.sync_live_fills(max_age=0) if engine.client.has_key else 0
                    text, kb = settings_account_view(store, uid, engine, owner=owner_flag)
                    await reply(update, f"✅ Account synced ({synced} recent fill(s) checked).\n\n" + text, kb)
                elif sub == "export":
                    await send_export_csv(update, engine, scope="live")
                elif sub == "disc_confirm":
                    text, kb = settings_disconnect_confirm_view()
                    await reply(update, text, kb)
                elif sub == "disc_yes":
                    await disconnect_user(update, context)
        elif data == "live:yes":
            if not engine.client.has_key:
                await reply(update, "🔑 Connect your API key first with /connect before enabling LIVE mode.", menu)
            else:
                engine.store.set_setting("live_confirmed", "1")
                engine.set_mode("live")
                await reply(update, "🔴 LIVE mode enabled. Real funds will be used.", menu_for(context, update, engine))
        elif data == "live:no":
            await reply(update, f"Kept {mode_tag(engine)}.", menu)
    except (TradeError, TMError) as exc:
        await reply(update, "❌ " + esc(exc), menu)


async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE):
    log.error("handler error: %s", type(context.error).__name__, exc_info=context.error)
    if isinstance(update, Update) and update.effective_message:
        try:
            await update.effective_message.reply_text("⚠️ Something went wrong. Try again.")
        except Exception:  # noqa: BLE001
            pass


# ---------------- app setup ----------------
COMMANDS = {
    "start": cmd_start, "help": cmd_start, "markets": cmd_markets, "buy": cmd_buy, "sell": cmd_sell,
    "msell": cmd_msell, "orders": cmd_orders, "cancel": cmd_cancel, "balance": cmd_balance,
    "positions": cmd_positions, "volume": cmd_volume, "stats": cmd_stats, "auto": cmd_auto, "stop": cmd_stop,
    "mode": cmd_mode, "limits": cmd_limits, "setlimit": cmd_setlimit,
    "connect": cmd_connect, "disconnect": cmd_disconnect,
    "pnlcard": cmd_pnlcard,
    "deposit": cmd_deposit,
    "withdraw": cmd_withdraw,
    "analytics": cmd_analytics,
    "referral": cmd_referral,
    "referrals": cmd_referral,
    "leaderboard": cmd_leaderboard,
    "lb": cmd_leaderboard,
    "alerts": cmd_alerts,
    "preset": cmd_preset,
    "presets": cmd_preset,
    "skew": cmd_skew,
    "execution": cmd_execution,
    "export": cmd_export,
    "status": cmd_status,
    "settings": cmd_settings,
}


async def restore_persisted_state(application: Application) -> dict:
    """Restore persisted kill-switch awareness and auto loops for owner and public users on startup."""
    store: Store = application.bot_data["store"]
    owner_engine: Engine = application.bot_data["owner_engine"]
    oid = owner_user_id(store)
    results: dict[str, dict] = {}

    owner_byo = oid is not None and not owner_engine.client.has_key
    owner_runner: Engine = get_user_engine(application, int(oid)) if owner_byo else owner_engine
    owner_res = await owner_runner.resume_persisted_loops()
    results[str(oid if oid is not None else "0")] = owner_res
    if owner_res["resumed"]:
        syms = ", ".join(f"{r['symbol']} ({r['strategy']})" for r in owner_res["resumed"])
        await owner_runner.say(f"♻️ Resumed persisted auto loop(s) after restart: {syms}")
    if owner_res["blocked_by_kill_switch"]:
        syms = ", ".join(r["symbol"] for r in owner_res["blocked_by_kill_switch"])
        await owner_runner.say(f"🛑 Kill switch is active after restart — did not resume: {syms}")
    if owner_res["held_alerts"]:
        syms = ", ".join(f"{r['symbol']} ({fmt(r['position_qty'])})" for r in owner_res["held_alerts"])
        await owner_runner.say(f"⚠️ Unclosed loop position(s) found after restart: {syms}. Check /positions.")

    if is_public_mode() or not owner_engine.client.has_key:
        persisted_uids = {str(r["user_id"]) for r in store.list_auto_loops(active_only=False)}
        owner_str = str(oid) if oid is not None else "0"
        for uid_str in persisted_uids:
            if uid_str in (owner_str, "0") or not uid_str.isdigit():
                continue
            eng = get_user_engine(application, int(uid_str))
            res = await eng.resume_persisted_loops()
            results[uid_str] = res
            if res["resumed"]:
                syms = ", ".join(f"{r['symbol']} ({r['strategy']})" for r in res["resumed"])
                await eng.say(f"♻️ Resumed persisted auto loop(s) after restart: {syms}")
            if res["blocked_by_kill_switch"]:
                syms = ", ".join(r["symbol"] for r in res["blocked_by_kill_switch"])
                await eng.say(f"🛑 Kill switch is active after restart — did not resume: {syms}")
            if res["held_alerts"]:
                syms = ", ".join(f"{r['symbol']} ({fmt(r['position_qty'])})" for r in res["held_alerts"])
                await eng.say(f"⚠️ Unclosed loop position(s) found after restart: {syms}. Check /positions.")
    return results


async def _activity_flush_loop(store: Store) -> None:
    while True:
        await asyncio.sleep(ACTIVITY_DEBOUNCE_SEC)
        try:
            await asyncio.to_thread(flush_user_activity, store)
        except Exception as exc:  # noqa: BLE001
            log.warning("activity flush failed: %s", type(exc).__name__)


async def graceful_shutdown(application: Application, timeout: float = 10.0) -> dict:
    """Clean SIGTERM/SIGINT shutdown: stop active loops (preserving state), cancel open orders, flush & close."""
    if application.bot_data.get("coordinate_deployments") and not application.bot_data.get("deployment_lock"):
        # This instance never owned trading; do not cancel the active instance's orders.
        log.info("shutdown before deployment lock acquired; leaving active trading instance untouched")
        health = application.bot_data.get("health_server")
        if health is not None:
            health.shutdown()
            health.server_close()
        return {}
    try:
        return await _graceful_shutdown(application, timeout=timeout)
    finally:
        lock = application.bot_data.pop("deployment_lock", None)
        if lock is not None:
            lock.release()


async def _graceful_shutdown(application: Application, timeout: float = 10.0) -> dict:
    log.info("graceful shutdown starting...")
    recap_task = application.bot_data.pop("daily_recap_task", None)
    if recap_task is not None and not recap_task.done():
        recap_task.cancel()
        try:
            await asyncio.wait_for(asyncio.gather(recap_task, return_exceptions=True), timeout=2.0)
        except Exception:  # noqa: BLE001
            pass
    owner_engine: Engine | None = application.bot_data.get("owner_engine")
    user_engines: dict[int, Engine] = application.bot_data.get("engines") or {}
    seen: set[int] = set()
    engines_to_stop: list[tuple[str, Engine]] = []
    if owner_engine is not None:
        seen.add(id(owner_engine))
        engines_to_stop.append(("owner", owner_engine))
    for uid, eng in list(user_engines.items()):
        if id(eng) not in seen:
            seen.add(id(eng))
            engines_to_stop.append((str(uid), eng))

    summary: dict[str, dict] = {}
    for label, eng in engines_to_stop:
        try:
            summary[label] = await eng.shutdown(timeout=timeout)
        except Exception as exc:  # noqa: BLE001
            log.exception("shutdown failed for engine %s", label)
            summary[label] = {"error": str(exc)}
        if label != "owner":
            try:
                await eng.client.close()
            except Exception:  # noqa: BLE001
                pass

    shared: TrueMarketsClient | None = application.bot_data.get("shared_client")
    if shared is not None:
        try:
            await shared.close()
        except Exception:  # noqa: BLE001
            pass

    health = application.bot_data.get("health_server")
    if health is not None:
        try:
            health.shutdown()
            health.server_close()
        except Exception:  # noqa: BLE001
            pass

    store: Store | None = application.bot_data.get("store")
    if store is not None:
        try:
            flush_user_activity(store)
        except Exception:  # noqa: BLE001
            pass
        try:
            store.close()
        except Exception:  # noqa: BLE001
            pass

    log.info("graceful shutdown complete: %s", summary)
    return summary


def build_app(token: str, engine: Engine, store: Store) -> Application:
    app = Application.builder().token(token).concurrent_updates(True).build()
    app.bot_data["engine"] = engine
    app.bot_data["owner_engine"] = engine
    app.bot_data["shared_client"] = engine.client
    app.bot_data["store"] = store
    app.bot_data["token"] = token
    app.bot_data["key_encryption_secret"] = os.environ.get("KEY_ENCRYPTION_SECRET", "").strip()
    app.bot_data["key_rate_limiter"] = KeyRateLimiter(
        max_attempts=int(os.environ.get("KEY_SUBMIT_MAX_ATTEMPTS", "5")),
        window_sec=float(os.environ.get("KEY_SUBMIT_WINDOW_SEC", "300")),
        cooldown_sec=float(os.environ.get("KEY_SUBMIT_COOLDOWN_SEC", "300")),
    )
    app.bot_data["engines"] = {}
    for name, fn in COMMANDS.items():
        app.add_handler(CommandHandler(name, fn))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(MessageHandler((filters.Document.ALL | (filters.TEXT & ~filters.COMMAND)), on_key_message))
    app.add_error_handler(on_error)

    async def post_init(application: Application):
        if application.bot_data.get("coordinate_deployments"):
            from handoff import DeploymentLock
            lock = DeploymentLock(store)
            await lock.acquire()
            application.bot_data["deployment_lock"] = lock
            # The first upgraded process can overlap with a release that did not use this lock.
            if os.environ.get("RENDER") and store.get_setting("deployment_handoff_v1") != "1":
                log.info("waiting for legacy bot instance to shut down before first coordinated restore")
                await asyncio.sleep(20)
                store.set_setting("deployment_handoff_v1", "1")
        _attach_user_notify(application, engine, owner=True)
        try:
            av = await engine.client.availability()
            log.info("True Markets availability from this host: country=%s allowed_asset_classes=%s",
                     av.get("country"), av.get("allowed_asset_classes"))
        except Exception as exc:  # noqa: BLE001
            log.warning("availability check failed: %s", type(exc).__name__)
        engine.client.start_bbo_stream()
        application.bot_data["activity_flush_task"] = asyncio.create_task(_activity_flush_loop(store))
        if not engine.is_dry:
            # Rebuild live volume / Arena points from True Markets in the background so polling
            # starts right away; views serve stored fills meanwhile.
            engine.request_live_fill_sync(max_age=0)
        try:
            from telegram import BotCommand
            await application.bot.set_my_commands([
                BotCommand("auto", "🤖 Auto Trade: pick market, size, delay with buttons"),
                BotCommand("stop", "🛑 Emergency stop: stop all loops, cancel all orders"),
                BotCommand("connect", "🔑 Connect your own True Markets API key"),
                BotCommand("disconnect", "🔌 Remove your saved API key"),
                BotCommand("start", "Main menu"),
                BotCommand("settings", "⚙️ Settings: buttons, quick sizes, limits & alerts"),
                BotCommand("markets", "Arena books with live prices"),
                BotCommand("buy", "Limit buy: /buy SYMBOL USD [price]"),
                BotCommand("sell", "Limit sell: /sell SYMBOL QTY|all [price]"),
                BotCommand("orders", "Open orders"),
                BotCommand("balance", "Balances"),
                BotCommand("positions", "Positions (with Sell & Refresh)"),
                BotCommand("volume", "Traded volume"),
                BotCommand("stats", "📊 Stats: P&L, volume, maker ratio, Arena points"),
                BotCommand("pnlcard", "📸 Shareable P&L card image"),
                BotCommand("deposit", "💰 Deposit: your True Markets deposit address + QR"),
                BotCommand("withdraw", "💸 Withdraw: send funds to an external wallet"),
                BotCommand("referral", "🔗 Referral: your personal invite link and referral stats"),
                BotCommand("leaderboard", "🏆 Public leaderboard: Top Traders & Top Referrers"),
                BotCommand("alerts", "🔔 Daily recap & instant loop alerts"),
                BotCommand("preset", "🎛 One-tap strategy presets: Safe / Balanced / Fast"),
                BotCommand("skew", "⚖️ Inventory-Aware Maker Skew: auto-rebalance quotes"),
                BotCommand("execution", "🎯 Execution quality telemetry: maker rate, spread, requotes"),
                BotCommand("export", "📄 Export filled trade history as a CSV file"),
                BotCommand("status", "🤖 Active auto loops & Maker Skew status"),
            ])
        except Exception as exc:  # noqa: BLE001
            log.warning("set_my_commands failed: %s", type(exc).__name__)
        try:
            restored = await restore_persisted_state(application)
            log.info("startup state restore complete: %s", restored)
        except Exception as exc:  # noqa: BLE001
            log.warning("startup state restore failed: %s", exc)
        application.bot_data["daily_recap_task"] = asyncio.create_task(
            _daily_recap_loop(application), name="daily-recap-scheduler")
        log.info("bot ready in %s mode (public=%s, strategy=%s)",
                 engine.mode, is_public_mode(), engine.auto_strategy())

    async def post_shutdown(application: Application):
        await graceful_shutdown(application)

    app.post_init = post_init
    app.post_shutdown = post_shutdown
    app.add_handler(MessageHandler(filters.COMMAND, remember_chat), group=1)
    return app


async def remember_chat(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update, context):
        return
    if update.effective_chat and update.effective_user:
        eng = E(context, update)
        eng.store.set_setting("notify_chat_id", str(update.effective_chat.id))
    text = (update.effective_message.text or "") if update.effective_message else ""
    cmd = text.split()[0].split("@")[0].lower() if text.startswith("/") else ""
    if cmd:
        if cmd != "/withdraw":
            clear_withdraw(context)
        if cmd != "/settings":
            clear_settings_input(context)
        if cmd != "/referral":
            context.user_data["awaiting_referral_code"] = False
        if cmd != "/connect":
            context.user_data["awaiting_key"] = False


def build_engine() -> tuple[Engine, Store, TrueMarketsClient]:
    database_url = os.environ.get("DATABASE_URL", "").strip() or None
    db_path = os.environ.get("DB_PATH", os.path.join(BASE_DIR, "truemarket.db"))
    store = Store(db_path, database_url=database_url)
    log.info("Storage backend initialized: %s%s", store.backend,
             f" (schema={store.pg_schema})" if store.pg_schema else "")
    auth = None
    try:
        loaded = load_key_from_env()
        if loaded:
            auth = TrueMarketsAuth(loaded[0], loaded[1], os.environ.get("TRUEMARKET_BASE_URL", "https://api.truemarkets.co"))
            log.info("True Markets API key loaded (key_id %s)", loaded[0])
    except AuthError as exc:
        log.error("True Markets API key could not be loaded: %s", exc)
    client = TrueMarketsClient(auth, os.environ.get("TRUEMARKET_BASE_URL", "https://api.truemarkets.co"))
    oid = owner_user_id(store)
    owner_store = store.for_user(oid) if oid is not None else store
    engine = Engine(client, owner_store, dry_run_default=env_bool("DRY_RUN", True),
                    fill_timeout=float(os.environ.get("FILL_TIMEOUT_SEC", "30")),
                    poll_interval=float(os.environ.get("POLL_INTERVAL_SEC", "2")))
    return engine, store, client


def start_health_server(engine: Engine, port: int | None = None) -> ThreadingHTTPServer | None:
    """Start a lightweight HTTP health server on 0.0.0.0:$PORT when PORT is set (e.g. Render Web Service)."""
    raw_port = str(port) if port is not None else os.environ.get("PORT", "").strip()
    if not raw_port:
        return None
    bind_port = int(raw_port)

    class HealthHandler(BaseHTTPRequestHandler):
        def _payload(self) -> bytes:
            return json.dumps({
                "status": "ok",
                "bot": "truemarketorderbot",
                "ok": True,
                "mode": engine.mode,
                "public_mode": is_public_mode(),
                "dry_run_default": env_bool("DRY_RUN", True),
                "storage": getattr(engine.store, "backend", "sqlite"),
            }).encode("utf-8")

        def do_GET(self):
            if self.path.split("?", 1)[0] in ("/", "/health"):
                body = self._payload()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()

        def do_HEAD(self):
            if self.path.split("?", 1)[0] in ("/", "/health"):
                body = self._payload()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
            else:
                self.send_response(404)
                self.end_headers()

        def log_message(self, format, *args):  # noqa: A002
            return

    server = ThreadingHTTPServer(("0.0.0.0", bind_port), HealthHandler)
    t = threading.Thread(target=server.serve_forever, name="health-http", daemon=True)
    t.start()
    log.info("health server listening on 0.0.0.0:%d", server.server_address[1])
    return server


# Env var names accepted for the Telegram bot token, in priority order.
# TRUEMARKET_BOT_TOKEN is the documented name. The others cover names that were
# entered by mistake on a host dashboard (for example "True-market-bot" on Render).
BOT_TOKEN_ENV_NAMES = (
    "TRUEMARKET_BOT_TOKEN",
    "TRUEMARKET_TELEGRAM_BOT_TOKEN",
    "TELEGRAM_BOT_TOKEN",
    "True-market-bot",
    "TRUE_MARKET_BOT",
    "TRUEMARKET_BOT",
)


def load_bot_token() -> tuple[str, str | None]:
    """Return (token, env var name it came from). Token is empty if none is set."""
    for name in BOT_TOKEN_ENV_NAMES:
        value = os.environ.get(name, "").strip().strip('"').strip("'")
        if value:
            return value, name
    return "", None


def main() -> None:
    token, token_source = load_bot_token()
    if token and token_source != "TRUEMARKET_BOT_TOKEN":
        log.warning("TRUEMARKET_BOT_TOKEN is not set; using bot token from env var %s", token_source)
    if not token:
        raise SystemExit("TRUEMARKET_BOT_TOKEN is not set")
    enc_secret = os.environ.get("KEY_ENCRYPTION_SECRET", "").strip()
    if is_public_mode() and not enc_secret:
        if os.environ.get("RENDER") and not env_bool("ALLOW_LEGACY_KEY_ENCRYPTION", False):
            raise SystemExit("KEY_ENCRYPTION_SECRET must be set in production when PUBLIC_MODE=true")
        log.warning("KEY_ENCRYPTION_SECRET is not set; using legacy bot-token fallback. Set KEY_ENCRYPTION_SECRET in production.")
    engine, store, client = build_engine()
    health = start_health_server(engine)
    app = build_app(token, engine, store)
    app.bot_data["health_server"] = health
    app.bot_data["coordinate_deployments"] = store.backend == "postgres"
    log.info("starting polling (SIGTERM/SIGINT handled cleanly via post_shutdown)")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()

