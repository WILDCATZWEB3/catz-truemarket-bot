"""Trading engine: manual orders, dry-run simulation, safety caps, and the automated buy/sell loop."""
from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import math
import os
import sqlite3
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Awaitable, Callable

import rules
from rules import D, fmt
from store import Store
from tmclient import ARENA_SYMBOLS, LOW_LIQ_SYMBOLS, TMError, TrueMarketsClient

log = logging.getLogger("truemarket.engine")

Notify = Callable[[str], Awaitable[None]]
AlertNotify = Callable[[str, str, str], Awaitable[None]]  # (kind, symbol, reason)

DEFAULT_LIMITS = {"max_order": D("500"), "max_vol": D("200000"), "max_loss": D("50")}
FINAL = {"complete", "canceled", "failed"}
AUTO_STRATEGIES = ("maker", "taker")
ROTATE_SYMBOL = "ROTATE"
MAX_CONSECUTIVE_API_ERRORS = 3
MAKER_ROTATE_MAX_SPREAD_BPS = D("10")
MAKER_ROTATE_MAX_TRADE_AGE = 3600.0
_AUTO_JOB: contextvars.ContextVar = contextvars.ContextVar("truemarket_auto_job", default=None)

STRATEGY_PRESETS: dict[str, dict] = {
    "safe": {
        "name": "safe",
        "label": "🛡 Safe",
        "summary": "Conservative Maker-First · smaller clips · 1-tick passive cushion · tight loss cap",
        "strategy": "maker",
        "usd_per_trade": D("10"),
        "delay_sec": 180.0,
        "maker_requote_sec": 15.0,
        "maker_max_requotes": 3,
        "maker_spread_ticks": 1,
        "max_order": D("500"),
        "max_vol": D("5000"),
        "max_loss": D("20"),
    },
    "balanced": {
        "name": "balanced",
        "label": "⚖️ Balanced",
        "summary": "Optimal 3× Arena Maker-First · standard clips · top-of-book requoting",
        "strategy": "maker",
        "usd_per_trade": D("25"),
        "delay_sec": 120.0,
        "maker_requote_sec": 10.0,
        "maker_max_requotes": 4,
        "maker_spread_ticks": 0,
        "max_order": D("500"),
        "max_vol": D("15000"),
        "max_loss": D("50"),
    },
    "fast": {
        "name": "fast",
        "label": "⚡ Fast",
        "summary": "High-throughput Maker-First · 5s rapid requotes · short hold · full $200K cap",
        "strategy": "maker",
        "usd_per_trade": D("50"),
        "delay_sec": 30.0,
        "maker_requote_sec": 5.0,
        "maker_max_requotes": 6,
        "maker_spread_ticks": 0,
        "max_order": D("500"),
        "max_vol": D("200000"),
        "max_loss": D("100"),
    },
}


class TradeError(Exception):
    pass


def to_dec(value, name: str = "value") -> Decimal:
    try:
        d = D(str(value).replace("$", "").replace(",", "").strip())
    except (InvalidOperation, ValueError) as exc:
        raise TradeError(f"{name} must be a number") from exc
    if not d.is_finite():
        raise TradeError(f"{name} must be a finite number")
    return d


def usd(x) -> str:
    return f"${D(x):,.2f}"


def _parse_ts(value) -> float | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def maker_share(o: dict, notional: Decimal) -> Decimal:
    """Maker part of an order's notional (exchange trade reports; falls back to the order liquidity flag)."""
    mn = o.get("maker_notional")
    if mn not in (None, ""):
        try:
            return min(D(mn), notional)
        except Exception:  # noqa: BLE001
            pass
    return notional if o.get("liquidity") == "maker" else D(0)


def day_start_utc() -> float:
    now = datetime.now(timezone.utc)
    return datetime(now.year, now.month, now.day, tzinfo=timezone.utc).timestamp()


def is_us_market_hours(now_utc: datetime | None = None) -> bool:
    """True during regular US equity hours (Mon-Fri 13:30-20:00 UTC, approx 9:30-16:00 ET)."""
    dt = now_utc or datetime.now(timezone.utc)
    if dt.weekday() >= 5:
        return False
    mins = dt.hour * 60 + dt.minute
    return 13 * 60 + 30 <= mins < 20 * 60


def arena_points(symbol: str, notional: Decimal, liquidity: str) -> Decimal:
    base = D(3) if liquidity == "maker" else D(1)
    mult = D(10) if symbol.upper() in LOW_LIQ_SYMBOLS else D(1)
    return D(notional) * base * mult


def maker_activity(book: dict | None, now: float | None = None) -> dict:
    """Activity based on exchange trades, not on quote updates (our own orders also move quotes)."""
    now = time.time() if now is None else now
    b = book or {}
    known = bool(b.get("activity_known"))
    at = b.get("last_trade_at")
    age = max(0.0, now - float(at)) if at else None
    if not known and age is None:
        return {"known": False, "age": None, "bonus": 0.0, "tier": 0}
    if age is None:
        tier, bonus = 0, 0.0
    elif age <= 120:
        tier, bonus = 4, 2400.0
    elif age <= 300:
        tier, bonus = 3, 1800.0
    elif age <= 900:
        tier, bonus = 2, 1200.0
    elif age <= MAKER_ROTATE_MAX_TRADE_AGE:
        tier, bonus = 1, 400.0
    else:
        tier, bonus = 0, 0.0
    count = int(b.get("recent_trades") or 0)
    sellers = float(b.get("recent_sell_usd") or 0)
    buyers = float(b.get("recent_buy_usd") or 0)
    bonus += min(300.0, 40.0 * count)
    if sellers > 0:
        bonus += min(180.0, 60.0 * math.log10(1.0 + sellers / 10.0))
    if buyers > 0:
        bonus += min(120.0, 40.0 * math.log10(1.0 + buyers / 10.0))
    bid = b.get("bid")
    size = b.get("bid_size")
    ask = b.get("ask")
    if bid and size and ask and D(ask) - D(bid) < 2 * rules.bucket_for(D(bid)).tick:
        # A new buy joins behind every existing order when the spread cannot be improved.
        bonus -= min(250.0, float(D(bid) * D(size)) / 4.0)
    return {"known": True, "age": age, "bonus": bonus, "tier": tier}


@dataclass
class AutoJob:
    symbol: str
    usd_per_trade: Decimal
    delay_sec: float
    max_cycles: int
    chat_id: int | None = None
    strategy: str = "maker"
    cycles_done: int = 0
    state: str = "starting"
    stop_requested: bool = False
    shutdown_requested: bool = False
    last_error: str | None = None
    stop_reason: str | None = None
    started_at: float = field(default_factory=time.time)
    task: asyncio.Task | None = None
    position_qty: Decimal = D(0)  # filled base qty currently held by this loop
    buy_price: Decimal | None = None
    rotate: bool = False
    rotate_top_n: int = 0
    rotate_pairs: list[str] = field(default_factory=list)
    current_symbol: str | None = None
    rotate_index: int = 0
    last_scan_at: float = 0.0
    last_skew: dict | None = None
    unfilled_pairs: dict[str, int] = field(default_factory=dict)
    last_unfilled_symbol: str | None = None
    last_wait_notice: float = 0.0
    recovered_positions: list[dict] = field(default_factory=list)


class Engine:
    def __init__(self, client: TrueMarketsClient, store: Store, dry_run_default: bool = True,
                 fill_timeout: float = 30.0, poll_interval: float = 2.0,
                 maker_requote_sec: float | None = None, maker_max_requotes: int | None = None,
                 maker_fallback_taker: bool | None = None):
        self.client = client
        self.store = store
        self.fill_timeout = fill_timeout
        self.poll_interval = poll_interval
        saved_req = store.get_setting("maker_requote_sec")
        saved_max_req = store.get_setting("maker_max_requotes")
        saved_spread = store.get_setting("maker_spread_ticks")
        saved_improve = store.get_setting("maker_improve_ticks")
        self.maker_requote_sec = float(maker_requote_sec if maker_requote_sec is not None
                                       else (saved_req if saved_req is not None else os.environ.get("MAKER_REQUOTE_SEC", "10")))
        self.maker_max_requotes = int(maker_max_requotes if maker_max_requotes is not None
                                      else (saved_max_req if saved_max_req is not None else os.environ.get("MAKER_MAX_REQUOTES", "3")))
        self.maker_spread_ticks = max(0, int(saved_spread)) if saved_spread is not None else 0
        self.maker_improve_ticks = max(0, int(saved_improve if saved_improve is not None else os.environ.get("MAKER_IMPROVE_TICKS", "1")))
        if maker_fallback_taker is None:
            self.maker_fallback_taker = os.environ.get("MAKER_FALLBACK_TAKER", "false").strip().lower() in ("1", "true", "yes", "on")
        else:
            self.maker_fallback_taker = bool(maker_fallback_taker)
        self.notify: Notify | None = None
        self.alert_notify: AlertNotify | None = None
        self._sync_at = 0.0
        self._sync_ok = False
        self._sync_lock = asyncio.Lock()
        self._sync_bg_task: asyncio.Task | None = None
        # Incremental sync state (in memory; a restart starts with one full sync).
        self._sync_full_at = 0.0
        self._sync_sigs: dict[str, tuple] = {}        # exchange order id -> last seen signature
        self._sync_reports: dict[str, list[dict]] = {}  # exchange order id -> all trade reports seen
        self._sync_report_keys: set[str] = set()
        self._sync_local_open: set[str] = set()       # local live orders that were not final last sync
        self.jobs: dict[str, AutoJob] = {}
        self.kill_switch = store.get_setting("kill_switch") == "1"
        self._paper_lock = asyncio.Lock()
        saved_mode = store.get_setting("mode")
        if saved_mode in ("dry", "live"):
            self.mode = saved_mode
        else:
            self.mode = "dry" if dry_run_default else "live"
        if self.mode == "live" and not client.has_key:
            self.mode = "dry"
        self.paper_start = D(os.environ.get("PAPER_START_USDC", "10000"))

    # ---------------- settings ----------------
    @property
    def is_dry(self) -> bool:
        return self.mode == "dry"

    def set_mode(self, mode: str) -> None:
        if mode not in ("dry", "live"):
            raise TradeError("mode must be dry or live")
        if mode == "live" and not self.client.has_key:
            raise TradeError("Live mode needs a True Markets API key (TRUEMARKET_API_KEY_JSON or TRUEMARKET_API_KEY_FILE).")
        if self.jobs:
            raise TradeError("Stop running auto loops before switching mode.")
        self.mode = mode
        self.store.set_setting("mode", mode)

    def limits(self) -> dict[str, Decimal]:
        out = {}
        for k, v in DEFAULT_LIMITS.items():
            env = os.environ.get({"max_order": "MAX_ORDER_USD", "max_vol": "MAX_DAILY_VOLUME_USD",
                                  "max_loss": "MAX_DAILY_LOSS_USD"}[k])
            saved = self.store.get_setting("limit_" + k)
            raw = saved if saved else (env if env else None)
            try:
                val = D(raw) if raw else v
                if not val.is_finite() or val <= 0:
                    val = v
            except Exception:  # noqa: BLE001
                val = v
            if k == "max_vol" and val > rules.MAX_DAILY_VOLUME_CAP:
                val = rules.MAX_DAILY_VOLUME_CAP
            out[k] = val
        return out

    def set_limit(self, name: str, value: Decimal) -> None:
        try:
            validated = rules.validate_limit_value(name, value)
        except rules.RuleError as exc:
            raise TradeError(str(exc)) from exc
        self.store.set_setting("limit_" + name, str(validated))

    def quick_sizes(self) -> list[Decimal]:
        try:
            uid = getattr(self.store, "user_id", "0")
            if hasattr(self.store, "get_quick_sizes"):
                if isinstance(self.store, Store):
                    return self.store.get_quick_sizes(uid)
                return self.store.get_quick_sizes()
        except Exception:  # noqa: BLE001
            pass
        return list(rules.DEFAULT_QUICK_SIZES)

    def auto_rotate_top_n(self) -> int:
        try:
            uid = getattr(self.store, "user_id", "0")
            return int(self.store.get_user_preferences(uid).get("auto_rotate_top_n", 3))
        except Exception:  # noqa: BLE001
            return 3

    def set_auto_rotate_top_n(self, top_n: int) -> int:
        uid = getattr(self.store, "user_id", "0")
        prefs = self.store.set_user_preferences(uid, auto_rotate_top_n=int(top_n))
        return int(prefs.get("auto_rotate_top_n", 3))

    def auto_strategy(self) -> str:
        saved = (self.store.get_setting("auto_strategy") or "").strip().lower()
        if saved in AUTO_STRATEGIES:
            return saved
        env = os.environ.get("AUTO_STRATEGY", "maker").strip().lower()
        return env if env in AUTO_STRATEGIES else "maker"

    def set_auto_strategy(self, strategy: str) -> str:
        s = strategy.strip().lower()
        if s in ("fast", "market", "cross"):
            s = "taker"
        elif s in ("passive", "post_only", "post-only"):
            s = "maker"
        if s not in AUTO_STRATEGIES:
            raise TradeError("strategy must be 'maker' or 'taker'")
        self.store.set_setting("auto_strategy", s)
        return s

    def set_kill_switch(self, active: bool) -> None:
        self.kill_switch = bool(active)
        self.store.set_setting("kill_switch", "1" if self.kill_switch else "0")

    def active_preset(self) -> str | None:
        uid = getattr(self.store, "user_id", "0")
        prefs = self.store.get_user_preferences(uid)
        p = prefs.get("active_preset")
        return p if p in STRATEGY_PRESETS else None

    def preset_defaults(self) -> tuple[Decimal, float]:
        saved_usd = self.store.get_setting("preset_order_usd")
        saved_delay = self.store.get_setting("preset_delay_sec")
        usd_val = D(saved_usd) if saved_usd else D("10")
        delay_val = float(saved_delay) if saved_delay else 120.0
        lim = self.limits()["max_order"]
        if usd_val > lim:
            usd_val = lim
        return usd_val, delay_val

    def apply_preset(self, name: str) -> dict:
        key = (name or "").strip().lower()
        if key not in STRATEGY_PRESETS:
            raise TradeError("Unknown preset. Choose: safe, balanced, or fast.")
        p = STRATEGY_PRESETS[key]
        self.set_auto_strategy(p["strategy"])
        self.set_limit("max_order", p["max_order"])
        self.set_limit("max_vol", p["max_vol"])
        self.set_limit("max_loss", p["max_loss"])
        self.maker_requote_sec = float(p["maker_requote_sec"])
        self.maker_max_requotes = int(p["maker_max_requotes"])
        self.maker_spread_ticks = int(p["maker_spread_ticks"])
        self.store.set_setting("maker_requote_sec", str(self.maker_requote_sec))
        self.store.set_setting("maker_max_requotes", str(self.maker_max_requotes))
        self.store.set_setting("maker_spread_ticks", str(self.maker_spread_ticks))
        self.store.set_setting("preset_order_usd", fmt(p["usd_per_trade"]))
        self.store.set_setting("preset_delay_sec", str(p["delay_sec"]))
        uid = getattr(self.store, "user_id", "0")
        self.store.set_user_preferences(uid, active_preset=key)
        return dict(p)

    def _loop_alerts_enabled(self) -> bool:
        try:
            uid = getattr(self.store, "user_id", "0")
            return bool(self.store.get_user_preferences(uid).get("loop_alerts", True))
        except Exception:  # noqa: BLE001
            return True

    def inventory_skew_enabled(self) -> bool:
        try:
            uid = getattr(self.store, "user_id", "0")
            return bool(self.store.get_user_preferences(uid).get("inventory_skew_enabled", True))
        except Exception:  # noqa: BLE001
            return True

    def set_inventory_skew(self, enabled: bool) -> bool:
        uid = getattr(self.store, "user_id", "0")
        prefs = self.store.set_user_preferences(uid, inventory_skew_enabled=bool(enabled))
        return bool(prefs.get("inventory_skew_enabled", True))

    async def inventory_skew_for(self, symbol: str, mid: Decimal | None = None) -> dict:
        """Compute live inventory skew for symbol using base vs quote available balances."""
        sym = symbol.upper().lstrip("$")
        enabled = self.inventory_skew_enabled()
        ref = mid
        if ref is None or ref <= 0:
            try:
                q = await self.quote(sym)
                ref = q["mid"]
            except Exception:  # noqa: BLE001
                ref = D(0)
        base_qty = D(0)
        quote_usd = D(0)
        try:
            base_qty, quote_usd = await asyncio.gather(
                self.available(sym, "sell"),
                self.available(sym, "buy"),
            )
        except Exception:  # noqa: BLE001
            pass
        base_val = max(D(base_qty), D(0)) * max(D(ref or 0), D(0))
        quote_val = max(D(quote_usd), D(0))
        skew = rules.compute_inventory_skew(base_val, quote_val)
        skew["enabled"] = enabled
        skew["symbol"] = sym
        skew["base_value_usd"] = base_val
        skew["quote_value_usd"] = quote_val
        return skew

    async def _emit_loop_alert(self, kind: str, symbol: str, reason: str) -> None:
        if not self._loop_alerts_enabled():
            return
        if self.alert_notify:
            try:
                await self.alert_notify(kind, symbol, reason)
                return
            except Exception:  # noqa: BLE001
                log.exception("alert_notify failed")
        tag = "[DRY] " if self.is_dry else "[LIVE] "
        await self.say(f"{tag}🚨 Loop alert ({symbol}): {reason}")

    async def say(self, text: str) -> None:
        if self.notify:
            try:
                await self.notify(text)
            except Exception:  # noqa: BLE001
                log.exception("notify failed")

    # ---------------- market helpers ----------------
    async def arena_asset(self, symbol: str) -> dict:
        symbol = symbol.upper().lstrip("$")
        if symbol not in ARENA_SYMBOLS:
            raise TradeError(f"{symbol} is not an Orderbook Arena book. Use /markets to see the 20 symbols.")
        assets = await self.client.arena_assets()
        a = assets.get(symbol)
        if not a:
            raise TradeError(f"{symbol} has no CeFi order book listing right now.")
        return a

    async def live_price(self, symbol: str) -> Decimal:
        return (await self.client.price(symbol.upper().lstrip("$")))["last"]

    async def quote(self, symbol: str) -> dict:
        """Fresh market snapshot for pricing.

        Uses the live CeFi order book top (best bid / best ask) kept in memory by the EBBO
        websocket. The REST candle price (/v1/defi/market/prices) can lag the book, so it is
        only fetched as a fallback reference when the book has no quote.
        """
        symbol = symbol.upper().lstrip("$")
        book = None
        try:
            book = await self.client.book(symbol)
        except Exception:  # noqa: BLE001
            log.exception("order book lookup failed for %s", symbol)
        bid = book.get("bid") if book else None
        ask = book.get("ask") if book else None
        candle = None
        if bid and ask:
            ref = (bid + ask) / 2
            source = "book"
        elif bid or ask:
            ref = bid or ask
            source = "book"
        else:
            try:
                candle = await self.live_price(symbol)
            except Exception:  # noqa: BLE001
                candle = None
            if not candle:
                raise TradeError(f"No live price available for {symbol} right now.")
            ref = candle
            source = "candle"
        return {"bid": bid, "ask": ask, "mid": ref, "last_trade": book.get("last_trade") if book else None,
                "candle": candle, "source": source}

    # ---------------- accounting ----------------
    def paper_state(self) -> tuple[Decimal, dict[str, Decimal], dict[str, Decimal]]:
        """Replay dry-run fills: returns (USDC, holdings qty, avg cost)."""
        cash = self.paper_start
        qty: dict[str, Decimal] = {}
        cost: dict[str, Decimal] = {}
        for o in self.store.filled_orders_chrono("dry"):
            fq = D(o["filled_qty"])
            px = D(o["avg_price"] or o["price"] or 0)
            fee = D(o["fee"] or 0)
            s = o["symbol"]
            if o["side"] == "buy":
                cash -= fq * px + fee
                cost[s] = cost.get(s, D(0)) + fq * px + fee
                qty[s] = qty.get(s, D(0)) + fq
            else:
                cash += fq * px - fee
                held = qty.get(s, D(0))
                if held > 0:
                    cost[s] = cost.get(s, D(0)) * max(held - fq, D(0)) / held
                qty[s] = held - fq
        return cash, qty, cost

    def paper_reserved(self) -> tuple[Decimal, dict[str, Decimal]]:
        usdc = D(0)
        held: dict[str, Decimal] = {}
        for o in self.store.list_orders(mode="dry", status="active"):
            remaining = D(o["qty"]) - D(o["filled_qty"])
            if o["side"] == "buy":
                usdc += remaining * D(o["price"])
            else:
                held[o["symbol"]] = held.get(o["symbol"], D(0)) + remaining
        return usdc, held

    async def available(self, symbol: str, side: str) -> Decimal:
        """Available USDC (for buys) or base asset (for sells)."""
        if self.is_dry:
            cash, qty, _ = self.paper_state()
            res_usdc, res_qty = self.paper_reserved()
            if side == "buy":
                return cash - res_usdc
            return qty.get(symbol, D(0)) - res_qty.get(symbol, D(0))
        bals = await self.client.balances()
        total = D(0)
        want = "USDC" if side == "buy" else symbol.upper()
        for b in bals:
            if str(b.get("symbol", "")).upper() == want:
                total += D(str(b.get("available") or 0))
        return total

    # ---------------- live fill sync ----------------
    async def sync_live_fills(self, max_age: float = 0.0) -> bool:
        """Mirror True Markets' executed CeFi orders into local SQLite (live mode).

        Render's disk is wiped on every deploy and orders that rested before filling were
        never re-read, so local rows alone under-count volume. Returns True if synced.
        """
        if self.is_dry or not self.client.has_key:
            return False
        if max_age > 0 and self._sync_ok and time.time() - self._sync_at < max_age:
            return True
        async with self._sync_lock:
            if max_age > 0 and self._sync_ok and time.time() - self._sync_at < max_age:
                return True
            ok = await self._sync_live_fills_now()
            self._sync_at = time.time()
            self._sync_ok = ok
            return ok

    def request_live_fill_sync(self, max_age: float = 60.0) -> bool:
        """Refresh fills in the background for read-only views. Never blocks the caller.

        Deduplicated: at most one background sync per engine at a time, and nothing is started
        when the last successful sync is younger than max_age. Returns True if a task was started.
        """
        if self.is_dry or not self.client.has_key:
            return False
        if max_age > 0 and self._sync_ok and time.time() - self._sync_at < max_age:
            return False
        task = self._sync_bg_task
        if task is not None and not task.done():
            return False
        if self._sync_lock.locked():
            return False
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return False
        self._sync_bg_task = loop.create_task(self._background_live_fill_sync(max_age))
        return True

    async def _background_live_fill_sync(self, max_age: float) -> None:
        try:
            await self.sync_live_fills(max_age=max_age)
        except Exception as exc:  # noqa: BLE001
            log.warning("background live fill sync failed: %s", type(exc).__name__)

    def _adopt_history_if_needed(self) -> None:
        adopt = getattr(self.store, "adopt_history_from_same_key", None)
        if not callable(adopt):
            return
        try:
            moved = adopt()
            if moved and moved.get("from"):
                log.info("adopted history from previous Telegram id(s) %s sharing this True Markets key: "
                         "%d orders, %d cycles", ",".join(moved["from"]), moved["orders"], moved["cycles"])
        except Exception as exc:  # noqa: BLE001
            log.warning("history adoption skipped: %s", exc)

    FULL_SYNC_INTERVAL = 900.0  # periodic full backfill between incremental syncs
    _OPEN_STATUSES = "active,pending,cancel_pending"

    @staticmethod
    def _order_sig(d: dict) -> tuple:
        return (str(d.get("status") or ""), str(d.get("executed_qty") or ""), str(d.get("updated_at") or ""),
                str(d.get("executed_vwap") or ""), str(d.get("fee") or ""))

    @staticmethod
    def _report_key(t: dict) -> str:
        return "|".join(str(t.get(k) or "") for k in ("match_id", "external_id", "trade_qty", "trade_price"))

    def _supports_incremental_sync(self) -> bool:
        return all(callable(getattr(self.client, n, None))
                   for n in ("list_orders_filtered", "list_cefi_trade_reports", "get_order"))

    def _local_open_live_ids(self) -> set[str]:
        out: set[str] = set()
        try:
            for o in self.store.list_orders_for_sync():
                if o.get("mode") == "live" and str(o.get("status") or "") not in FINAL:
                    out.add(str(o["id"]))
        except Exception as exc:  # noqa: BLE001
            log.debug("local open order scan failed: %s", exc)
        return out

    async def _sync_live_fills_now(self) -> bool:
        # Adoption is a synchronous DB write; keep it off the event loop and run it
        # even when the exchange order list cannot be fetched.
        t_start = time.monotonic()
        await asyncio.to_thread(self._adopt_history_if_needed)
        incremental = (self._supports_incremental_sync() and self._sync_full_at > 0
                       and time.time() - self._sync_full_at < self.FULL_SYNC_INTERVAL)
        if incremental:
            try:
                return await self._sync_live_fills_incremental(t_start)
            except Exception as exc:  # noqa: BLE001
                log.warning("incremental live fill sync failed (%s); running a full sync", exc)
        return await self._sync_live_fills_full(t_start)

    async def _sync_live_fills_full(self, t_start: float) -> bool:
        try:
            remote = await self.client.list_all_orders(venue="cefi")
        except Exception as exc:  # noqa: BLE001
            log.warning("live fill sync failed: %s", exc)
            return False
        trades_by_order: dict[str, list[dict]] = {}
        seen_trades: set[str] = set()
        reports_ok = True
        try:
            for t in await self.client.list_cefi_trade_reports():
                ext = t.get("external_id")
                if not ext:
                    continue
                key = str(t.get("match_id") or "") + "|" + str(ext)
                if t.get("match_id") and key in seen_trades:
                    continue  # same trade reported twice (e.g. overlapping pages)
                seen_trades.add(key)
                trades_by_order.setdefault(str(ext), []).append(t)
        except Exception as exc:  # noqa: BLE001
            reports_ok = False
            log.warning("cefi trade report sync failed (liquidity falls back to taker): %s", exc)
        ok = await asyncio.to_thread(self._apply_live_fill_sync, remote, trades_by_order)
        if ok and reports_ok and self._supports_incremental_sync():
            self._sync_sigs = {str(d.get("order_id") or d.get("id")): self._order_sig(d)
                               for d in remote if (d.get("order_id") or d.get("id"))}
            self._sync_reports = {k: list(v) for k, v in trades_by_order.items()}
            self._sync_report_keys = {self._report_key(t) for v in trades_by_order.values() for t in v}
            self._sync_local_open = await asyncio.to_thread(self._local_open_live_ids)
            self._sync_full_at = time.time()
        log.info("live fill sync (full) finished in %.2fs incl. exchange fetch (%d exchange orders)",
                 time.monotonic() - t_start, len(remote))
        return ok

    async def _sync_live_fills_incremental(self, t_start: float) -> bool:
        """Fetch only new trade reports, open orders and orders that were open locally.

        Trade activity is newest first, so paging stops at the first page whose reports were all
        seen before. Orders that filled, partially filled or changed show up either in the new
        reports, in the exchange's open-order list, or among the orders that were still open
        locally after the previous sync (those are re-read individually). A full sync runs at
        startup and every FULL_SYNC_INTERVAL seconds as a backfill.
        """
        known = self._sync_report_keys

        def page_known(page: list[dict]) -> bool:
            return all(self._report_key(t) in known for t in page)

        async def fetch_reports() -> list[dict]:
            try:
                return await self.client.list_cefi_trade_reports(stop=page_known)
            except TypeError:
                return await self.client.list_cefi_trade_reports()

        # Reports and the open-order list are independent: fetch them concurrently.
        reports, open_remote, local_open = await asyncio.gather(
            fetch_reports(),
            self.client.list_orders_filtered(self._OPEN_STATUSES, venue="cefi"),
            asyncio.to_thread(self._local_open_live_ids),
        )
        new_reports: list[dict] = []
        for t in reports:
            if not t.get("external_id"):
                continue
            k = self._report_key(t)
            if k in known:
                continue
            new_reports.append(t)

        fetched: dict[str, dict] = {}
        for d in open_remote:
            oid = d.get("order_id") or d.get("id")
            if oid:
                fetched[str(oid)] = d

        wanted: set[str] = set()
        for t in new_reports:
            wanted.add(str(t.get("external_id")))
        # Orders that were open locally (or on the exchange) last time and are no longer open now.
        for oid in (local_open | self._sync_local_open):
            if oid not in fetched:
                wanted.add(oid)
        for oid, d in fetched.items():
            prev = self._sync_sigs.get(oid)
            if prev is None or prev != self._order_sig(d):
                wanted.add(oid)
        lookups = [oid for oid in wanted if oid not in fetched]
        if len(lookups) > 60:
            raise RuntimeError(f"{len(lookups)} orders need individual reads")
        sem = asyncio.Semaphore(6)

        async def lookup(oid: str):
            async with sem:
                try:
                    return oid, await self.client.get_order(oid)
                except Exception as exc:  # noqa: BLE001
                    log.debug("incremental sync: order %s lookup failed: %s", oid, exc)
                    return oid, None

        for oid, d in await asyncio.gather(*(lookup(o) for o in lookups)):
            if isinstance(d, dict):
                d = d.get("data") if isinstance(d.get("data"), dict) else d
                if not (d.get("order_id") or d.get("id")):
                    d = {**d, "order_id": oid}
                fetched[oid] = d

        changed: list[dict] = []
        for oid in wanted:
            d = fetched.get(oid)
            if d is None:
                continue
            changed.append(d)

        # Merge new reports into the cached full report history so maker/taker splits stay complete.
        merged = {k: list(v) for k, v in self._sync_reports.items()}
        added_keys: set[str] = set()
        touched_by_report: set[str] = set()
        for t in new_reports:
            ext = str(t.get("external_id"))
            k = self._report_key(t)
            if k in added_keys:
                continue
            added_keys.add(k)
            merged.setdefault(ext, []).append(t)
            touched_by_report.add(ext)
        for oid in touched_by_report:
            if oid not in wanted and oid in fetched:
                changed.append(fetched[oid])
            elif oid not in wanted:
                # Report for an order we could not read: look it up.
                try:
                    d = await self.client.get_order(oid)
                    if isinstance(d, dict):
                        d = d.get("data") if isinstance(d.get("data"), dict) else d
                        changed.append({**d, "order_id": d.get("order_id") or d.get("id") or oid})
                except Exception:  # noqa: BLE001
                    pass
        reports_for_apply = {str(d.get("order_id") or d.get("id")): merged.get(str(d.get("order_id") or d.get("id")), [])
                             for d in changed}
        reports_for_apply = {k: v for k, v in reports_for_apply.items() if v}

        ok = await asyncio.to_thread(self._apply_live_fill_sync, changed, reports_for_apply)
        missing = [oid for oid in wanted if oid not in fetched]
        if missing:
            # Could not read some changed orders: do a full backfill on the next sync.
            self._sync_full_at = 0.0
        if ok:
            for oid, d in fetched.items():
                self._sync_sigs[oid] = self._order_sig(d)
            self._sync_reports = merged
            self._sync_report_keys = known | added_keys
            self._sync_local_open = await asyncio.to_thread(self._local_open_live_ids)
        log.info("live fill sync (incremental) finished in %.2fs (%d changed orders, %d new trade reports, %d lookups)",
                 time.monotonic() - t_start, len(changed), len(new_reports), len(lookups))
        return ok

    def _apply_live_fill_sync(self, remote: list, trades_by_order: dict[str, list[dict]]) -> bool:
        """Apply fetched exchange fills to local storage. Runs in a worker thread.

        Batched: reads the user's orders once, works out every insert/update in memory, then
        writes them in a single transaction. The old per-order path made 3-5 cross-region
        round-trips (and commits) per order while holding the Store lock, which took ~18 minutes
        for ~1000 orders on Frankfurt -> Oregon Postgres and blocked Telegram commands.
        Falls back to the per-order path if anything unexpected happens.
        """
        if not all(callable(getattr(self.store, n, None)) for n in
                   ("list_orders_for_sync", "order_owners", "insert_orders_bulk", "update_orders_bulk")):
            return self._apply_live_fill_sync_rowwise(remote, trades_by_order)
        try:
            return self._apply_live_fill_sync_batched(remote, trades_by_order)
        except Exception as exc:  # noqa: BLE001
            log.warning("batched live fill sync failed (%s); falling back to per-order sync", exc)
            return self._apply_live_fill_sync_rowwise(remote, trades_by_order)

    @staticmethod
    def _sync_fields_unchanged(before: dict, fields: dict) -> bool:
        """True if writing `fields` would leave the stored row exactly as it is.

        updated_at counts too: rows whose timestamp is re-stamped with now() on every sync are
        therefore still written, exactly as the per-order path did.
        """
        for k, v in fields.items():
            cur = before.get(k)
            if k == "updated_at":
                try:
                    if cur is None or float(cur) != float(v):
                        return False
                except (TypeError, ValueError):
                    return False
                continue
            if cur is None or v is None:
                if cur is not None or v is not None:
                    return False
            elif str(cur) != str(v):
                return False
        return True

    def _sync_lookup(self, rows_by_id: dict[str, dict], rows: list[dict], oid: str) -> dict | None:
        """In-memory equivalent of Store.get_order(oid) (exact id, or a unique prefix match)."""
        exact = rows_by_id.get(oid)
        if exact is not None and len(rows) == 1:
            return exact
        prefix = str(oid)
        matches = [r for r in rows if r["id"] == oid or str(r["id"]).startswith(prefix)]
        if len(matches) == 1:
            return matches[0]
        for r in matches:
            if r["id"] == oid:
                return r
        return None

    def _apply_live_fill_sync_batched(self, remote: list, trades_by_order: dict[str, list[dict]]) -> bool:
        t0 = time.monotonic()
        rows = self.store.list_orders_for_sync()
        rows_by_id = {r["id"]: r for r in rows}
        backend = getattr(self.store, "backend", None) or getattr(getattr(self.store, "_store", None), "backend", "sqlite")

        # Parse remote orders once.
        parsed: list[tuple[str, dict, Decimal, str]] = []
        for d in remote:
            oid = d.get("order_id") or d.get("id")
            if not oid:
                continue
            try:
                filled = D(str(d.get("executed_qty") or 0))
            except Exception:  # noqa: BLE001
                continue
            parsed.append((oid, d, filled, d.get("status") or "pending"))

        # Decide which missing orders need inserting (filled ones only), like the per-order path.
        candidates: dict[str, tuple[str, dict, Decimal, str]] = {}
        for oid, d, filled, status in parsed:
            if filled > 0 and oid not in candidates and self._sync_lookup(rows_by_id, rows, oid) is None:
                candidates[oid] = (oid, d, filled, status)
        inserted = 0
        if candidates:
            owners = self.store.order_owners(list(candidates))
            bulk: list[dict] = []
            slow: list[str] = []
            uid = getattr(self.store, "user_id", None)
            for oid in candidates:
                owner = owners.get(str(oid))
                if owner is None or (uid is not None and owner == str(uid)) or (uid is None):
                    # Not stored anywhere (or stored for this same user but not matched above,
                    # which cannot happen for exact ids): plain insert.
                    if owner is None:
                        _, d, filled, status = candidates[oid]
                        bulk.append(dict(id=oid, mode="live",
                                         symbol=str(d.get("asset_symbol") or "?").upper(),
                                         side=d.get("side", "?"), type=d.get("type", "limit"),
                                         price=d.get("price"), qty=str(d.get("qty") or filled),
                                         status=status, source="exchange"))
                    else:
                        slow.append(oid)
                else:
                    slow.append(oid)  # owned by another Telegram user: insert_order decides adoption
            if bulk:
                try:
                    self.store.insert_orders_bulk(bulk)
                    inserted += len(bulk)
                except Exception as exc:  # noqa: BLE001  (e.g. a concurrent insert of the same id)
                    log.info("live fill sync: bulk insert fell back to per-row inserts: %s", exc)
                    slow.extend(r["id"] for r in bulk)
            for oid in slow:
                _, d, filled, status = candidates[oid]
                try:
                    self.store.insert_order(id=oid, mode="live",
                                            symbol=str(d.get("asset_symbol") or "?").upper(),
                                            side=d.get("side", "?"), type=d.get("type", "limit"),
                                            price=d.get("price"), qty=str(d.get("qty") or filled),
                                            status=status, source="exchange")
                except sqlite3.IntegrityError as exc:
                    log.warning("live fill sync: could not record order %s: %s", oid, exc)
                inserted += 1
            rows = self.store.list_orders_for_sync()
            rows_by_id = {r["id"]: r for r in rows}
        before_by_id = {k: dict(v) for k, v in rows_by_id.items()}

        # Work out updates in memory, in the same order as the per-order path.
        pending: dict[str, dict] = {}  # exact row id -> final column values
        for oid, d, filled, status in parsed:
            local = self._sync_lookup(rows_by_id, rows, oid)
            if local is None:
                continue
            fields: dict = {"status": status if status != "initialized" else "pending",
                            "filled_qty": fmt(filled)}
            avg = d.get("executed_vwap")
            if avg not in (None, "", "0", 0) and D(str(avg)) > 0:
                fields["avg_price"] = str(avg)
            if d.get("fee") not in (None, ""):
                fields["fee"] = str(d.get("fee"))
            if status == "active" and local.get("type") == "limit":
                fields["note"] = "rested"
            reports = trades_by_order.get(str(oid))
            if filled > 0 and reports:
                maker_n = taker_n = pts = D(0)
                for t in reports:
                    n = D(str(t.get("trade_qty") or 0)) * D(str(t.get("trade_price") or 0))
                    liq_t = "maker" if str(t.get("liq_flag") or "").upper() in ("MAKER", "SETTER") else "taker"
                    if liq_t == "maker":
                        maker_n += n
                    else:
                        taker_n += n
                    pts += arena_points(local.get("symbol", ""), n, liq_t)
                fields["maker_notional"] = fmt(maker_n)
                fields["liquidity"] = "maker" if taker_n == 0 else ("taker" if maker_n == 0 else "mixed")
                fields["points"] = fmt(pts)
            else:
                if filled > 0 and not local.get("liquidity"):
                    fields["liquidity"] = "taker"
                if filled > 0:
                    px = D(str(fields.get("avg_price") or local.get("avg_price") or local.get("price") or 0))
                    liq = fields.get("liquidity") or local.get("liquidity") or "taker"
                    if liq == "mixed" and local.get("points"):
                        pass
                    else:
                        fields["points"] = fmt(arena_points(local.get("symbol", ""), filled * px, "maker" if liq == "maker" else "taker"))
            ts = _parse_ts(d.get("updated_at"))
            # update_order() stamps updated_at=now; set_updated_at() then restores the exchange time.
            fields["updated_at"] = time.time()
            if ts is not None and filled > 0:
                fields["updated_at"] = ts
            # update_order()/set_updated_at() match the exact id only.
            target = rows_by_id.get(oid)
            if target is None:
                continue
            target.update(fields)
            pending[oid] = {**pending.get(oid, {}), **fields}

        updates: list[tuple[str, dict]] = []
        skipped = 0
        for oid, fields in pending.items():
            before = before_by_id.get(oid)
            if before is not None and self._sync_fields_unchanged(before, fields):
                skipped += 1
                continue
            updates.append((oid, fields))
        self.store.update_orders_bulk(updates)

        rows_f = self.store.filled_orders_chrono("live")
        vol = sum((D(o["filled_qty"]) * D(o["avg_price"] or o["price"] or 0) for o in rows_f), D(0))
        pts = sum((D(o["points"]) for o in rows_f if o["points"]), D(0))
        log.info("live fill sync: %d filled orders, volume $%.2f, est Arena points %.1f (trade reports for %d orders)",
                 len(rows_f), vol, pts, len(trades_by_order))
        log.info("live fill sync took %.2fs (%d exchange orders, %d inserted, %d updated, batched, %s)",
                 time.monotonic() - t0, len(parsed), inserted, len(updates), backend)
        log.debug("live fill sync: %d unchanged orders skipped", skipped)
        return True

    def _apply_live_fill_sync_rowwise(self, remote: list, trades_by_order: dict[str, list[dict]]) -> bool:
        """Original one-order-at-a-time sync, kept as a fallback if the batched path fails."""
        for d in remote:
            oid = d.get("order_id") or d.get("id")
            if not oid:
                continue
            try:
                filled = D(str(d.get("executed_qty") or 0))
            except Exception:  # noqa: BLE001
                continue
            status = d.get("status") or "pending"
            local = self.store.get_order(oid)
            if local is None:
                if filled <= 0:
                    continue
                try:
                    self.store.insert_order(id=oid, mode="live",
                                            symbol=str(d.get("asset_symbol") or "?").upper(),
                                            side=d.get("side", "?"), type=d.get("type", "limit"),
                                            price=d.get("price"), qty=str(d.get("qty") or filled),
                                            status=status, source="exchange")
                except sqlite3.IntegrityError as exc:
                    log.warning("live fill sync: could not record order %s: %s", oid, exc)
                local = self.store.get_order(oid)
                if local is None:
                    # The id is already stored under a different Telegram user with a different key.
                    continue
            fields: dict = {"status": status if status != "initialized" else "pending",
                            "filled_qty": fmt(filled)}
            avg = d.get("executed_vwap")
            if avg not in (None, "", "0", 0) and D(str(avg)) > 0:
                fields["avg_price"] = str(avg)
            if d.get("fee") not in (None, ""):
                fields["fee"] = str(d.get("fee"))
            if status == "active" and local.get("type") == "limit":
                fields["note"] = "rested"
            reports = trades_by_order.get(str(oid))
            if filled > 0 and reports:
                # Exchange liquidity flags are authoritative (SETTER is a maker fill).
                maker_n = taker_n = pts = D(0)
                for t in reports:
                    n = D(str(t.get("trade_qty") or 0)) * D(str(t.get("trade_price") or 0))
                    liq_t = "maker" if str(t.get("liq_flag") or "").upper() in ("MAKER", "SETTER") else "taker"
                    if liq_t == "maker":
                        maker_n += n
                    else:
                        taker_n += n
                    pts += arena_points(local.get("symbol", ""), n, liq_t)
                fields["maker_notional"] = fmt(maker_n)
                fields["liquidity"] = "maker" if taker_n == 0 else ("taker" if maker_n == 0 else "mixed")
                fields["points"] = fmt(pts)
            else:
                if filled > 0 and not local.get("liquidity"):
                    fields["liquidity"] = "taker"
                if filled > 0:
                    px = D(str(fields.get("avg_price") or local.get("avg_price") or local.get("price") or 0))
                    liq = fields.get("liquidity") or local.get("liquidity") or "taker"
                    if liq == "mixed" and local.get("points"):
                        pass
                    else:
                        fields["points"] = fmt(arena_points(local.get("symbol", ""), filled * px, "maker" if liq == "maker" else "taker"))
            ts = _parse_ts(d.get("updated_at"))
            self.store.update_order(oid, **fields)
            if ts is not None and filled > 0:
                # Keep the exchange fill time so "today" uses the real execution day.
                self.store.set_updated_at(oid, ts)
        rows = self.store.filled_orders_chrono("live")
        vol = sum((D(o["filled_qty"]) * D(o["avg_price"] or o["price"] or 0) for o in rows), D(0))
        pts = sum((D(o["points"]) for o in rows if o["points"]), D(0))
        log.info("live fill sync: %d filled orders, volume $%.2f, est Arena points %.1f (trade reports for %d orders)",
                 len(rows), vol, pts, len(trades_by_order))
        return True



    # ---------------- safety ----------------
    def daily_volume(self) -> Decimal:
        start = day_start_utc()
        vol = D(0)
        for o in self.store.filled_orders_chrono(self.mode):
            if o["updated_at"] >= start:
                vol += D(o["filled_qty"]) * D(o["avg_price"] or o["price"] or 0)
        return vol

    def realized_pnl(self, since: float | None = None) -> Decimal:
        """Average-cost realized PnL over filled orders in the current mode."""
        pos: dict[str, list[Decimal]] = {}
        pnl = D(0)
        for o in self.store.filled_orders_chrono(self.mode):
            fq = D(o["filled_qty"])
            px = D(o["avg_price"] or o["price"] or 0)
            fee = D(o["fee"] or 0)
            q, c = pos.get(o["symbol"], [D(0), D(0)])
            if o["side"] == "buy":
                q += fq
                c += fq * px + fee
            else:
                avg = c / q if q > 0 else px
                closed = min(fq, q)
                trade_pnl = (px - avg) * closed - fee
                if since is None or o["updated_at"] >= since:
                    pnl += trade_pnl
                q -= closed
                c = avg * q
            pos[o["symbol"]] = [q, c]
        return pnl

    async def check_safety(self, notional: Decimal, symbol: str, source: str) -> None:
        lim = self.limits()
        if source == "auto" and self.kill_switch:
            raise TradeError("Kill switch is active. Send /auto start again to re-arm.")
        if notional > lim["max_order"]:
            raise TradeError(f"Order value {usd(notional)} exceeds max order {usd(lim['max_order'])} (see /limits).")
        if not self.is_dry:
            await self.sync_live_fills(max_age=20)
        vol = self.daily_volume()
        if vol + notional > lim["max_vol"]:
            raise TradeError(f"Daily volume cap reached: {usd(vol)} traded today + {usd(notional)} > {usd(lim['max_vol'])}.")
        loss = -self.realized_pnl(day_start_utc())
        if loss >= lim["max_loss"]:
            raise TradeError(f"Daily loss cap reached: {usd(loss)} lost today (max {usd(lim['max_loss'])}).")

    # ---------------- dry-run matching ----------------
    async def match_paper_orders(self) -> list[dict]:
        """Fill resting dry-run limit orders whose price has been crossed. Returns filled orders."""
        filled = []
        async with self._paper_lock:
            for o in self.store.list_orders(mode="dry", status="active"):
                px = D(o["price"])
                crossed = False
                try:
                    q = await self.quote(o["symbol"])
                except Exception:  # noqa: BLE001
                    q = None
                if q:
                    if o["side"] == "buy":
                        if q.get("ask") is not None:
                            crossed = q["ask"] <= px
                        elif q.get("mid") is not None:
                            crossed = q["mid"] <= px
                    else:
                        if q.get("bid") is not None:
                            crossed = q["bid"] >= px
                        elif q.get("mid") is not None:
                            crossed = q["mid"] >= px
                else:
                    try:
                        last = await self.live_price(o["symbol"])
                    except Exception:  # noqa: BLE001
                        continue
                    crossed = (o["side"] == "buy" and last <= px) or (o["side"] == "sell" and last >= px)
                if crossed:
                    self._paper_fill(o["id"], px, "maker")
                    filled.append(self.store.get_order(o["id"]))
        return filled

    def _paper_fill(self, order_id: str, fill_price: Decimal, liquidity: str) -> None:
        o = self.store.get_order(order_id)
        qty = D(o["qty"])
        notional = qty * fill_price
        self.store.update_order(order_id, status="complete", filled_qty=fmt(qty), avg_price=fmt(fill_price),
                                liquidity=liquidity, points=fmt(arena_points(o["symbol"], notional, liquidity)))

    # ---------------- order placement ----------------
    async def place(self, symbol: str, side: str, order_type: str, qty: Decimal | None = None,
                    usd_amount: Decimal | None = None, price: Decimal | None = None,
                    source: str = "manual", closing: bool = False, post_only: bool = False) -> dict:
        """Place an order. Returns normalized dict."""
        symbol = symbol.upper().lstrip("$")
        # Warm the independent lookups concurrently (catalog, live book, balances, fill history)
        # so pricing + safety checks don't add sequential network round-trips.
        warm = [asyncio.ensure_future(self.quote(symbol))]

        if not self.is_dry:
            warm.append(asyncio.ensure_future(self.available(symbol, side)))
            warm.append(asyncio.ensure_future(self.sync_live_fills(max_age=20)))
        for t in warm:
            t.add_done_callback(lambda f: f.cancelled() or f.exception())
        try:
            asset = await self.arena_asset(symbol)
        except Exception:
            for t in warm:
                t.cancel()
            raise
        if not asset.get("tradeable", False) and side == "buy":
            raise TradeError(f"{symbol} is not tradeable on the True Markets order book right now.")
        if order_type == "limit" and "limit" not in (asset.get("order_types") or ["limit"]):
            raise TradeError(f"{symbol} does not support limit orders right now.")
        q = await warm[0]
        last = q["mid"]
        price_basis = "explicit"
        applied_skew: dict | None = None
        eff_spread_ticks = 0
        maker_improved = False
        if order_type == "limit":
            if price is None:
                if post_only:
                    if self.inventory_skew_enabled():
                        try:
                            applied_skew = await self.inventory_skew_for(symbol, mid=last)
                        except Exception:  # noqa: BLE001
                            applied_skew = None
                    # Never back off a closing sell just because the account holds ample USDC
                    eff_skew = applied_skew
                    if closing and side == "sell" and applied_skew and applied_skew.get("bias") == "heavy_quote":
                        eff_skew = None
                    eff_spread_ticks = rules.effective_maker_spread_ticks(side, self.maker_spread_ticks, eff_skew)
                    px = rules.skewed_maker_price(
                        side, q["bid"], q["ask"], last,
                        base_spread_ticks=self.maker_spread_ticks,
                        skew=eff_skew,
                        improve_ticks=self.maker_improve_ticks,
                    )
                    maker_improved = bool(
                        (side == "buy" and q["bid"] is not None and px > q["bid"])
                        or (side == "sell" and q["ask"] is not None and px < q["ask"])
                    )
                    price_basis = "maker bid" if side == "buy" else "maker ask"
                    if maker_improved:
                        price_basis += " (+1t inside)"
                    if eff_skew and eff_skew.get("bias") != "neutral":
                        extra = eff_skew["buy_extra_ticks"] if side == "buy" else eff_skew["sell_extra_ticks"]
                        if extra > 0:
                            price_basis += f" (skew +{extra}t)"
                        else:
                            price_basis += " (skew tight)"
                elif side == "buy" and q["ask"]:
                    px = rules.round_price(q["ask"], "sell")
                    price_basis = "best ask"
                elif side == "sell" and q["bid"]:
                    px = rules.round_price(q["bid"], "buy")
                    price_basis = "best bid"
                else:
                    px = rules.round_price(last, "sell" if side == "buy" else "buy")
                    price_basis = "mid" if q["source"] == "book" else "reference price"
            else:
                px = rules.round_price(price, "buy" if (post_only and side == "buy") else ("sell" if post_only else "nearest"))
                if post_only:
                    if side == "buy" and q["ask"] and px >= q["ask"]:
                        raise TradeError(f"Post-only buy price {fmt(px)} would cross best ask {fmt(q['ask'])}.")
                    if side == "sell" and q["bid"] and px <= q["bid"]:
                        raise TradeError(f"Post-only sell price {fmt(px)} would cross best bid {fmt(q['bid'])}.")
                    price_basis = "explicit maker"
        else:
            px = None
            price_basis = "market"
        ref = px if px is not None else last
        if qty is None:
            if usd_amount is None:
                raise TradeError("size required")
            qty = rules.size_from_usd(usd_amount, ref)
        else:
            qty = rules.round_qty(qty, ref, "floor")
        if qty <= 0:
            raise TradeError("Size rounds down to zero at this price's lot size; increase the amount.")
        problems = rules.validate_order(px, qty, side, last, order_type=order_type)
        if problems:
            raise TradeError("; ".join(problems))
        notional = qty * ref
        if not closing:
            await self.check_safety(notional, symbol, source)

        if side == "buy":
            avail = await (warm[1] if len(warm) > 1 else self.available(symbol, "buy"))
            if avail < notional:
                raise TradeError(f"Insufficient USDC: need {usd(notional)}, available {usd(avail)}.")
        else:
            avail = await (warm[1] if len(warm) > 1 else self.available(symbol, "sell"))
            if avail < qty:
                raise TradeError(f"Insufficient {symbol}: need {fmt(qty)}, available {fmt(max(avail, D(0)))}.")

        log.info("placing %s %s %s qty=%s limit=%s basis=%s bid=%s ask=%s mid=%s quote_src=%s mode=%s",
                 source, side, symbol, fmt(qty), fmt(px) if px is not None else "-", price_basis,
                 fmt(q["bid"]) if q["bid"] else "-", fmt(q["ask"]) if q["ask"] else "-", fmt(q["mid"]),
                 q["source"], self.mode)
        if self.is_dry:
            out = self._place_paper(symbol, side, order_type, qty, px, last, source, q)
        else:
            out = await self._place_live(asset, symbol, side, order_type, qty, px, last, source)
        out["quote"] = q
        out["price_basis"] = price_basis
        out["maker_improved"] = maker_improved
        out["maker_eff_spread_ticks"] = eff_spread_ticks
        if applied_skew is not None:
            out["inventory_skew"] = applied_skew
        return out

    def _place_paper(self, symbol, side, order_type, qty, px, last, source, q=None) -> dict:
        oid = "dry-" + uuid.uuid4().hex[:10]
        self.store.insert_order(id=oid, mode="dry", symbol=symbol, side=side, type=order_type,
                                price=fmt(px) if px is not None else None, qty=fmt(qty), status="active",
                                source=source)
        if order_type == "market":
            self._paper_fill(oid, last, "taker")
        else:
            if q and side == "buy" and q.get("ask"):
                marketable = px >= q["ask"]
            elif q and side == "sell" and q.get("bid"):
                marketable = px <= q["bid"]
            else:
                marketable = (side == "buy" and px >= last) or (side == "sell" and px <= last)
            if marketable:
                self._paper_fill(oid, px, "taker")
        return self._norm_local(self.store.get_order(oid))

    async def _place_live(self, asset, symbol, side, order_type, qty, px, last, source) -> dict:
        body = {"asset_id": asset["id"], "qty": fmt(qty), "qty_unit": "base", "side": side,
                "type": order_type, "venue": "cefi"}
        if order_type == "limit":
            body["price"] = fmt(px)
        try:
            resp = await self.client.create_order(body)
        except TMError as exc:
            raise TradeError(str(exc)) from exc
        oid = resp.get("order_id")
        if not oid:
            issues = (resp.get("quote") or {}).get("issues")
            raise TradeError(f"Order not created: {issues or 'no order_id returned'}")
        payloads = resp.get("payloads") or []
        self.store.insert_order(id=oid, mode="live", symbol=symbol, side=side, type=order_type,
                                price=fmt(px) if px is not None else None, qty=fmt(qty), status="pending",
                                source=source)
        active_job = _AUTO_JOB.get()
        if source == "auto" and active_job is not None:
            try:
                ledger = self._auto_ledger()
                ledger[str(oid)] = {"job": active_job.symbol, "symbol": symbol, "side": side}
                self._save_auto_ledger(ledger)
            except Exception as exc:
                # The signed order has not been executed unless no signature was required.
                if payloads:
                    self.store.update_order(oid, status="failed", note="Could not persist auto order")
                raise TradeError("Could not persist automatic order tracking; stopped for safety.") from exc
        if payloads:
            try:
                await self.client.execute_order(oid, self.client.sign_payloads(payloads))
            except TMError as exc:
                if exc.code != "already_submitted":
                    self.store.update_order(oid, status="failed", note=str(exc)[:200])
                    raise TradeError(f"Order execute failed: {exc}") from exc
        return await self.refresh_live_order(oid)

    def _norm_local(self, o: dict) -> dict:
        return {"id": o["id"], "symbol": o["symbol"], "side": o["side"], "type": o["type"],
                "price": D(o["price"]) if o["price"] else None, "qty": D(o["qty"]),
                "filled_qty": D(o["filled_qty"]), "avg_price": D(o["avg_price"]) if o["avg_price"] else None,
                "status": o["status"], "liquidity": o["liquidity"], "mode": o["mode"],
                "maker_notional": D(o["maker_notional"]) if o.get("maker_notional") not in (None, "") else None,
                "points": D(o["points"]) if o.get("points") not in (None, "") else None}

    async def refresh_live_order(self, order_id: str) -> dict:
        try:
            d = await self.client.get_order(order_id)
        except TMError as exc:
            raise TradeError(f"Could not read order {order_id}: {exc}") from exc
        local = self.store.get_order(order_id) or {}
        if not local:
            try:
                self.store.insert_order(id=order_id, mode="live", symbol=str(d.get("asset_symbol", "?")).upper(),
                                        side=d.get("side", "?"), type=d.get("type", "limit"), price=d.get("price"),
                                        qty=str(d.get("qty") or 0), status="pending", source="external")
            except sqlite3.IntegrityError as exc:
                log.warning("could not record external order %s: %s", order_id, exc)
            local = self.store.get_order(order_id) or {}
        status = d.get("status") or local.get("status") or "pending"
        filled = D(str(d.get("executed_qty") or 0))
        avg = d.get("executed_vwap")
        fields = {"status": status if status != "initialized" else "pending", "filled_qty": fmt(filled)}
        if avg:
            fields["avg_price"] = str(avg)
        if d.get("fee") not in (None, ""):
            fields["fee"] = str(d.get("fee"))
        if filled > 0 and not local.get("liquidity"):
            # Heuristic: a limit order that was seen resting ('active') before filling counts as maker.
            fields["liquidity"] = "maker" if (local.get("type") == "limit" and local.get("note") == "rested") else "taker"
        if status == "active" and local.get("type") == "limit":
            fields["note"] = "rested"
        if filled > 0:
            px = D(str(avg)) if avg else D(local.get("price") or 0)
            liq = fields.get("liquidity") or local.get("liquidity") or "taker"
            fields["points"] = fmt(arena_points(local.get("symbol", ""), filled * px, liq))
        self.store.update_order(order_id, **fields)
        saved = self.store.get_order(order_id)
        if saved is None:
            # The id is stored under another Telegram user (different key); report the exchange state
            # without touching that user's row.
            saved = {"id": order_id, "symbol": str(d.get("asset_symbol") or local.get("symbol") or "?").upper(),
                     "side": d.get("side") or "?", "type": d.get("type") or "limit", "price": d.get("price"),
                     "qty": str(d.get("qty") or 0), "filled_qty": fields["filled_qty"],
                     "avg_price": fields.get("avg_price"), "status": fields["status"],
                     "liquidity": fields.get("liquidity"), "mode": "live", "maker_notional": None,
                     "points": fields.get("points")}
        return self._norm_local(saved)

    async def get_order(self, order_id: str) -> dict | None:
        o = self.store.get_order(order_id)
        if not o:
            return None
        if o["mode"] == "live" and o["status"] not in FINAL:
            return await self.refresh_live_order(order_id)
        if o["mode"] == "dry" and o["status"] == "active":
            await self.match_paper_orders()
            o = self.store.get_order(order_id)
        return self._norm_local(o)

    async def open_orders(self) -> list[dict]:
        if self.is_dry:
            await self.match_paper_orders()
            return [self._norm_local(o) for o in self.store.list_orders(mode="dry", status="active")]
        try:
            remote = await self.client.list_orders(status="active,pending,cancel_pending", venue="cefi")
        except TMError as exc:
            raise TradeError(str(exc)) from exc
        out = []
        for d in remote:
            oid = d.get("order_id") or d.get("id")
            out.append(await self.refresh_live_order(oid))
        return out

    async def cancel(self, order_id: str) -> dict:
        o = self.store.get_order(order_id)
        if o is None and not self.is_dry:
            o = {"id": order_id, "mode": "live", "status": "active"}
        if o is None:
            raise TradeError(f"Order {order_id} not found.")
        if o["status"] in FINAL:
            raise TradeError(f"Order {o['id']} is already {o['status']}.")
        if o["mode"] == "dry":
            self.store.update_order(o["id"], status="canceled")
            return self._norm_local(self.store.get_order(o["id"]))
        try:
            resp = await self.client.cancel_order(o["id"])
            payloads = (resp or {}).get("payloads") or []
            if payloads:
                await self.client.cancel_execute(o["id"], self.client.sign_payloads(payloads))
        except TMError as exc:
            raise TradeError(f"Cancel failed: {exc}") from exc
        cur = await self.refresh_live_order(o["id"])
        for _ in range(5):
            if cur["status"] in FINAL:
                return cur
            await asyncio.sleep(1)
            cur = await self.refresh_live_order(o["id"])
        return cur

    async def cancel_all(self) -> int:
        n = 0
        if self.is_dry:
            for o in self.store.list_orders(mode="dry", status="active"):
                self.store.update_order(o["id"], status="canceled")
                n += 1
            return n
        try:
            resp = await self.client.cancel_all("cefi")
            n = int((resp or {}).get("canceled_count") or 0)
        except TMError as exc:
            raise TradeError(f"Cancel all failed: {exc}") from exc
        for o in self.store.list_orders(mode="live"):
            if o["status"] not in FINAL:
                try:
                    await self.refresh_live_order(o["id"])
                except TradeError:
                    pass
        return n

    # ---------------- manual helpers ----------------
    async def buy(self, symbol: str, usd_amount: Decimal, price: Decimal | None = None) -> dict:
        if usd_amount <= 0:
            raise TradeError("USD amount must be positive")
        return await self.place(symbol, "buy", "limit", usd_amount=usd_amount, price=price)

    async def sell(self, symbol: str, qty: str, price: Decimal | None = None, market: bool = False) -> dict:
        symbol = symbol.upper().lstrip("$")
        if str(qty).lower() == "all":
            q = await self.available(symbol, "sell")
            if q <= 0:
                raise TradeError(f"No {symbol} available to sell.")
        else:
            q = to_dec(qty, "quantity")
        if q <= 0:
            raise TradeError("quantity must be positive")
        return await self.place(symbol, "sell", "market" if market else "limit", qty=q, price=price)
    # ---------------- stats ----------------
    async def stats(self) -> dict:
        if not self.is_dry:
            await self.sync_live_fills()
        vol = D(0)
        pts = D(0)
        maker_vol = D(0)
        taker_vol = D(0)
        fills = 0
        for o in self.store.filled_orders_chrono(self.mode):
            fq = D(o["filled_qty"])
            px = D(o["avg_price"] or o["price"] or 0)
            n = fq * px
            vol += n
            fills += 1
            m = maker_share(o, n)
            maker_vol += m
            taker_vol += n - m
            if o["points"]:
                pts += D(o["points"])
            else:
                mult = D(10) if o["symbol"].upper() in LOW_LIQ_SYMBOLS else D(1)
                pts += (m * 3 + (n - m)) * mult
        return {"mode": self.mode, "volume": vol, "points": pts, "maker_volume": maker_vol,
                "taker_volume": taker_vol, "fills": fills, "realized_pnl": self.realized_pnl(),
                "today_volume": self.daily_volume(), "today_pnl": self.realized_pnl(day_start_utc()),
                "cycles": len(self.store.list_cycles(self.mode, 100000))}

    # ---------------- automation ----------------
    def _persist_job(self, job: AutoJob, active: int = 1) -> None:
        try:
            self.store.save_auto_loop(
                job.symbol,
                mode=self.mode,
                usd_per_trade=fmt(job.usd_per_trade),
                delay_sec=job.delay_sec,
                max_cycles=job.max_cycles,
                cycles_done=job.cycles_done,
                strategy=job.strategy,
                position_qty=fmt(job.position_qty),
                buy_price=fmt(job.buy_price) if job.buy_price is not None else None,
                chat_id=job.chat_id,
                active=active,
                rotate_top_n=job.rotate_top_n if job.rotate else 0,
                current_symbol=job.current_symbol if job.rotate else None,
            )
        except Exception:  # noqa: BLE001
            log.exception("failed to persist auto loop %s", job.symbol)

    def _clear_job_state(self, job: AutoJob) -> None:
        try:
            if job.position_qty > 0:
                self._persist_job(job, active=0)
            else:
                self.store.remove_auto_loop(job.symbol)
        except Exception:  # noqa: BLE001
            log.exception("failed to clear persisted auto loop %s", job.symbol)

    async def auto_start(self, symbol: str, usd_per_trade: Decimal, delay_sec: float = 120, max_cycles: int = 0,
                         chat_id: int | None = None, strategy: str | None = None,
                         cycles_done: int = 0, position_qty: Decimal = D(0),
                         buy_price: Decimal | None = None) -> AutoJob:
        symbol = symbol.upper().lstrip("$")
        asset = await self.arena_asset(symbol)
        if not asset.get("tradeable", False):
            raise TradeError(f"{symbol} is not tradeable right now.")
        if usd_per_trade < D(1):
            raise TradeError("usd_per_trade must be at least $1.")
        if usd_per_trade > self.limits()["max_order"]:
            raise TradeError(f"usd_per_trade {usd(usd_per_trade)} exceeds max order {usd(self.limits()['max_order'])}.")
        if delay_sec < 0:
            raise TradeError("delay must be >= 0")
        strat = (strategy or self.auto_strategy()).strip().lower()
        if strat not in AUTO_STRATEGIES:
            raise TradeError("strategy must be 'maker' or 'taker'")
        if symbol in self.jobs and self.jobs[symbol].task and not self.jobs[symbol].task.done():
            raise TradeError(f"Auto loop for {symbol} is already running.")
        self.set_kill_switch(False)
        job = AutoJob(symbol, usd_per_trade, float(delay_sec), int(max_cycles), chat_id,
                      strategy=strat, cycles_done=int(cycles_done),
                      position_qty=D(position_qty), buy_price=D(buy_price) if buy_price is not None else None)
        self.jobs[symbol] = job
        self._persist_job(job, active=1)
        job.task = asyncio.create_task(self._auto_loop(job), name=f"auto-{symbol}")
        return job

    async def scan_arena_markets(self, which: str = "all", sort_by: str = "maker") -> list[dict]:
        """Scan live orderbooks across all 20 Arena pairs (EBBO WS cache with REST fallback).

        Returns list of dicts with bid, ask, mid, spread_bps, depth_usd, maker_score, top_maker.
        """
        assets = await self.client.arena_assets()
        syms = [s for s in ARENA_SYMBOLS if which != "10x" or s in LOW_LIQ_SYMBOLS]
        now = time.time()

        async def _inspect(sym: str) -> dict:
            a = assets.get(sym)
            tradeable = bool(a and a.get("tradeable", False))
            book = None
            try:
                book = await self.client.book(sym, max_age=180, wait=0.25)
            except Exception:  # noqa: BLE001
                book = None
            bid = D(book["bid"]) if book and book.get("bid") else None
            ask = D(book["ask"]) if book and book.get("ask") else None
            bid_sz = D(book["bid_size"]) if book and book.get("bid_size") else None
            ask_sz = D(book["ask_size"]) if book and book.get("ask_size") else None
            last_trade = D(book["last_trade"]) if book and book.get("last_trade") else None
            change_24h = None
            source = "book" if (bid or ask) else "none"
            mid: Decimal | None = None
            spread_bps: Decimal | None = None
            depth_usd: Decimal | None = None

            if bid and ask and bid > 0 and ask >= bid:
                mid = (bid + ask) / 2
                if mid > 0:
                    spread_bps = ((ask - bid) / mid) * D("10000")
            elif bid or ask:
                mid = bid or ask
            else:
                try:
                    p = await self.client.price(sym)
                    mid = D(p["last"])
                    change_24h = p.get("change_24h_pct")
                    source = "rest"
                except Exception:  # noqa: BLE001
                    source = "none"

            if bid and bid_sz and ask and ask_sz:
                depth_usd = bid * bid_sz + ask * ask_sz
            elif bid and bid_sz:
                depth_usd = bid * bid_sz
            elif ask and ask_sz:
                depth_usd = ask * ask_sz

            spread_ticks = None
            if bid and ask and ask >= bid:
                tick = rules.bucket_for(ask).tick
                spread_ticks = int(((ask - bid) / tick).to_integral_value())

            activity = maker_activity(book, now)
            maker_score = 0.0
            if tradeable and bid and ask and spread_bps is not None and spread_bps <= D("500"):
                rec = float((book or {}).get("received_at") or 0.0)
                age_sec = max(0.0, now - rec) if rec > 0 else 60.0
                fresh_bonus = max(0.0, 20.0 - min(age_sec, 20.0))
                has_trade_bonus = 10.0 if last_trade else 0.0
                mult_bonus = 5.0 if sym in LOW_LIQ_SYMBOLS else 0.0
                depth_bonus = min(30.0, float(depth_usd) / 500.0) if depth_usd and depth_usd > 0 else 0.0
                # Tight >=2-tick spreads allow 1-tick inside improvement for #1 priority; deprioritize wide illiquid spreads
                improve_bonus = 150.0 if (spread_ticks is not None and spread_ticks >= 2 and spread_bps <= D("5")) else 0.0
                wide_mult = 0.5 if spread_bps > D("15") else 1.0
                maker_score = (1000.0 / (1.0 + float(spread_bps)) + improve_bonus + fresh_bonus + has_trade_bonus + mult_bonus + depth_bonus) * wide_mult
                if activity["known"]:
                    maker_score = max(0.01, maker_score + activity["bonus"])
                    if activity["tier"] == 0:
                        maker_score *= 0.1
                    if spread_bps > MAKER_ROTATE_MAX_SPREAD_BPS:
                        maker_score *= 0.2

            return {
                "symbol": sym,
                "tradeable": tradeable,
                "is_10x": sym in LOW_LIQ_SYMBOLS,
                "bid": bid,
                "ask": ask,
                "mid": mid,
                "spread_bps": spread_bps,
                "spread_ticks": spread_ticks,
                "bid_size": bid_sz,
                "ask_size": ask_sz,
                "depth_usd": depth_usd,
                "last_trade": last_trade,
                "last_trade_age_sec": activity["age"],
                "change_24h_pct": change_24h,
                "source": source,
                "maker_score": maker_score,
                "top_maker": False,
            }

        rows = list(await asyncio.gather(*(_inspect(s) for s in syms)))
        # Highlight top 3 pairs best suited for 3x Maker-First quoting right now
        eligible = [r for r in rows if r["maker_score"] > 0]
        eligible.sort(key=lambda r: (-r["maker_score"], r["spread_bps"] if r["spread_bps"] is not None else D("999999"), r["symbol"]))
        for r in eligible[:3]:
            r["top_maker"] = True

        sb = (sort_by or "maker").strip().lower()
        if sb == "spread":
            rows.sort(key=lambda r: (
                0 if (r["tradeable"] and r["spread_bps"] is not None) else 1,
                r["spread_bps"] if r["spread_bps"] is not None else D("999999"),
                r["symbol"],
            ))
        elif sb == "depth":
            rows.sort(key=lambda r: (
                0 if (r["tradeable"] and r["depth_usd"] is not None and r["depth_usd"] > 0) else 1,
                -(r["depth_usd"] if r["depth_usd"] is not None else D(-1)),
                r["spread_bps"] if r["spread_bps"] is not None else D("999999"),
                r["symbol"],
            ))
        else:
            rows.sort(key=lambda r: (
                0 if r["maker_score"] > 0 else (1 if r["tradeable"] else 2),
                -r["maker_score"],
                r["spread_bps"] if r["spread_bps"] is not None else D("999999"),
                r["symbol"],
            ))
        return rows

    async def scan_top_arena_pairs(self, top_n: int = 3, max_spread_bps: Decimal = D("500"),
                                   strategy: str | None = None) -> list[dict]:
        """Scan live True Markets Arena orderbooks across the 20 pairs and rank by spread quality & activity."""
        top_n = max(1, min(int(top_n), len(ARENA_SYMBOLS)))
        assets = await self.client.arena_assets()
        tradeable = [s for s in ARENA_SYMBOLS if assets.get(s, {}).get("tradeable", False)]
        if not tradeable:
            return []

        async def _inspect(sym: str) -> dict | None:
            try:
                book = await self.client.book(sym, max_age=180, wait=0.2)
            except Exception:  # noqa: BLE001
                return None
            if not book:
                return None
            bid = D(book["bid"]) if book.get("bid") else None
            ask = D(book["ask"]) if book.get("ask") else None
            if not bid or not ask or bid <= 0 or ask <= 0 or ask < bid:
                return None
            mid = (bid + ask) / 2
            if mid <= 0:
                return None
            spread_bps = ((ask - bid) / mid) * D("10000")
            if spread_bps > max_spread_bps:
                return None
            now = time.time()
            rec = float(book.get("received_at") or 0.0)
            age_sec = max(0.0, now - rec) if rec > 0 else 60.0
            fresh_bonus = max(0.0, 20.0 - min(age_sec, 20.0))  # 0..20
            has_trade_bonus = 10.0 if book.get("last_trade") else 0.0
            mult_bonus = 5.0 if sym in LOW_LIQ_SYMBOLS else 0.0
            tick = rules.bucket_for(ask).tick
            spread_ticks = int(((ask - bid) / tick).to_integral_value())
            improve_bonus = 150.0 if (spread_ticks >= 2 and spread_bps <= D("5")) else 0.0
            wide_mult = 0.5 if spread_bps > D("15") else 1.0
            activity = maker_activity(book, now)
            if strategy == "maker" and activity["known"]:
                if spread_bps > MAKER_ROTATE_MAX_SPREAD_BPS or activity["tier"] == 0:
                    return None
            # Higher score = tighter spread + #1 priority improvability + fresher/more active book (penalize wide spreads)
            score = (1000.0 / (1.0 + float(spread_bps)) + improve_bonus + fresh_bonus + has_trade_bonus + mult_bonus) * wide_mult
            if strategy == "maker" and activity["known"]:
                score = max(0.01, score + activity["bonus"])
            return {
                "symbol": sym,
                "bid": bid,
                "ask": ask,
                "mid": mid,
                "spread_bps": spread_bps,
                "spread_ticks": spread_ticks,
                "age_sec": age_sec,
                "last_trade": book.get("last_trade"),
                "last_trade_age_sec": activity["age"],
                "recent_trades": int(book.get("recent_trades") or 0),
                "score": score,
            }

        results = await asyncio.gather(*(_inspect(s) for s in tradeable), return_exceptions=True)
        ranked = [r for r in results if isinstance(r, dict)]
        ranked.sort(key=lambda x: (-x["score"], x["spread_bps"], x["symbol"]))
        return ranked[:top_n]

    async def auto_start_rotate(self, usd_per_trade: Decimal, delay_sec: float = 120, top_n: int = 3,
                                max_cycles: int = 0, chat_id: int | None = None, strategy: str | None = None,
                                cycles_done: int = 0, position_qty: Decimal = D(0),
                                buy_price: Decimal | None = None,
                                current_symbol: str | None = None) -> AutoJob:
        top_n = max(2, min(int(top_n), 5))
        if usd_per_trade < D(1):
            raise TradeError("usd_per_trade must be at least $1.")
        if usd_per_trade > self.limits()["max_order"]:
            raise TradeError(f"usd_per_trade {usd(usd_per_trade)} exceeds max order {usd(self.limits()['max_order'])}.")
        if delay_sec < 0:
            raise TradeError("delay must be >= 0")
        strat = (strategy or self.auto_strategy()).strip().lower()
        if strat not in AUTO_STRATEGIES:
            raise TradeError("strategy must be 'maker' or 'taker'")
        if ROTATE_SYMBOL in self.jobs and self.jobs[ROTATE_SYMBOL].task and not self.jobs[ROTATE_SYMBOL].task.done():
            raise TradeError("Auto-Rotate loop is already running.")
        if strat == "maker":
            ranked = await self.scan_top_arena_pairs(top_n=top_n, strategy="maker")
        else:
            ranked = await self.scan_top_arena_pairs(top_n=top_n)
        pairs = [r["symbol"] for r in ranked]
        maker_waiting = False
        if not pairs and strat == "maker" and not (position_qty > 0) and not current_symbol:
            # Keep an active, flat loop waiting if every book is currently stale or wide.
            any_book = await self.scan_top_arena_pairs(top_n=top_n)
            if any_book:
                pairs = [any_book[0]["symbol"]]
                maker_waiting = True
        if not pairs and current_symbol:
            pairs = [current_symbol.upper()]
        if not pairs:
            raise TradeError("No active liquid Arena orderbooks found right now. Try again shortly.")
        cur_sym = current_symbol.upper() if current_symbol else pairs[0]
        self.set_kill_switch(False)
        job = AutoJob(
            ROTATE_SYMBOL, usd_per_trade, float(delay_sec), int(max_cycles), chat_id,
            strategy=strat, cycles_done=int(cycles_done),
            position_qty=D(position_qty), buy_price=D(buy_price) if buy_price is not None else None,
            rotate=True, rotate_top_n=top_n, rotate_pairs=pairs, current_symbol=cur_sym,
            rotate_index=1 if maker_waiting else 0, last_scan_at=0.0 if maker_waiting else time.time(),
        )
        self.jobs[ROTATE_SYMBOL] = job
        self._persist_job(job, active=1)
        job.task = asyncio.create_task(self._auto_loop(job), name="auto-ROTATE")
        return job

    def _auto_ledger(self) -> dict:
        raw = self.store.get_setting("auto_order_ledger")
        if not raw:
            return {}
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise TradeError("Automatic order tracking data is invalid.")
        return data

    def _save_auto_ledger(self, data: dict) -> None:
        self.store.set_setting("auto_order_ledger", json.dumps(data, separators=(",", ":")))

    def _forget_auto_orders(self, job: AutoJob, side: str | None = None, *, unfilled_only: bool = False) -> None:
        if self.is_dry:
            return
        ledger = self._auto_ledger()
        changed = False
        for oid, meta in list(ledger.items()):
            if meta.get("job") != job.symbol or meta.get("queued"):
                continue
            if side and meta.get("side") != side:
                continue
            o = self.store.get_order(oid)
            if o and o.get("status") not in FINAL:
                continue
            if unfilled_only and (not o or D(o.get("filled_qty") or 0) > 0):
                continue
            del ledger[oid]
            changed = True
        if changed:
            self._save_auto_ledger(ledger)

    async def _cancel_confirmed(self, order_id: str) -> dict:
        cur = await self.refresh_live_order(order_id)
        if cur["status"] in FINAL:
            return cur
        error = None
        for _ in range(2):
            try:
                cur = await self.cancel(order_id)
            except TradeError as exc:
                error = exc
                cur = await self.refresh_live_order(order_id)
            if cur["status"] in FINAL:
                return cur
        raise TradeError(f"Could not confirm cancellation of leftover order {order_id}"
                         + (f": {error}" if error else "."))

    async def _recover_auto_orders(self, job: AutoJob) -> None:
        """Cancel leftover automatic orders and attach previously recorded fills before new trading."""
        if self.is_dry:
            return
        ledger = self._auto_ledger()
        candidates: dict[str, dict] = {
            oid: dict(meta) for oid, meta in ledger.items() if meta.get("job") == job.symbol
        }
        other_jobs = [j for j in self.jobs.values() if j is not job and j.task and not j.task.done()]
        persisted = self.store.get_auto_loops(active_only=False)
        # Legacy releases did not keep a ledger; recover only this user's open automatic orders.
        for o in self.store.list_orders_for_sync():
            oid = str(o["id"])
            if oid in ledger or oid in candidates:
                continue
            if o.get("mode") != "live" or o.get("source") != "auto" or o.get("status") in FINAL:
                continue
            symbol = str(o.get("symbol") or "").upper()
            if not job.rotate and symbol != job.symbol:
                continue
            if job.rotate:
                dedicated_running = any(not j.rotate and j.symbol == symbol for j in other_jobs)
                dedicated_saved = any(str(r["symbol"]).upper() == symbol and r.get("active") for r in persisted)
                if dedicated_running or dedicated_saved:
                    continue
            candidates[oid] = {"job": job.symbol, "symbol": symbol, "side": o.get("side"), "legacy": True}

        if not candidates:
            return

        # Persist legacy discoveries before canceling, so a crash cannot lose their fills.
        for oid, meta in candidates.items():
            ledger[oid] = meta
        self._save_auto_ledger(ledger)

        buys: dict[str, list[tuple[Decimal, Decimal]]] = {}
        sells: dict[str, Decimal] = {}
        for oid, meta in candidates.items():
            if meta.get("queued"):
                buys.setdefault(str(meta["symbol"]), []).append((D(meta["qty"]), D(meta["price"])))
                continue
            cur = await self._cancel_confirmed(oid)
            fq = D(cur.get("filled_qty") or 0)
            symbol = str(meta["symbol"]).upper()
            log.info("recovered auto order %s %s %s status=%s filled=%s", oid, meta["side"], symbol,
                     cur["status"], fmt(fq))
            if fq <= 0:
                continue
            if meta["side"] == "buy":
                px = D(cur.get("avg_price") or cur.get("price") or 0)
                buys.setdefault(symbol, []).append((fq, px))
            elif meta["side"] == "sell":
                sells[symbol] = sells.get(symbol, D(0)) + fq

        current = (job.current_symbol or job.symbol) if job.rotate else job.symbol
        positions: dict[str, dict] = {}
        if job.position_qty > 0:
            positions[current] = {"symbol": current, "qty": job.position_qty,
                                  "price": job.buy_price or D(0)}
        for symbol, fills in buys.items():
            qty = sum((f[0] for f in fills), D(0))
            value = sum((f[0] * f[1] for f in fills), D(0))
            if symbol in positions:
                old = positions[symbol]
                total = old["qty"] + qty
                if old["price"] > 0 and total > 0:
                    old["price"] = (old["price"] * old["qty"] + value) / total
                elif qty > 0:
                    old["price"] = value / qty
                old["qty"] = total
            else:
                positions[symbol] = {"symbol": symbol, "qty": qty,
                                     "price": value / qty if qty else D(0)}
        for symbol, sold in sells.items():
            if symbol in positions:
                positions[symbol]["qty"] = max(D(0), positions[symbol]["qty"] - sold)

        remaining = []
        for item in positions.values():
            qty, px = item["qty"], item["price"]
            if qty <= 0:
                continue
            if not job.rotate and item["symbol"] != job.symbol:
                continue
            remaining.append(item)

        ledger = self._auto_ledger()
        for oid in candidates:
            ledger.pop(oid, None)

        job.position_qty = D(0)
        job.buy_price = None
        if remaining:
            first = remaining.pop(0)
            job.current_symbol = first["symbol"] if job.rotate else job.current_symbol
            job.position_qty = first["qty"]
            job.buy_price = first["price"] if first["price"] > 0 else None

        # Additional recovered symbols remain durable and are closed before any new buy.
        for item in remaining:
            key = "recovered-" + uuid.uuid4().hex
            ledger[key] = {"job": job.symbol, "symbol": item["symbol"], "side": "buy",
                           "queued": True, "qty": fmt(item["qty"]), "price": fmt(item["price"])}

        self._persist_job(job, active=1)
        self._save_auto_ledger(ledger)
        details = []
        if job.position_qty > 0:
            details.append(f"{fmt(job.position_qty)} {job.current_symbol or job.symbol}")
        details.extend(f"{fmt(i['qty'])} {i['symbol']}" for i in remaining)
        if details:
            await self.say("[LIVE] ♻️ Recovered leftover automatic orders: " + ", ".join(details)
                           + ". Closing these positions before opening new buys.")

    async def resume_persisted_loops(self) -> dict:
        """Restore persisted auto-loop configs/positions after restart without duplicating orders."""
        rows = self.store.get_auto_loops(active_only=False)
        resumed: list[dict] = []
        blocked: list[dict] = []
        held_alerts: list[dict] = []
        for row in rows:
            sym = str(row["symbol"]).upper()
            pos = D(row.get("position_qty") or 0)
            buy_px = D(row["buy_price"]) if row.get("buy_price") not in (None, "") else None
            if not row.get("active"):
                if pos > 0:
                    held_alerts.append({"symbol": sym, "position_qty": pos, "buy_price": buy_px})
                continue
            if self.kill_switch:
                blocked.append({"symbol": sym, "position_qty": pos, "buy_price": buy_px})
                continue
            if row.get("mode") != self.mode:
                if pos > 0:
                    held_alerts.append({"symbol": sym, "position_qty": pos, "buy_price": buy_px})
                continue
            if sym in self.jobs and self.jobs[sym].task and not self.jobs[sym].task.done():
                continue
            try:
                chat_id = int(row["chat_id"]) if row.get("chat_id") not in (None, "") else None
                rot_n = int(row.get("rotate_top_n") or 0)
                cur_sym = row.get("current_symbol")
                if sym == ROTATE_SYMBOL or rot_n > 0:
                    job = await self.auto_start_rotate(
                        D(row["usd_per_trade"]),
                        float(row["delay_sec"]),
                        top_n=rot_n or 3,
                        max_cycles=int(row.get("max_cycles") or 0),
                        chat_id=chat_id,
                        strategy=row.get("strategy") or self.auto_strategy(),
                        cycles_done=int(row.get("cycles_done") or 0),
                        position_qty=pos,
                        buy_price=buy_px,
                        current_symbol=cur_sym,
                    )
                else:
                    job = await self.auto_start(
                        sym,
                        D(row["usd_per_trade"]),
                        float(row["delay_sec"]),
                        int(row.get("max_cycles") or 0),
                        chat_id=chat_id,
                        strategy=row.get("strategy") or self.auto_strategy(),
                        cycles_done=int(row.get("cycles_done") or 0),
                        position_qty=pos,
                        buy_price=buy_px,
                    )
                resumed.append({"symbol": job.symbol, "strategy": job.strategy,
                                "cycles_done": job.cycles_done, "position_qty": job.position_qty})
            except Exception as exc:  # noqa: BLE001
                log.warning("could not resume persisted auto loop %s: %s", sym, exc)
                if pos > 0:
                    held_alerts.append({"symbol": sym, "position_qty": pos, "buy_price": buy_px, "error": str(exc)})
        return {"resumed": resumed, "blocked_by_kill_switch": blocked, "held_alerts": held_alerts}

    async def _sleep_interruptible(self, job: AutoJob, seconds: float) -> bool:
        """Sleep, returning False if stopped/killed/shutting down."""
        end = time.time() + seconds
        while time.time() < end:
            if job.stop_requested or job.shutdown_requested or self.kill_switch:
                return False
            await asyncio.sleep(min(0.25, max(0.0, end - time.time())))
        return not (job.stop_requested or job.shutdown_requested or self.kill_switch)

    async def _wait_fill(self, job: AutoJob | None, order_id: str, timeout: float) -> dict:
        end = time.time() + timeout
        cur = await self.get_order(order_id)
        while cur and cur["status"] not in FINAL and time.time() < end:
            if self.kill_switch or (job and (job.stop_requested or job.shutdown_requested)):
                break
            await asyncio.sleep(self.poll_interval)
            cur = await self.get_order(order_id)
        return cur

    async def _wait_fill_or_drift(
        self,
        job: AutoJob | None,
        order_id: str,
        symbol: str,
        side: str,
        quoted_px: Decimal,
        timeout: float,
        requote_on_drift: bool = True,
        eff_spread_ticks: int | None = None,
        improved: bool = False,
    partial_grace: float | None = None,
    ) -> tuple[dict, bool]:
        """Wait for a resting maker order to fill, stopping early only if outbid/undercut or spread opens."""
        end = time.time() + max(0.0, timeout)
        step = min(self.poll_interval, 1.0)
        spread_t = self.maker_spread_ticks if eff_spread_ticks is None else max(0, int(eff_spread_ticks))
        cur = await self.get_order(order_id)
        drifted = False
        partial_since: float | None = None
        while cur and cur["status"] not in FINAL and time.time() < end:
            if self.kill_switch or (job and (job.stop_requested or job.shutdown_requested)):
                break
            if partial_grace is not None and side == "buy":
                fq = D(cur.get("filled_qty") or 0)
                if fq >= D("0") and fq > 0 and fq * quoted_px >= D("1.00"):
                    if partial_since is None:
                        partial_since = time.time()
                        log.info("maker buy partial fill %s order=%s filled=%s/%s; moving to sell after %.1fs grace",
                                 symbol, order_id, fmt(fq), fmt(D(cur.get("qty") or 0)), partial_grace)
                    if time.time() - partial_since >= partial_grace:
                        break
            if requote_on_drift:
                try:
                    q = await self.quote(symbol)
                    bid, ask = q.get("bid"), q.get("ask")
                    if spread_t == 0:
                        if side == "buy":
                            if bid is not None and bid > quoted_px:
                                drifted = True
                                break
                            if (not improved and self.maker_improve_ticks > 0
                                    and bid is not None and ask is not None and bid == quoted_px):
                                tick = rules.bucket_for(quoted_px).tick
                                if ask - bid >= tick * 2:
                                    drifted = True
                                    break
                        else:
                            if ask is not None and ask < quoted_px:
                                drifted = True
                                break
                            if (not improved and self.maker_improve_ticks > 0
                                    and bid is not None and ask is not None and ask == quoted_px):
                                tick = rules.bucket_for(quoted_px).tick
                                if ask - bid >= tick * 2:
                                    drifted = True
                                    break
                    else:
                        target_px = rules.maker_price(side, bid, ask, q["mid"], spread_ticks=spread_t)
                        if (side == "buy" and target_px > quoted_px) or (side == "sell" and target_px < quoted_px):
                            drifted = True
                            break
                except Exception:  # noqa: BLE001
                    pass
            await asyncio.sleep(min(step, max(0.05, end - time.time())))
            cur = await self.get_order(order_id)
        return cur, drifted

    def _order_maker_and_points(self, cur: dict, symbol: str, fallback_px: Decimal) -> tuple[Decimal, Decimal, Decimal]:
        """Return (maker_notional, taker_notional, points) accurately for an order dict."""
        fq = D(cur.get("filled_qty") or 0)
        if fq <= 0:
            return D(0), D(0), D(0)
        px = D(cur.get("avg_price") or cur.get("price") or fallback_px)
        notional = fq * px
        m_share = maker_share(cur, notional)
        t_share = max(notional - m_share, D(0))
        if cur.get("points") is not None:
            pts = D(cur["points"])
        else:
            pts = arena_points(symbol, m_share, "maker") + arena_points(symbol, t_share, "taker")
        return m_share, t_share, pts

    def maker_patience(self, side: str = "buy") -> float:
        """Total time an automatic maker order may rest before it is canceled."""
        attempts = max(1, self.maker_max_requotes + (1 if side == "buy" else 0))
        base = max(self.maker_requote_sec, self.maker_requote_sec * attempts)
        # Accelerated engines used by simulations retain their explicitly shortened clock.
        if self.maker_requote_sec < 5.0:
            return base
        fast = self.maker_requote_sec <= 5.0 and self.maker_max_requotes == 6
        regular = is_us_market_hours()
        if side == "buy":
            minimum = (120.0 if regular else 180.0) if fast else (180.0 if regular else 300.0)
        else:
            minimum = (90.0 if regular else 120.0) if fast else (120.0 if regular else 180.0)
        return max(base, minimum)

    async def _auto_buy(self, job: AutoJob) -> tuple[dict | None, str | None]:
        """Place and wait for a cycle buy using the job's strategy ('maker' or 'taker')."""
        sym = job.current_symbol or job.symbol
        buy_requotes = 0
        if job.strategy == "maker":
            attempts = max(1, self.maker_max_requotes + 1)
            patience_sec = self.maker_patience("buy")
            deadline = time.time() + patience_sec
            for attempt in range(attempts):
                if job.stop_requested or job.shutdown_requested or self.kill_switch:
                    return None, "stopped"
                rem_wait = max(0.05, deadline - time.time())
                job.state = f"maker buying ({attempt + 1}/{attempts})"
                buy = await self.place(sym, "buy", "limit", usd_amount=job.usd_per_trade, source="auto", post_only=True)
                if buy.get("inventory_skew") is not None:
                    job.last_skew = buy["inventory_skew"]
                cur, drifted = await self._wait_fill_or_drift(
                    job,
                    buy["id"],
                    sym,
                    "buy",
                    buy["price"],
                    rem_wait,
                    requote_on_drift=(attempt + 1 < attempts),
                    eff_spread_ticks=buy.get("maker_eff_spread_ticks"),
                    improved=bool(buy.get("maker_improved")),
                    partial_grace=min(10.0, max(0.0, self.maker_requote_sec)) if self.maker_requote_sec >= 5.0 else None,
                )
                if job.shutdown_requested or self.kill_switch:
                    if cur and cur["status"] not in FINAL:
                        try:
                            cur = await self.cancel(buy["id"])
                        except TradeError:
                            pass
                    if cur and cur["filled_qty"] > 0:
                        cur["requotes"] = buy_requotes
                        return cur, None
                    return None, "shutdown" if job.shutdown_requested else "kill switch"
                if cur["status"] != "complete":
                    if cur["status"] not in FINAL:
                        try:
                            cur = await self.cancel(buy["id"])
                        except TradeError as exc:
                            log.warning("cancel maker buy failed: %s", exc)
                            cur = await self.get_order(buy["id"]) or cur
                if cur is None or cur["status"] not in FINAL:
                    cur = await self._cancel_confirmed(buy["id"]) if not self.is_dry else cur
                if cur is None or cur["status"] not in FINAL:
                    raise TradeError(f"Cancellation of {sym} maker buy {buy['id']} is not confirmed. "
                                     "Stopped before placing another order; check /orders.")
                log.info("maker buy ended %s order=%s price=%s filled=%s/%s status=%s reason=%s",
                         sym, buy["id"], fmt(buy["price"]), fmt(cur["filled_qty"]), fmt(D(buy["qty"])),
                         cur["status"],
                         "filled" if cur["status"] == "complete" else
                         ("stopped" if job.stop_requested else
                          ("partial fill" if cur["filled_qty"] > 0 else
                           ("outbid" if drifted else "patience timeout"))))
                if cur["filled_qty"] > 0:
                    cur["requotes"] = buy_requotes
                    return cur, None
                if job.stop_requested:
                    return None, "stopped"
                if not drifted or time.time() >= deadline:
                    # Patience window elapsed while holding queue priority without being outbid
                    break
                buy_requotes += 1
                try:
                    self.store.update_order(buy["id"], requote_count=1)
                except Exception:  # noqa: BLE001
                    pass
                if attempt + 1 < attempts:
                    job.state = "requoting maker buy"
                    if not await self._sleep_interruptible(job, 0.2):
                        return None, "stopped"
            if not self.maker_fallback_taker:
                return None, "unfilled"
            # Optional taker fallback if explicitly enabled
            job.state = "buying (taker fallback)"
        else:
            job.state = "buying"

        buy = await self.place(sym, "buy", "limit", usd_amount=job.usd_per_trade, source="auto", post_only=False)
        job.state = "waiting buy fill"
        cur = await self._wait_fill(job, buy["id"], self.fill_timeout)
        if job.shutdown_requested or self.kill_switch:
            if cur and cur["status"] not in FINAL:
                try:
                    cur = await self.cancel(buy["id"])
                except TradeError:
                    pass
            if cur and cur["filled_qty"] > 0:
                return cur, None
            return None, "shutdown" if job.shutdown_requested else "kill switch"
        if cur["status"] != "complete":
            if cur["status"] not in FINAL:
                try:
                    cur = await self.cancel(buy["id"])
                except TradeError as exc:
                    log.warning("cancel after timeout failed: %s", exc)
                    cur = await self.get_order(buy["id"])
            if cur["filled_qty"] <= 0:
                return None, "stopped" if job.stop_requested else "unfilled"
        return cur, None

    async def _auto_loop(self, job: AutoJob) -> None:
        token = _AUTO_JOB.set(job)
        try:
            await self._run_auto_loop(job)
        finally:
            _AUTO_JOB.reset(token)

    async def _run_auto_loop(self, job: AutoJob) -> None:
        sym = job.current_symbol or job.symbol
        tag = "[DRY] " if self.is_dry else "[LIVE] "
        reason = "stopped"
        alert_kind: str | None = None
        consecutive_api_errors = 0
        recovery_failed = False
        try:
            if not self.is_dry:
                try:
                    await self._recover_auto_orders(job)
                except Exception:
                    recovery_failed = True
                    raise
            while not job.stop_requested and not job.shutdown_requested and not self.kill_switch:
                if not self.is_dry and job.position_qty <= 0:
                    ledger = self._auto_ledger()
                    queued = [(k, v) for k, v in ledger.items()
                              if v.get("job") == job.symbol and v.get("queued")]
                    if queued:
                        key, item = queued.pop(0)
                        job.current_symbol = item["symbol"] if job.rotate else job.current_symbol
                        job.position_qty = D(item["qty"])
                        job.buy_price = D(item["price"]) or None
                        self._persist_job(job, active=1)
                        del ledger[key]
                        self._save_auto_ledger(ledger)
                if job.max_cycles and job.cycles_done >= job.max_cycles and job.position_qty <= 0:
                    reason = f"completed {job.cycles_done} cycles"
                    break

                # Recovery path: if resumed with a held position from before restart, close it first without buying again.
                if job.position_qty > 0:
                    sym = job.current_symbol or job.symbol
                    filled = job.position_qty
                    buy_px = job.buy_price or await self.live_price(sym)
                    buy_id = None
                    buy_liq = "maker" if job.strategy == "maker" else "taker"
                    buy_pts = D(0)
                    job.state = "closing resumed position"
                    scur, sell_err = await self._auto_sell(job, filled, buy_px)
                    if scur is None:
                        if job.shutdown_requested:
                            reason = "shutdown"
                            break
                        self.store.insert_cycle(mode=self.mode, symbol=sym, buy_order_id=buy_id, qty=fmt(filled),
                                                buy_price=fmt(buy_px), status="sell_failed")
                        reason = f"sell failed: {sell_err}"
                        alert_kind = "sell_failed"
                        hold_note = (f"You still hold about {fmt(job.position_qty)} {sym}. Check /positions."
                                     if job.position_qty > 0 else f"Available {sym} balance is 0 (already closed or dust).")
                        await self.say(f"{tag}⚠️ {sym} auto stopped: resumed position sell failed ({sell_err}). {hold_note}")
                        break
                    sell_px = scur["avg_price"] or scur["price"] or await self.live_price(sym)
                    sold = scur["filled_qty"]
                    pnl = (sell_px - buy_px) * min(sold, filled)
                    pts = buy_pts + D(scur.get("points") or 0)
                    job.cycles_done += 1
                    job.buy_price = None
                    self._persist_job(job, active=1)
                    self._forget_auto_orders(job, "sell")
                    self.store.insert_cycle(mode=self.mode, symbol=sym, buy_order_id=buy_id, sell_order_id=scur["id"],
                                            qty=fmt(filled), buy_price=fmt(buy_px), sell_price=fmt(sell_px), pnl=fmt(pnl),
                                            points=fmt(pts), status="done")
                    await self.say(
                        f"{tag}🔁 {sym} resumed position closed (cycle #{job.cycles_done})\n"
                        f"Sell {fmt(sold)} @ {fmt(sell_px)} ({scur['liquidity']})\n"
                        f"PnL {usd(pnl)} · est. Arena pts {pts:,.1f}")
                    if job.position_qty > 0:
                        reason = f"sell only partly filled, {fmt(job.position_qty)} {sym} still held"
                        alert_kind = "partial_sell"
                        await self.say(f"{tag}⚠️ {sym} auto stopped: {reason}. Check /positions.")
                        break
                    continue

                # 0. Multi-pair auto-rotation: refresh ranked pairs periodically and pick next pair
                if job.rotate and job.strategy == "maker":
                    job.state = "scanning pairs"
                    try:
                        ranked = await self.scan_top_arena_pairs(top_n=job.rotate_top_n or 3, strategy="maker")
                        consecutive_api_errors = 0
                    except TMError as exc:
                        consecutive_api_errors += 1
                        if consecutive_api_errors >= MAX_CONSECUTIVE_API_ERRORS:
                            reason = f"repeated API errors ({exc})"
                            alert_kind = "api_error"
                            break
                        if not await self._sleep_interruptible(job, 2):
                            break
                        continue
                    if not ranked:
                        job.state = "waiting for active maker market"
                        if time.time() - job.last_wait_notice >= 600:
                            job.last_wait_notice = time.time()
                            await self.say(f"{tag}⏳ Maker rotation is waiting: no pair currently has both recent trades "
                                           "and a spread of 10 bps or less. No order placed; scanning continues.")
                        log.info("maker rotation waiting: no eligible pairs")
                        if not await self._sleep_interruptible(job, 20):
                            break
                        continue
                    # Prefer the strongest market; move between close alternatives after an unfilled attempt.
                    def rotation_score(r: dict) -> float:
                        misses = job.unfilled_pairs.get(r["symbol"], 0)
                        return float(r["score"]) - min(900, misses * 300)

                    ranked = sorted(ranked, key=lambda r: -rotation_score(r))
                    job.rotate_pairs = [r["symbol"] for r in ranked]
                    job.last_scan_at = time.time()
                    # Start with the initially selected symbol if it is still eligible
                    chosen = ranked[0]
                    if job.rotate_index == 0 and job.current_symbol in job.rotate_pairs:
                        first = next(r for r in ranked if r["symbol"] == job.current_symbol)
                        if rotation_score(first) >= rotation_score(chosen) - 150:
                            chosen = first
                    sym = chosen["symbol"]
                    job.current_symbol = sym
                    job.rotate_index += 1
                    age = chosen.get("last_trade_age_sec")
                    log.info("maker rotation selected %s spread_bps=%.2f score=%.1f last_trade_age=%s recent_trades=%s candidates=%s",
                             sym, float(chosen["spread_bps"]), rotation_score(chosen),
                             f"{age:.0f}s" if age is not None else "unknown", chosen.get("recent_trades", 0),
                             ",".join(job.rotate_pairs))
                    self._persist_job(job, active=1)
                elif job.rotate:
                    need_scan = (
                        not job.rotate_pairs
                        or (job.rotate_index > 0 and job.rotate_index % max(1, len(job.rotate_pairs)) == 0)
                        or (time.time() - job.last_scan_at >= 180.0)
                    )
                    if need_scan:
                        job.state = "scanning pairs"
                        try:
                            ranked = await self.scan_top_arena_pairs(top_n=job.rotate_top_n or 3)
                            if ranked:
                                job.rotate_pairs = [r["symbol"] for r in ranked]
                                job.last_scan_at = time.time()
                        except TMError as exc:
                            consecutive_api_errors += 1
                            if consecutive_api_errors >= MAX_CONSECUTIVE_API_ERRORS:
                                reason = f"repeated API errors ({consecutive_api_errors}x): {exc}"
                                alert_kind = "api_error"
                                break
                    if not job.rotate_pairs:
                        reason = "no active liquid Arena pairs available"
                        alert_kind = "untradeable"
                        break
                    sym = job.rotate_pairs[job.rotate_index % len(job.rotate_pairs)]
                    job.current_symbol = sym
                    job.rotate_index += 1
                    self._persist_job(job, active=1)

                # 1. checks
                job.state = f"checking {sym}" if job.rotate else "checking"
                try:
                    asset = await self.arena_asset(sym)
                except TMError as exc:
                    consecutive_api_errors += 1
                    if consecutive_api_errors >= MAX_CONSECUTIVE_API_ERRORS:
                        reason = f"repeated API errors ({consecutive_api_errors}x): {exc}"
                        alert_kind = "api_error"
                        break
                    if not await self._sleep_interruptible(job, 2):
                        break
                    continue
                if not asset.get("tradeable", False):
                    if job.rotate and len(job.rotate_pairs) > 1:
                        job.rotate_pairs = [p for p in job.rotate_pairs if p != sym]
                        continue
                    reason = f"{sym} is not tradeable"
                    alert_kind = "untradeable"
                    await self.say(f"{tag}🤖 {sym} auto stopped: asset is not tradeable right now.")
                    break
                try:
                    await self.check_safety(job.usd_per_trade, sym, "auto")
                except TradeError as exc:
                    reason = str(exc)
                    alert_kind = "limit"
                    await self.say(f"{tag}🤖 {sym} auto stopped: {exc}")
                    break

                # 2. buy (maker-first passive bid or taker crossing limit)
                try:
                    cur, buy_status = await self._auto_buy(job)
                    consecutive_api_errors = 0
                except TMError as exc:
                    consecutive_api_errors += 1
                    if consecutive_api_errors >= MAX_CONSECUTIVE_API_ERRORS:
                        reason = f"repeated API errors ({consecutive_api_errors}x): {exc}"
                        alert_kind = "api_error"
                        break
                    if not await self._sleep_interruptible(job, 2):
                        break
                    continue
                except TradeError as exc:
                    reason = str(exc)
                    alert_kind = "buy_failed"
                    await self.say(f"{tag}🤖 {sym} auto stopped: buy failed: {exc}")
                    break

                if cur is None:
                    self._forget_auto_orders(job, "buy", unfilled_only=True)
                    if buy_status == "unfilled":
                        if job.rotate and job.strategy == "maker":
                            job.unfilled_pairs[sym] = min(3, job.unfilled_pairs.get(sym, 0) + 1)
                            job.last_unfilled_symbol = sym
                            for other in list(job.unfilled_pairs):
                                if other != sym:
                                    job.unfilled_pairs[other] = max(0, job.unfilled_pairs[other] - 1)
                        if job.stop_requested or job.shutdown_requested or self.kill_switch:
                            break
                        job.state = "requoting"
                        hint = ""
                        if job.strategy == "maker":
                            try:
                                q_now = await self.quote(sym)
                                b_now, a_now, m_now = q_now.get("bid"), q_now.get("ask"), q_now.get("mid")
                                notes_parts = []
                                if b_now and a_now and m_now and m_now > 0:
                                    sp_bps = ((a_now - b_now) / m_now) * D("10000")
                                    if sp_bps > D("10"):
                                        notes_parts.append(f"wide spread {sp_bps:.1f} bps — check /markets for recently traded pairs with tight spreads")
                                if not is_us_market_hours():
                                    notes_parts.append("US equities after-hours (slower maker flow)")
                                if notes_parts:
                                    hint = " (" + "; ".join(notes_parts) + ")"
                            except Exception:  # noqa: BLE001
                                pass
                        await self.say(f"{tag}🤖 {sym}: {job.strategy} buy did not fill, canceled cleanly. Re-quoting.{hint}")
                        if not await self._sleep_interruptible(job, 2):
                            break
                        continue
                    if buy_status == "shutdown":
                        reason = "shutdown"
                    break

                filled = cur["filled_qty"]
                buy_px = cur["avg_price"] or cur["price"]
                buy_m, buy_t, buy_pts = self._order_maker_and_points(cur, sym, buy_px)
                buy_liq = cur.get("liquidity") or ("maker" if buy_t == 0 and buy_m > 0 else "taker")
                job.position_qty = filled
                job.buy_price = buy_px
                self._persist_job(job, active=1)
                self._forget_auto_orders(job, "buy")

                if job.shutdown_requested:
                    reason = "shutdown"
                    break

                sell_desc = "maker ask" if job.strategy == "maker" else "live bid"
                await self.say(f"{tag}✅ {sym}: bought {fmt(filled)} @ {fmt(buy_px)} ({buy_liq}). "
                               f"Selling in {int(job.delay_sec)}s at the {sell_desc}.")

                # 3. wait delay
                job.state = f"holding ({int(job.delay_sec)}s)"
                interrupted = not await self._sleep_interruptible(job, job.delay_sec)
                if job.shutdown_requested:
                    reason = "shutdown"
                    break

                # 4. sell the filled qty (maker-first passive ask with BBO requote, then live bid -> market fallback)
                job.state = "selling"
                scur, sell_err = await self._auto_sell(job, filled, buy_px)
                if scur is None:
                    if job.shutdown_requested:
                        reason = "shutdown"
                        break
                    self.store.insert_cycle(mode=self.mode, symbol=sym, buy_order_id=cur["id"], qty=fmt(filled),
                                            buy_price=fmt(buy_px), status="sell_failed")
                    reason = f"sell failed: {sell_err}"
                    alert_kind = "sell_failed"
                    hold_note = (f"You still hold about {fmt(job.position_qty)} {sym}. Check /positions."
                                 if job.position_qty > 0 else f"Available {sym} balance is 0 (already closed or dust).")
                    await self.say(f"{tag}⚠️ {sym} auto stopped: sell failed ({sell_err}). {hold_note}")
                    break
                sell_px = scur["avg_price"] or scur["price"] or await self.live_price(sym)
                sold = scur["filled_qty"]
                sell_liq = scur.get("liquidity") or "taker"
                sell_pts = D(scur.get("points") or 0)
                pnl = (sell_px - buy_px) * min(sold, filled)
                pts = buy_pts + sell_pts
                job.cycles_done += 1
                if job.position_qty == 0:
                    job.buy_price = None
                self._persist_job(job, active=1)
                self._forget_auto_orders(job, "sell")
                cyc_spread_bps = (((sell_px - buy_px) / buy_px) * D("10000")).quantize(D("0.01")) if buy_px > 0 else D(0)
                cyc_requotes = int(cur.get("requotes") or 0) + int(scur.get("requotes") or 0)
                self.store.insert_cycle(mode=self.mode, symbol=sym, buy_order_id=cur["id"], sell_order_id=scur["id"],
                                        qty=fmt(filled), buy_price=fmt(buy_px), sell_price=fmt(sell_px), pnl=fmt(pnl),
                                        points=fmt(pts), status="done", spread_bps=fmt(cyc_spread_bps),
                                        requote_count=cyc_requotes)
                await self.say(
                    f"{tag}🔁 {sym} cycle #{job.cycles_done} done ({job.strategy})\n"
                    f"Buy {fmt(filled)} @ {fmt(buy_px)} ({buy_liq})\n"
                    f"Sell {fmt(sold)} @ {fmt(sell_px)} ({sell_liq} · {scur['type']})\n"
                    f"PnL {usd(pnl)} · est. Arena pts {pts:,.1f}"
                    + ("\n(closed out after stop)" if interrupted else ""))
                if job.position_qty > 0:
                    reason = f"sell only partly filled, {fmt(job.position_qty)} {sym} still held"
                    alert_kind = "partial_sell"
                    await self.say(f"{tag}⚠️ {sym} auto stopped: {reason}. Check /positions.")
                    break
                if interrupted:
                    break
        except asyncio.CancelledError:
            reason = "shutdown" if job.shutdown_requested else "cancelled"
            raise
        except Exception as exc:  # noqa: BLE001
            job.last_error = str(exc)
            reason = f"error: {exc}"
            alert_kind = "error"
            log.exception("auto loop error")
            await self.say(f"{tag}⚠️ {sym} auto stopped on error: {exc}")
        finally:
            job.state = "stopped"
            if recovery_failed:
                # Retain the loop for the next restart; do not open new positions.
                self._persist_job(job, active=1)
            elif job.shutdown_requested:
                reason = "shutdown"
                # Keep active=1 in SQLite so the next startup cleanly resumes this loop / held position.
                self._persist_job(job, active=1)
            else:
                if self.kill_switch:
                    reason = "kill switch"
                elif job.stop_requested and reason == "stopped":
                    reason = "stopped by user"
                self._clear_job_state(job)
            job.stop_reason = reason
            if self.jobs.get(job.symbol) is job:
                self.jobs.pop(job.symbol, None)
            if alert_kind and not job.shutdown_requested and not job.stop_requested and not self.kill_switch:
                await self._emit_loop_alert(alert_kind, sym, reason)

    async def _auto_sell(self, job: AutoJob, qty: Decimal, buy_px: Decimal) -> tuple[dict | None, str | None]:
        """Close the loop's position.

        In maker-first mode (when not stopping/killing), rests passive limit sells at maker ask
        with BBO-aware requoting, then falls back to live bid limit -> market sell so no position
        is ever stranded. Accurately tracks maker vs taker notional and Arena points.
        """
        sym = job.current_symbol or job.symbol
        err: str | None = None
        remaining = qty
        filled_total = D(0)
        proceeds = D(0)
        maker_notional = D(0)
        taker_notional = D(0)
        sell_points = D(0)
        kinds: set[str] = set()
        last_id = None
        sell_requotes = 0

        def dust(x: Decimal) -> bool:
            return x <= 0 or x * buy_px < D("1.00") or rules.round_qty(x, buy_px, "floor") <= 0

        async def sell_qty() -> tuple[Decimal, Decimal | None]:
            try:
                avail = await self.available(sym, "sell")
            except Exception:  # noqa: BLE001
                return remaining, None
            if avail <= 0 or dust(avail):
                return D(0), max(avail, D(0))
            if avail < remaining:
                return avail, avail
            return remaining, avail

        def take(cur: dict | None, kind: str) -> None:
            nonlocal filled_total, proceeds, remaining, last_id, maker_notional, taker_notional, sell_points
            if cur and cur["filled_qty"] > 0:
                fq = D(cur["filled_qty"])
                px = D(cur["avg_price"] or cur["price"] or buy_px)
                filled_total += fq
                proceeds += fq * px
                m_n, t_n, pts = self._order_maker_and_points(cur, sym, buy_px)
                maker_notional += m_n
                taker_notional += t_n
                sell_points += pts
                remaining = max(remaining - fq, D(0))
                kinds.add(kind)
                last_id = cur["id"]

        settle_checked = False
        reconciled_empty = False

        async def _next_sell_qty() -> Decimal | None:
            nonlocal settle_checked, reconciled_empty, remaining, err
            q, avail_seen = await sell_qty()
            if q <= 0:
                if filled_total > 0:
                    remaining = D(0)
                    return None
                if not settle_checked and not job.shutdown_requested:
                    settle_checked = True
                    await asyncio.sleep(1.5)
                    q, avail_seen = await sell_qty()
                if q <= 0:
                    reconciled_empty = True
                    err = f"no available {sym} balance to sell (available {fmt(avail_seen or D(0))})"
                    log.warning("auto sell %s aborted: %s", sym, err)
                    return None
            return q

        # Phase 1: Maker-First passive sell — preserves queue priority, requotes immediately on undercut
        if job.strategy == "maker" and not job.stop_requested and not self.kill_switch:
            maker_attempts = max(1, self.maker_max_requotes + 1)
            maker_patience = self.maker_patience("sell")
            maker_deadline = time.time() + maker_patience
            for m_attempt in range(maker_attempts):
                if dust(remaining) or job.shutdown_requested or job.stop_requested or self.kill_switch:
                    break
                rem_wait = max(0.05, maker_deadline - time.time())
                q = await _next_sell_qty()
                if q is None:
                    break
                try:
                    sell = await self.place(sym, "sell", "limit", qty=q, source="auto", closing=True, post_only=True)
                    if sell.get("inventory_skew") is not None:
                        job.last_skew = sell["inventory_skew"]
                except TradeError as exc:
                    err = str(exc)
                    log.warning("auto sell limit(maker=True) %s failed: %s", sym, err)
                    if "Insufficient " in err:
                        _, avail_now = await sell_qty()
                        if avail_now is not None and (avail_now <= 0 or dust(avail_now)):
                            if filled_total > 0:
                                remaining = D(0)
                            else:
                                reconciled_empty = True
                            break
                    await asyncio.sleep(1)
                    continue
                cur, drifted = await self._wait_fill_or_drift(
                    job,
                    sell["id"],
                    sym,
                    "sell",
                    sell["price"],
                    rem_wait,
                    requote_on_drift=(m_attempt + 1 < maker_attempts),
                    eff_spread_ticks=sell.get("maker_eff_spread_ticks"),
                    improved=bool(sell.get("maker_improved")),
                )
                if cur and cur["status"] not in FINAL:
                    try:
                        cur = await self.cancel(sell["id"])
                    except TradeError as exc:
                        log.warning("cancel unfilled auto sell failed: %s", exc)
                        cur = await self.get_order(sell["id"]) or cur
                if cur and cur["status"] in ("failed", "canceled") and cur["filled_qty"] <= 0:
                    err = err or f"limit sell {cur['status']}"
                if not self.is_dry and (cur is None or cur["status"] not in FINAL):
                    cur = await self._cancel_confirmed(sell["id"])
                take(cur, "maker limit")
                if dust(remaining):
                    break
                if drifted and m_attempt + 1 < maker_attempts and time.time() < maker_deadline:
                    sell_requotes += 1
                    try:
                        self.store.update_order(sell["id"], requote_count=1)
                    except Exception:  # noqa: BLE001
                        pass
                    if not await self._sleep_interruptible(job, 0.2):
                        break
                    continue
                # Patience window expired while holding top-of-book without being undercut
                break

        # Phase 2: Safety closeout fallback (live bid limit -> market) so no filled buy is ever stranded
        fallback_plan = [("limit", False), ("limit", False), ("limit", False), ("market", False), ("market", False)]
        for kind, is_maker in fallback_plan:
            if dust(remaining) or job.shutdown_requested or reconciled_empty:
                break
            q = await _next_sell_qty()
            if q is None:
                break
            try:
                sell = await self.place(sym, "sell", kind, qty=q, source="auto", closing=True, post_only=False)
                if sell.get("inventory_skew") is not None:
                    job.last_skew = sell["inventory_skew"]
            except TradeError as exc:
                err = str(exc)
                log.warning("auto sell %s(maker=False) %s failed: %s", kind, sym, err)
                if "Insufficient " in err:
                    _, avail_now = await sell_qty()
                    if avail_now is not None and (avail_now <= 0 or dust(avail_now)):
                        if filled_total > 0:
                            remaining = D(0)
                        else:
                            reconciled_empty = True
                        break
                await asyncio.sleep(2)
                continue
            cur = await self._wait_fill(None, sell["id"], self.fill_timeout if kind == "limit" else max(self.fill_timeout, 30))
            if cur and cur["status"] not in FINAL:
                try:
                    cur = await self.cancel(sell["id"])
                except TradeError as exc:
                    log.warning("cancel unfilled auto sell failed: %s", exc)
                    cur = await self.get_order(sell["id"]) or cur
            if cur and cur["status"] in ("failed", "canceled") and cur["filled_qty"] <= 0:
                err = err or f"{kind} sell {cur['status']}"
            if not self.is_dry and (cur is None or cur["status"] not in FINAL) and not job.shutdown_requested:
                cur = await self._cancel_confirmed(sell["id"])
            take(cur, kind)
        if filled_total <= 0:
            job.position_qty = D(0) if reconciled_empty else qty
            return None, err or "sell order did not fill"
        job.position_qty = D(0) if dust(remaining) else remaining
        liq = "maker" if taker_notional == 0 and maker_notional > 0 else ("taker" if maker_notional == 0 else "mixed")
        if kinds == {"maker limit"}:
            order_desc = "maker limit"
        elif kinds == {"limit"}:
            order_desc = "limit"
        elif kinds == {"market"}:
            order_desc = "market"
        else:
            order_desc = "+".join(sorted(kinds))
        return {"id": last_id, "filled_qty": filled_total, "avg_price": proceeds / filled_total,
                "price": None, "liquidity": liq, "maker_notional": maker_notional,
                "points": sell_points, "type": order_desc, "requotes": sell_requotes}, None

    async def auto_stop(self, symbol: str | None = None) -> list[str]:
        targets = list(self.jobs) if not symbol or symbol.lower() == "all" else [symbol.upper().lstrip("$")]
        stopped = []
        tasks = []
        for s in targets:
            job = self.jobs.get(s)
            if job:
                job.stop_requested = True
                stopped.append(s)
                if job.task:
                    tasks.append(job.task)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        return stopped

    async def shutdown(self, timeout: float = 10.0) -> dict:
        """Graceful process shutdown: stop active loops preserving state, cancel open resting orders."""
        jobs = list(self.jobs.values())
        for j in jobs:
            j.shutdown_requested = True
            self._persist_job(j, active=1)
        tasks = [j.task for j in jobs if j.task]
        if tasks:
            try:
                await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=timeout)
            except asyncio.TimeoutError:
                for t in tasks:
                    t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        for j in jobs:
            self._persist_job(j, active=1)
        try:
            canceled = await self.cancel_all()
        except TradeError as exc:
            log.warning("shutdown cancel_all failed: %s", exc)
            canceled = f"error: {exc}"
        return {"loops": [j.symbol for j in jobs], "canceled": canceled,
                "held": {j.symbol: fmt(j.position_qty) for j in jobs if j.position_qty > 0}}

    async def emergency_stop(self) -> dict:
        self.set_kill_switch(True)
        jobs = list(self.jobs.values())
        for j in jobs:
            j.stop_requested = True
        try:
            canceled = await self.cancel_all()
        except TradeError as exc:
            canceled = f"error: {exc}"
        tasks = [j.task for j in jobs if j.task]
        if tasks:
            try:
                await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=90)
            except asyncio.TimeoutError:
                for t in tasks:
                    t.cancel()
        try:
            await self.cancel_all()
        except TradeError:
            pass
        return {"loops": [j.symbol for j in jobs], "canceled": canceled,
                "held": {j.symbol: fmt(j.position_qty) for j in jobs if j.position_qty > 0}}

    def auto_status(self) -> list[dict]:
        skew_on = self.inventory_skew_enabled()
        return [{"symbol": j.symbol, "usd": j.usd_per_trade, "delay": j.delay_sec, "max_cycles": j.max_cycles,
                 "done": j.cycles_done, "state": j.state, "held": j.position_qty, "strategy": j.strategy,
                 "rotate": j.rotate, "rotate_top_n": j.rotate_top_n,
                 "current_symbol": j.current_symbol, "rotate_pairs": list(j.rotate_pairs),
                 "skew_enabled": skew_on, "last_skew": j.last_skew}
                for j in self.jobs.values()]
