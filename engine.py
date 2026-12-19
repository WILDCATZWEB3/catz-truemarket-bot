"""Trading engine: manual orders, dry-run simulation, safety caps, and the automated buy/sell loop."""
from __future__ import annotations

import asyncio
import logging
import os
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

DEFAULT_LIMITS = {"max_order": D("50"), "max_vol": D("5000"), "max_loss": D("50")}
FINAL = {"complete", "canceled", "failed"}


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


def arena_points(symbol: str, notional: Decimal, liquidity: str) -> Decimal:
    base = D(3) if liquidity == "maker" else D(1)
    mult = D(10) if symbol.upper() in LOW_LIQ_SYMBOLS else D(1)
    return D(notional) * base * mult


@dataclass
class AutoJob:
    symbol: str
    usd_per_trade: Decimal
    delay_sec: float
    max_cycles: int
    chat_id: int | None = None
    cycles_done: int = 0
    state: str = "starting"
    stop_requested: bool = False
    last_error: str | None = None
    stop_reason: str | None = None
    started_at: float = field(default_factory=time.time)
    task: asyncio.Task | None = None
    position_qty: Decimal = D(0)  # filled base qty currently held by this loop


class Engine:
    def __init__(self, client: TrueMarketsClient, store: Store, dry_run_default: bool = True,
                 fill_timeout: float = 30.0, poll_interval: float = 2.0):
        self.client = client
        self.store = store
        self.fill_timeout = fill_timeout
        self.poll_interval = poll_interval
        self.notify: Notify | None = None
        self._sync_at = 0.0
        self._sync_ok = False
        self._sync_lock = asyncio.Lock()
        self.jobs: dict[str, AutoJob] = {}
        self.kill_switch = False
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
            out[k] = D(saved) if saved else (D(env) if env else v)
        return out

    def set_limit(self, name: str, value: Decimal) -> None:
        if name not in DEFAULT_LIMITS:
            raise TradeError("limit must be one of max_order, max_vol, max_loss")
        if value <= 0:
            raise TradeError("limit must be positive")
        self.store.set_setting("limit_" + name, str(value))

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

    async def _sync_live_fills_now(self) -> bool:
        try:
            remote = await self.client.list_all_orders(venue="cefi")
        except Exception as exc:  # noqa: BLE001
            log.warning("live fill sync failed: %s", exc)
            return False
        trades_by_order: dict[str, list[dict]] = {}
        seen_trades: set[str] = set()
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
            log.warning("cefi trade report sync failed (liquidity falls back to taker): %s", exc)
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
                self.store.insert_order(id=oid, mode="live",
                                        symbol=str(d.get("asset_symbol") or "?").upper(),
                                        side=d.get("side", "?"), type=d.get("type", "limit"),
                                        price=d.get("price"), qty=str(d.get("qty") or filled),
                                        status=status, source="exchange")
                local = self.store.get_order(oid)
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
                try:
                    last = await self.live_price(o["symbol"])
                except Exception:  # noqa: BLE001
                    continue
                px = D(o["price"])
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
                    source: str = "manual", closing: bool = False) -> dict:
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
        if order_type == "limit":
            if price is None:
                # Default: limit at the current market price on the side that fills now.
                # A buy is priced at the best ask, a sell at the best bid, so the limit
                # crosses the live book instead of resting away from it.
                if side == "buy" and q["ask"]:
                    px = rules.round_price(q["ask"], "sell")
                    price_basis = "best ask"
                elif side == "sell" and q["bid"]:
                    px = rules.round_price(q["bid"], "buy")
                    price_basis = "best bid"
                else:
                    px = rules.round_price(last, "sell" if side == "buy" else "buy")
                    price_basis = "mid" if q["source"] == "book" else "reference price"
            else:
                px = rules.round_price(price, "nearest")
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
        await self.check_safety(notional, symbol, "manual" if closing else source)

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
                "status": o["status"], "liquidity": o["liquidity"], "mode": o["mode"]}

    async def refresh_live_order(self, order_id: str) -> dict:
        try:
            d = await self.client.get_order(order_id)
        except TMError as exc:
            raise TradeError(f"Could not read order {order_id}: {exc}") from exc
        local = self.store.get_order(order_id) or {}
        if not local:
            self.store.insert_order(id=order_id, mode="live", symbol=str(d.get("asset_symbol", "?")).upper(),
                                    side=d.get("side", "?"), type=d.get("type", "limit"), price=d.get("price"),
                                    qty=str(d.get("qty") or 0), status="pending", source="external")
            local = self.store.get_order(order_id)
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
        return self._norm_local(self.store.get_order(order_id))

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
    async def auto_start(self, symbol: str, usd_per_trade: Decimal, delay_sec: float = 120, max_cycles: int = 0,
                         chat_id: int | None = None) -> AutoJob:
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
        if symbol in self.jobs and self.jobs[symbol].task and not self.jobs[symbol].task.done():
            raise TradeError(f"Auto loop for {symbol} is already running.")
        self.kill_switch = False
        job = AutoJob(symbol, usd_per_trade, float(delay_sec), int(max_cycles), chat_id)
        self.jobs[symbol] = job
        job.task = asyncio.create_task(self._auto_loop(job), name=f"auto-{symbol}")
        return job

    async def _sleep_interruptible(self, job: AutoJob, seconds: float) -> bool:
        """Sleep, returning False if stopped/killed."""
        end = time.time() + seconds
        while time.time() < end:
            if job.stop_requested or self.kill_switch:
                return False
            await asyncio.sleep(min(0.25, max(0.0, end - time.time())))
        return not (job.stop_requested or self.kill_switch)

    async def _wait_fill(self, job: AutoJob | None, order_id: str, timeout: float) -> dict:
        end = time.time() + timeout
        cur = await self.get_order(order_id)
        while cur and cur["status"] not in FINAL and time.time() < end:
            if self.kill_switch or (job and job.stop_requested):
                break
            await asyncio.sleep(self.poll_interval)
            cur = await self.get_order(order_id)
        return cur

    async def _auto_loop(self, job: AutoJob) -> None:
        sym = job.symbol
        tag = "[DRY] " if self.is_dry else "[LIVE] "
        reason = "stopped"
        try:
            while not job.stop_requested and not self.kill_switch:
                if job.max_cycles and job.cycles_done >= job.max_cycles:
                    reason = f"completed {job.cycles_done} cycles"
                    break
                # 1. checks
                job.state = "checking"
                asset = await self.arena_asset(sym)
                if not asset.get("tradeable", False):
                    reason = f"{sym} is not tradeable"
                    await self.say(f"{tag}🤖 {sym} auto stopped: asset is not tradeable right now.")
                    break
                try:
                    await self.check_safety(job.usd_per_trade, sym, "auto")
                except TradeError as exc:
                    reason = str(exc)
                    await self.say(f"{tag}🤖 {sym} auto stopped: {exc}")
                    break
                # 2. limit buy at live price
                job.state = "buying"
                try:
                    buy = await self.place(sym, "buy", "limit", usd_amount=job.usd_per_trade, source="auto")
                except TradeError as exc:
                    reason = str(exc)
                    await self.say(f"{tag}🤖 {sym} auto stopped: buy failed: {exc}")
                    break
                # 3. wait for fill
                job.state = "waiting buy fill"
                cur = await self._wait_fill(job, buy["id"], self.fill_timeout)
                if self.kill_switch:
                    if cur["status"] not in FINAL:
                        try:
                            await self.cancel(buy["id"])
                        except TradeError:
                            pass
                    break
                if cur["status"] != "complete":
                    if cur["status"] not in FINAL:
                        try:
                            cur = await self.cancel(buy["id"])
                        except TradeError as exc:
                            log.warning("cancel after timeout failed: %s", exc)
                            cur = await self.get_order(buy["id"])
                    if cur["filled_qty"] <= 0:
                        if job.stop_requested:
                            break
                        job.state = "requoting"
                        await self.say(f"{tag}🤖 {sym}: buy {buy['id']} not filled in {int(self.fill_timeout)}s, canceled. Re-quoting.")
                        if not await self._sleep_interruptible(job, 2):
                            break
                        continue
                filled = cur["filled_qty"]
                buy_px = cur["avg_price"] or cur["price"]
                buy_liq = cur["liquidity"] or "taker"
                job.position_qty = filled
                await self.say(f"{tag}✅ {sym}: bought {fmt(filled)} @ {fmt(buy_px)}. "
                               f"Selling in {int(job.delay_sec)}s at the live bid.")
                # 4. wait delay
                job.state = f"holding ({int(job.delay_sec)}s)"
                interrupted = not await self._sleep_interruptible(job, job.delay_sec)
                # 5. sell the filled qty at the live best bid (limit), falling back to a market sell
                #    (also on stop/kill, to close the loop's own position)
                job.state = "selling"
                scur, sell_err = await self._auto_sell(job, filled, buy_px)
                if scur is None:
                    self.store.insert_cycle(mode=self.mode, symbol=sym, buy_order_id=buy["id"], qty=fmt(filled),
                                            buy_price=fmt(buy_px), status="sell_failed")
                    reason = f"sell failed: {sell_err}"
                    await self.say(f"{tag}⚠️ {sym} auto stopped: sell failed ({sell_err}). You still hold about "
                                   f"{fmt(job.position_qty or filled)} {sym}. Check /positions.")
                    break
                sell_px = scur["avg_price"] or scur["price"] or await self.live_price(sym)
                sold = scur["filled_qty"]
                pnl = (sell_px - buy_px) * min(sold, filled)
                pts = arena_points(sym, filled * buy_px, buy_liq) + arena_points(sym, sold * sell_px, scur["liquidity"] or "taker")
                job.cycles_done += 1
                self.store.insert_cycle(mode=self.mode, symbol=sym, buy_order_id=buy["id"], sell_order_id=scur["id"],
                                        qty=fmt(filled), buy_price=fmt(buy_px), sell_price=fmt(sell_px), pnl=fmt(pnl),
                                        points=fmt(pts), status="done")
                await self.say(
                    f"{tag}🔁 {sym} cycle #{job.cycles_done} done\n"
                    f"Buy {fmt(filled)} @ {fmt(buy_px)} ({buy_liq})\n"
                    f"Sell {fmt(sold)} @ {fmt(sell_px)} ({scur['type']}{' @ live bid' if scur['type'] == 'limit' else ''})\n"
                    f"PnL {usd(pnl)} · est. Arena pts {pts:,.1f}"
                    + ("\n(closed out after stop)" if interrupted else ""))
                if job.position_qty > 0:
                    reason = f"sell only partly filled, {fmt(job.position_qty)} {sym} still held"
                    await self.say(f"{tag}⚠️ {sym} auto stopped: {reason}. Check /positions.")
                    break
                if interrupted:
                    break
        except asyncio.CancelledError:
            reason = "cancelled"
            raise
        except Exception as exc:  # noqa: BLE001
            job.last_error = str(exc)
            reason = f"error: {exc}"
            log.exception("auto loop error")
            await self.say(f"{tag}⚠️ {sym} auto stopped on error: {exc}")
        finally:
            job.state = "stopped"
            if self.kill_switch:
                reason = "kill switch"
            elif job.stop_requested and reason == "stopped":
                reason = "stopped by user"
            job.stop_reason = reason
            if self.jobs.get(sym) is job:
                self.jobs.pop(sym, None)

    async def _auto_sell(self, job: AutoJob, qty: Decimal, buy_px: Decimal) -> tuple[dict | None, str | None]:
        """Close the loop's position with a limit sell at the live best bid (re-quoting if unfilled),
        then a market sell as last resort. Returns (summary with total filled_qty/avg_price, None) or (None, error)."""
        sym = job.symbol
        err: str | None = None
        remaining = qty
        filled_total = D(0)
        proceeds = D(0)
        kinds: set[str] = set()
        last_id = None

        def dust(x: Decimal) -> bool:
            return x <= 0 or x * buy_px < D("1.00") or rules.round_qty(x, buy_px, "floor") <= 0

        async def sell_qty() -> Decimal:
            try:
                avail = await self.available(sym, "sell")
            except Exception:  # noqa: BLE001
                return remaining
            if D(0) < avail < remaining:
                return avail
            return remaining

        def take(cur: dict | None, kind: str) -> None:
            nonlocal filled_total, proceeds, remaining, last_id
            if cur and cur["filled_qty"] > 0:
                filled_total += cur["filled_qty"]
                proceeds += cur["filled_qty"] * (cur["avg_price"] or cur["price"] or buy_px)
                remaining = max(remaining - cur["filled_qty"], D(0))
                kinds.add(kind)
                last_id = cur["id"]

        plan = ["limit", "limit", "limit", "market", "market"]
        for kind in plan:
            if dust(remaining):
                break
            q = await sell_qty()
            try:
                sell = await self.place(sym, "sell", kind, qty=q, source="auto", closing=True)
            except TradeError as exc:
                err = str(exc)
                log.warning("auto sell %s %s failed: %s", kind, sym, err)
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
            take(cur, kind)
        if filled_total <= 0:
            job.position_qty = qty
            return None, err or "sell order did not fill"
        job.position_qty = D(0) if dust(remaining) else remaining
        return {"id": last_id, "filled_qty": filled_total, "avg_price": proceeds / filled_total,
                "price": None, "liquidity": "taker",
                "type": "limit" if kinds == {"limit"} else ("market" if kinds == {"market"} else "limit+market")}, None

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

    async def emergency_stop(self) -> dict:
        self.kill_switch = True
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
        return [{"symbol": j.symbol, "usd": j.usd_per_trade, "delay": j.delay_sec, "max_cycles": j.max_cycles,
                 "done": j.cycles_done, "state": j.state, "held": j.position_qty} for j in self.jobs.values()]

