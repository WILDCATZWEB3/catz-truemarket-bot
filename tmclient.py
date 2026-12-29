"""Async HTTP client for the True Markets Trading API (https://api.truemarkets.co)."""
from __future__ import annotations

import asyncio
import json
import math
from collections import deque
import logging
import time
from decimal import Decimal
from typing import Any

import httpx
import websockets

from tmauth import USER_AGENT, TrueMarketsAuth

BASE_URL = "https://api.truemarkets.co"
CEFI_DIRECT_URL = "https://api.truex.co"

log = logging.getLogger("truemarket.client")

ARENA_SYMBOLS = ["NVDAC", "TSLAC", "AAPLC", "MSFTC", "AMZNC", "GOOGLC", "METAC", "PLTRC", "MSTRC", "MUC",
                 "SNDKC", "SPCXC", "ANTC", "AMDC", "HOODC", "SPY", "QQQ", "MSTR", "TSLA", "NVDA"]
LOW_LIQ_SYMBOLS = {"AAPLC", "MSFTC", "AMZNC", "SNDKC", "ANTC", "AMDC", "HOODC", "SPY", "QQQ", "MSTR", "TSLA", "NVDA"}


class TMError(Exception):
    def __init__(self, message: str, status: int | None = None, code: str | None = None, body: Any = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.body = body


class TrueMarketsClient:
    def __init__(self, auth: TrueMarketsAuth | None = None, base_url: str = BASE_URL,
                 shared_market: TrueMarketsClient | None = None):
        self.base_url = base_url.rstrip("/")
        self.auth = auth
        self.http = httpx.AsyncClient(timeout=20, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        if auth is not None and auth._client is None:
            auth._client = self.http
            auth._owns_client = False
        self._catalog: list[dict] | None = None
        self._catalog_at = 0.0
        self._price_cache: dict[str, tuple[float, dict]] = {}
        # Latest CeFi top-of-book per symbol (e.g. "TSLAC"), from the public BBO stream.
        self._bbo: dict[str, dict] = {}
        self._trade_history: dict[str, deque] = {}
        self._trade_ids: deque = deque(maxlen=2000)
        self._trade_id_set: set[str] = set()
        self._bbo_task: asyncio.Task | None = None
        self._bbo_seen = asyncio.Event()
        self._bbo_connected = False
        self._lock = asyncio.Lock()
        self._shared = shared_market

    async def close(self) -> None:
        if self._bbo_task is not None:
            self._bbo_task.cancel()
            try:
                await self._bbo_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        await self.http.aclose()

    # ---------- live CeFi top of book (public CeFi EBBO websocket) ----------
    def start_bbo_stream(self) -> None:
        if self._shared is not None:
            self._shared.start_bbo_stream()
            return
        if self._bbo_task is None or self._bbo_task.done():
            self._bbo_task = asyncio.create_task(self._bbo_loop(), name="tm-ebbo-stream")

    async def _bbo_loop(self) -> None:
        """Keep best bid/ask for all 20 Arena books in memory via the public CeFi EBBO websocket.

        The websocket sends a full snapshot for every subscribed book right after subscribing
        (about 100 ms), then pushes updates. The older SSE /stream/bbo feed only emitted a few
        CeFi symbols occasionally, so books were usually missing and lookups stalled.
        """
        url = self.base_url.replace("https://", "wss://").replace("http://", "ws://") + "/v1/cefi/market"
        items = [f"{s}-USDC" for s in ARENA_SYMBOLS]
        backoff = 1.0
        while True:
            try:
                async with websockets.connect(url, open_timeout=10, ping_interval=20, ping_timeout=20,
                                              close_timeout=5, max_size=4_000_000) as ws:
                    await ws.send(json.dumps({"type": "SUBSCRIBE_NO_AUTH", "channels": ["EBBO", "TRADE", "HEARTBEAT"],
                                              "item_names": items, "timestamp": str(int(time.time()))}))
                    log.info("CeFi EBBO websocket connected (%d books)", len(items))
                    backoff = 1.0
                    last_msg = time.time()
                    while True:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=15)
                        except asyncio.TimeoutError:
                            if time.time() - last_msg > 45:
                                pong = await ws.ping()
                                await asyncio.wait_for(pong, timeout=10)
                                last_msg = time.time()
                            continue
                        last_msg = time.time()
                        self._ingest_ebbo(raw)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                log.warning("CeFi EBBO websocket disconnected (%s: %s); reconnecting in %.0fs",
                            type(exc).__name__, str(exc)[:120], backoff)
            self._bbo_connected = False
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 15.0)

    def _ingest_ebbo(self, raw) -> None:
        try:
            x = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            return
        if not isinstance(x, dict):
            return
        if x.get("channel") == "WEBSOCKET":
            if x.get("status") == "ERROR":
                log.warning("CeFi EBBO subscription error: %s", str(x.get("message"))[:200])
            return
        if x.get("channel") == "TRADE":
            self._ingest_public_trade(x)
            return
        if x.get("channel") != "EBBO" or x.get("update") not in ("SNAPSHOT", "UPDATE"):
            return
        d = x.get("data") or {}
        sym = str(d.get("symbol", "")).upper().split("-")[0]
        if not sym:
            return

        def dec(v):
            try:
                dd = Decimal(str(v))
                return dd if dd > 0 else None
            except Exception:  # noqa: BLE001
                return None

        info = d.get("info") or {}
        bb = info.get("best_bid") or {}
        ba = info.get("best_ask") or {}
        lt = info.get("last_trade") or {}
        last_at = None
        try:
            raw_ts = float(lt.get("timestamp") or 0)
            if raw_ts > 1e17:
                raw_ts /= 1e9
            elif raw_ts > 1e14:
                raw_ts /= 1e6
            elif raw_ts > 1e11:
                raw_ts /= 1e3
            if math.isfinite(raw_ts) and raw_ts > 0:
                last_at = raw_ts
        except (TypeError, ValueError, OverflowError):
            pass
        hist = self._trade_history.setdefault(sym, deque(maxlen=500))
        now = time.time()
        while hist and now - hist[0][0] > 1800:
            hist.popleft()
        if last_at is not None and now - last_at <= 1800:
            # EBBO can omit intermediate trades; the separate TRADE feed records each match.
            if not any(abs(h[0] - last_at) < 0.000001 for h in hist):
                ebbo_seen = getattr(self, "_ebbo_last", None)
                if ebbo_seen is None:
                    ebbo_seen = self._ebbo_last = {}
                if ebbo_seen.get(sym) != last_at:
                    ebbo_seen[sym] = last_at
                    self._add_trade(sym, last_at, None, dec(lt.get("price")), dec(lt.get("qty") or lt.get("quantity")), "ebbo")

        previous = self._bbo.get(sym) or {}
        previous_at = previous.get("last_trade_at")
        if previous_at and (last_at is None or previous_at > last_at):
            last_at = previous_at
        self._bbo[sym] = {
            "bid": dec(bb.get("price")),
            "ask": dec(ba.get("price")),
            "bid_size": dec(bb.get("quantity") or bb.get("size") or bb.get("qty") or bb.get("amount")),
            "ask_size": dec(ba.get("quantity") or ba.get("size") or ba.get("qty") or ba.get("amount")),
            "last_trade": dec((info.get("last_trade") or {}).get("price")),
            "received_at": time.time(),
            "event_timestamp": info.get("last_update"),
            "activity_known": "last_trade" in info or bool(self._trade_history.get(sym)),
            "last_trade_at": last_at,
        }
        self._bbo_connected = True
        ev, self._bbo_seen = self._bbo_seen, asyncio.Event()
        ev.set()

    def _add_trade(self, sym: str, ts: float, side: str | None, price, qty, source: str) -> None:
        hist = self._trade_history.setdefault(sym, deque(maxlen=500))
        while hist and time.time() - hist[0][0] > 1800:
            hist.popleft()
        entry = (ts, side, price, qty, source)
        hist.append(entry)

    def _ingest_public_trade(self, x: dict) -> None:
        d = x.get("data") or {}
        if not isinstance(d, dict):
            return
        sym = str(d.get("symbol", "")).upper().split("-")[0]
        if not sym or x.get("update") != "UPDATE":
            return
        info = d.get("info") or {}
        try:
            px, qty = Decimal(str(info.get("price") or 0)), Decimal(str(info.get("qty") or 0))
            if not px.is_finite() or not qty.is_finite() or px <= 0 or qty <= 0:
                return
        except (ArithmeticError, ValueError):
            return
        mid = str(d.get("match_id") or "")
        if mid:
            if mid in self._trade_id_set:
                return
            if len(self._trade_ids) == self._trade_ids.maxlen:
                self._trade_id_set.discard(self._trade_ids[0])
            self._trade_ids.append(mid)
            self._trade_id_set.add(mid)
        now = time.time()
        side = str(d.get("taking_side") or "").upper()
        # Public trade timestamps can be zero; use receipt time in that case.
        hist = self._trade_history.setdefault(sym, deque(maxlen=500))
        for i in range(len(hist) - 1, -1, -1):
            h = hist[i]
            if h[4] == "ebbo" and h[2] == px and (h[3] == qty or h[3] is None) and abs(now - h[0]) <= 5:
                del hist[i]
                break
        self._add_trade(sym, now, side if side in ("BUY", "SELL") else None, px, qty, "trade")
        b = self._bbo.get(sym)
        if b is not None:
            b["last_trade"] = px
            b["last_trade_at"] = now
            b["activity_known"] = True

    def _with_activity(self, sym: str, q: dict) -> dict:
        out = dict(q)
        now = time.time()
        hist = [h for h in self._trade_history.get(sym, ()) if now - h[0] <= 900]
        out["recent_trades"] = len(hist)
        out["recent_sell_usd"] = sum((h[2] * h[3] for h in hist if h[1] == "SELL" and h[2] and h[3]), Decimal(0))
        out["recent_buy_usd"] = sum((h[2] * h[3] for h in hist if h[1] == "BUY" and h[2] and h[3]), Decimal(0))
        return out

    def _ingest_bbo(self, payload: str) -> None:
        """Backwards-compatible ingest for SSE-style BBO payloads."""
        try:
            x = json.loads(payload)
        except json.JSONDecodeError:
            return
        if x.get("source") != "cefi":
            return
        sym = str(x.get("symbol", "")).upper().split("-")[0]
        if not sym:
            return

        def dec(v):
            try:
                d = Decimal(str(v))
                return d if d > 0 else None
            except Exception:  # noqa: BLE001
                return None

        self._bbo[sym] = {"bid": dec(x.get("bid")), "ask": dec(x.get("ask")),
                          "bid_size": dec(x.get("bid_size") or x.get("bid_qty")),
                          "ask_size": dec(x.get("ask_size") or x.get("ask_qty")),
                          "last_trade": dec(x.get("last_trade_price")), "received_at": time.time(),
                          "event_timestamp": x.get("event_timestamp")}
        ev, self._bbo_seen = self._bbo_seen, asyncio.Event()
        ev.set()

    async def book(self, symbol: str, max_age: float = 180, wait: float = 2.0) -> dict | None:
        """Latest CeFi best bid/ask for symbol from memory, or None if unavailable within wait seconds.

        A cached book stays valid while the websocket is connected, even if the book has been
        quiet for a while (quiet books simply send no updates).
        """
        if self._shared is not None:
            return await self._shared.book(symbol, max_age=max_age, wait=wait)
        symbol = symbol.upper()
        self.start_bbo_stream()
        deadline = time.time() + wait
        while True:
            q = self._bbo.get(symbol)
            if q:
                if not (q["bid"] or q["ask"]):
                    return None  # exchange snapshot says the book is empty
                fresh = time.time() - q["received_at"] <= max_age
                if fresh or getattr(self, "_bbo_connected", False):
                    return self._with_activity(symbol, q)
            remaining = deadline - time.time()
            if remaining <= 0:
                return dict(q) if q and (q["bid"] or q["ask"]) else None
            ev = self._bbo_seen
            try:
                await asyncio.wait_for(ev.wait(), timeout=remaining)
            except asyncio.TimeoutError:
                q = self._bbo.get(symbol)
                return dict(q) if q and (q["bid"] or q["ask"]) else None

    @property
    def has_key(self) -> bool:
        return self.auth is not None

    # ---------- low level ----------
    async def _request(self, method: str, path: str, *, auth: bool = False, params: dict | None = None,
                       json_body: dict | None = None, retries: int = 2) -> Any:
        url = self.base_url + path
        headers: dict[str, str] = {}
        attempt = 0
        refreshed = False
        while True:
            attempt += 1
            if auth:
                if self.auth is None:
                    raise TMError("No True Markets API key configured")
                headers["Authorization"] = "Bearer " + await self.auth.access_token()
            try:
                resp = await self.http.request(method, url, params=params, json=json_body, headers=headers)
            except httpx.HTTPError as exc:
                if attempt <= retries:
                    await asyncio.sleep(0.5 * attempt)
                    continue
                raise TMError(f"network error calling {path}: {type(exc).__name__}") from exc
            if resp.status_code == 401 and auth and not refreshed:
                refreshed = True
                headers["Authorization"] = "Bearer " + await self.auth.access_token(force_refresh=True)
                continue
            if resp.status_code == 429 and attempt <= retries + 1:
                wait = float(resp.headers.get("X-RateLimit-Reset", "2") or 2)
                await asyncio.sleep(min(max(wait, 1), 30))
                continue
            if resp.status_code >= 500 and attempt <= retries:
                await asyncio.sleep(0.5 * attempt)
                continue
            if resp.status_code >= 400:
                body = None
                try:
                    body = resp.json()
                except Exception:  # noqa: BLE001
                    body = resp.text[:300]
                msg = body.get("message") if isinstance(body, dict) else str(body)
                code = body.get("code") or body.get("type") if isinstance(body, dict) else None
                raise TMError(f"{method} {path} failed: HTTP {resp.status_code} {msg or ''}".strip(),
                              resp.status_code, code, body)
            if not resp.content:
                return {}
            try:
                return resp.json()
            except json.JSONDecodeError:
                return {}

    # ---------- public market data ----------
    async def assets(self, max_age: float = 60) -> list[dict]:
        if self._shared is not None:
            return await self._shared.assets(max_age=max_age)
        async with self._lock:
            if self._catalog is None or time.time() - self._catalog_at > max_age:
                data = await self._request("GET", "/v1/gateway/assets", params={"asset_class": "stock"})
                self._catalog = data.get("data", []) if isinstance(data, dict) else []
                self._catalog_at = time.time()
            return self._catalog

    async def arena_assets(self, max_age: float = 60) -> dict[str, dict]:
        """symbol -> CeFi catalog entry for the 20 Arena books."""
        out: dict[str, dict] = {}
        for a in await self.assets(max_age):
            sym = str(a.get("symbol", "")).upper()
            if a.get("venue") == "cefi" and sym in ARENA_SYMBOLS:
                out[sym] = a
        return out

    async def price(self, symbol: str, max_age: float = 5) -> dict:
        """Live price info: {'last': Decimal, 'change_24h_pct': Decimal|None}."""
        if self._shared is not None:
            return await self._shared.price(symbol, max_age=max_age)
        symbol = symbol.upper()
        cached = self._price_cache.get(symbol)
        if cached and time.time() - cached[0] < max_age:
            return cached[1]
        data = await self._request("GET", "/v1/defi/market/prices", params={"symbol": symbol})
        candles = {c.get("interval"): c for c in data.get("candles", [])}
        last = None
        for iv in ("30s", "1h", "4h", "24h"):
            if iv in candles and candles[iv].get("closePrice"):
                last = Decimal(str(candles[iv]["closePrice"]))
                break
        if last is None or last <= 0:
            raise TMError(f"no live price for {symbol}")
        change = None
        day = candles.get("24h")
        if day and day.get("openPrice"):
            op = Decimal(str(day["openPrice"]))
            if op > 0:
                change = (last - op) / op * 100
        info = {"last": last, "change_24h_pct": change}
        self._price_cache[symbol] = (time.time(), info)
        return info

    async def availability(self) -> dict:
        if self._shared is not None:
            return await self._shared.availability()
        return await self._request("GET", "/v1/gateway/assets/availability")

    # ---------- authenticated trading ----------
    async def balances(self) -> list[dict]:
        data = await self._request("GET", "/v1/gateway/balances", auth=True)
        return data.get("data", []) if isinstance(data, dict) else []

    # ---------- deposits / funding (read-only) ----------
    async def trading_setup(self) -> dict:
        """GET /v1/account/me/trading: the user's wallets and their Solana/EVM addresses."""
        data = await self._request("GET", "/v1/account/me/trading", auth=True)
        return data if isinstance(data, dict) else {}

    async def transactions(self, limit: int = 50, types: list[str] | None = None) -> list[dict]:
        """GET /v1/gateway/transactions: orders and transfers, newest first.

        The live API accepts one `type` value per request (a repeated or comma-joined list is
        rejected with HTTP 400), and the unfiltered feed is dominated by orders, so callers that
        need transfers should pass types=["transfer"]. Multiple types are fetched one at a time
        and merged newest first.
        """
        if types and len(types) > 1:
            merged: list[dict] = []
            for t in types:
                merged.extend(await self.transactions(limit=limit, types=[t]))
            merged.sort(key=lambda r: str(r.get("created_at") or ""), reverse=True)
            return merged[:limit] if limit else merged
        params: dict = {"limit": limit}
        if types:
            params["type"] = types[0]
        data = await self._request("GET", "/v1/gateway/transactions", auth=True, params=params)
        return data.get("data", []) if isinstance(data, dict) else []

    async def crypto_assets(self, max_age: float = 300) -> list[dict]:
        """Public crypto catalog (stablecoins with their chain and token contract)."""
        now = time.time()
        cached = getattr(self, "_crypto_catalog", None)
        if cached and now - cached[0] < max_age:
            return cached[1]
        data = await self._request("GET", "/v1/gateway/assets", params={"asset_class": "crypto"})
        rows = data.get("data", []) if isinstance(data, dict) else []
        self._crypto_catalog = (now, rows)
        return rows

    async def positions(self) -> Any:
        return await self._request("GET", "/v1/gateway/positions", auth=True)

    async def create_order(self, body: dict) -> dict:
        return await self._request("POST", "/v1/gateway/orders", auth=True, json_body=body)

    async def execute_order(self, order_id: str, signatures: list[str]) -> dict:
        return await self._request("POST", f"/v1/gateway/orders/{order_id}/execute", auth=True,
                                   json_body={"signatures": signatures, "auth_type": "api_key"})

    async def get_order(self, order_id: str) -> dict:
        return await self._request("GET", f"/v1/gateway/orders/{order_id}", auth=True)

    async def list_orders(self, status: str | None = None, venue: str = "cefi", limit: int = 50) -> list[dict]:
        params: dict[str, Any] = {"venue": venue, "limit": limit}
        if status:
            params["status"] = status
        data = await self._request("GET", "/v1/gateway/orders", auth=True, params=params)
        return data.get("data", []) if isinstance(data, dict) else []

    async def list_all_orders(self, venue: str = "cefi", max_pages: int = 50) -> list[dict]:
        """All orders (any status) with execution data, following next_cursor pagination."""
        out: list[dict] = []
        cursor = None
        for _ in range(max_pages):
            params: dict[str, Any] = {"venue": venue, "limit": 100}
            if cursor:
                params["cursor"] = cursor
            data = await self._request("GET", "/v1/gateway/orders", auth=True, params=params)
            if not isinstance(data, dict):
                break
            out.extend(data.get("data") or [])
            cursor = data.get("next_cursor") or (data.get("pagination") or {}).get("next_cursor")
            if not cursor:
                break
        return out

    async def list_orders_filtered(self, statuses: str, venue: str = "cefi", max_pages: int = 10) -> list[dict]:
        """Orders whose status is in `statuses` (comma-separated), following next_cursor pagination."""
        out: list[dict] = []
        cursor = None
        for _ in range(max_pages):
            params: dict[str, Any] = {"venue": venue, "limit": 100, "status": statuses}
            if cursor:
                params["cursor"] = cursor
            data = await self._request("GET", "/v1/gateway/orders", auth=True, params=params)
            if not isinstance(data, dict):
                break
            out.extend(data.get("data") or [])
            cursor = data.get("next_cursor") or (data.get("pagination") or {}).get("next_cursor")
            if not cursor:
                break
        return out

    async def list_cefi_trade_reports(self, max_pages: int = 100, stop=None) -> list[dict]:
        """REPORT_TRADE activity from the CeFi exchange (full history), with liq_flag TAKER/MAKER/SETTER.

        `external_id` on each report is the gateway order id. Needs the same bearer token plus the
        x-truex-auth-timestamp header (Unix seconds).
        """
        if self.auth is None:
            raise TMError("No True Markets API key configured")
        out: list[dict] = []
        skip = 0
        for _ in range(max_pages):
            params = {"size": 100, "skip": skip, "msg_type": "REPORT_TRADE"}
            headers = {"Authorization": "Bearer " + await self.auth.access_token(),
                       "x-truex-auth-timestamp": str(int(time.time()))}
            resp = await self.http.get(CEFI_DIRECT_URL + "/v1/cefi/orders/activity", params=params, headers=headers)
            if resp.status_code == 401:
                headers["Authorization"] = "Bearer " + await self.auth.access_token(force_refresh=True)
                headers["x-truex-auth-timestamp"] = str(int(time.time()))
                resp = await self.http.get(CEFI_DIRECT_URL + "/v1/cefi/orders/activity", params=params, headers=headers)
            if resp.status_code >= 400:
                raise TMError(f"GET /v1/cefi/orders/activity failed: HTTP {resp.status_code}", resp.status_code)
            data = resp.json()
            items = data if isinstance(data, list) else (data.get("data") or [])
            page = [x for x in items if x.get("msg_type", "REPORT_TRADE") == "REPORT_TRADE"]
            out.extend(page)
            if len(items) < 100:
                break
            # Incremental sync: activity is newest first, so stop once a whole page is already known.
            if stop is not None and page and stop(page):
                break
            skip += 100
        return out

    async def cancel_order(self, order_id: str) -> dict:
        return await self._request("POST", f"/v1/gateway/orders/{order_id}/cancel", auth=True, json_body={})

    async def cancel_execute(self, order_id: str, signatures: list[str]) -> dict:
        return await self._request("POST", f"/v1/gateway/orders/{order_id}/cancel/execute", auth=True,
                                   json_body={"signatures": signatures, "auth_type": "api_key"})

    async def cancel_all(self, venue: str = "cefi") -> dict:
        return await self._request("POST", "/v1/gateway/orders/all/cancel", auth=True, json_body={"venue": venue})

    def sign_payloads(self, payloads: list[dict]) -> list[str]:
        if self.auth is None:
            raise TMError("No True Markets API key configured")
        return [self.auth.stamp(p["payload"]) for p in payloads]



    # ---------- withdrawals / on-chain transfers ----------
    async def list_gateway_assets(self, max_age: float = 300) -> list[dict]:
        """Public asset catalog across crypto and stock classes (each row carries venue, chain, decimals, networks)."""
        now = time.time()
        cached = getattr(self, "_gateway_catalog", None)
        if cached and now - cached[0] < max_age:
            return cached[1]
        rows: list[dict] = []
        seen: set[str] = set()
        for asset_class in ("crypto", "stock"):
            data = await self._request("GET", "/v1/gateway/assets", params={"asset_class": asset_class})
            for a in (data.get("data", []) if isinstance(data, dict) else []):
                key = str(a.get("id") or "")
                if key and key in seen:
                    continue
                if key:
                    seen.add(key)
                rows.append(a)
        self._gateway_catalog = (now, rows)
        return rows

    async def create_transfer(self, asset_id: str, qty: str, to: str, network: str | None = None,
                              qty_unit: str = "base") -> dict:
        """POST /v1/gateway/transfers. Returns the TransferDetail (id, status, payloads to sign).

        `network` is only sent when given: DeFi transfers derive the network from the asset's chain
        and must omit it; CeFi withdrawals name one of the asset's supported networks.
        """
        body: dict[str, Any] = {"asset_id": str(asset_id), "qty": str(qty), "qty_unit": qty_unit, "to": to}
        if network:
            body["network"] = str(network).lower()
        data = await self._request("POST", "/v1/gateway/transfers", auth=True, json_body=body, retries=0)
        return data if isinstance(data, dict) else {}

    def sign_transfer_payloads(self, unsigned_payloads: list[dict] | None) -> list[str]:
        """Turnkey API-key stamps (base64url, no padding) over each unsigned payload, in order."""
        if self.auth is None:
            raise TMError("No True Markets API key configured")
        out: list[str] = []
        for p in unsigned_payloads or []:
            payload = p.get("payload") if isinstance(p, dict) else p
            if not isinstance(payload, (str, bytes)) or not payload:
                raise TMError("transfer payload is missing")
            out.append(self.auth.stamp(payload))
        return out

    async def execute_transfer(self, transfer_id: str, signatures: list[str]) -> dict:
        """POST /v1/gateway/transfers/{id}/execute with auth_type api_key."""
        data = await self._request("POST", f"/v1/gateway/transfers/{transfer_id}/execute", auth=True,
                                   json_body={"signatures": list(signatures), "auth_type": "api_key"}, retries=0)
        return data if isinstance(data, dict) else {}

    async def get_transfer(self, transfer_id: str) -> dict:
        data = await self._request("GET", f"/v1/gateway/transfers/{transfer_id}", auth=True)
        return data if isinstance(data, dict) else {}

    async def list_transfers(self, limit: int = 10) -> list[dict]:
        data = await self._request("GET", "/v1/gateway/transfers", auth=True, params={"limit": int(limit)})
        if isinstance(data, list):
            return data
        return data.get("data", []) if isinstance(data, dict) else []

    async def withdraw(self, asset_id: str, qty: str, to: str, network: str | None = None,
                       qty_unit: str = "base") -> dict:
        """Create, sign and execute one on-chain transfer. Call only after the user explicitly confirmed.

        If the transfer was created but signing/execution fails, the error carries the created
        transfer (exc.transfer) so the caller can report its ID instead of silently retrying.
        """
        created = await self.create_transfer(asset_id, qty, to, network=network, qty_unit=qty_unit)
        tid = str(created.get("id") or "")
        if not tid:
            raise TMError("True Markets did not return a transfer ID")
        status = str(created.get("status") or "")
        payloads = created.get("payloads") or created.get("unsigned_payloads") or []
        if status and status != "awaiting_signature":
            return created
        if not payloads:
            err = TMError("True Markets returned no payloads to sign for this transfer")
            err.transfer = created  # type: ignore[attr-defined]
            raise err
        try:
            signatures = self.sign_transfer_payloads(payloads)
            done = await self.execute_transfer(tid, signatures)
        except Exception as exc:
            try:
                exc.transfer = created  # type: ignore[attr-defined]
            except Exception:  # noqa: BLE001
                pass
            raise
        if isinstance(done, dict) and not done.get("id"):
            done["id"] = tid
        return done
