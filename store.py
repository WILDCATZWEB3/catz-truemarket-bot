"""SQLite storage (WAL mode) for per-user orders, fills, auto cycles, persisted loops, settings and encrypted API keys."""
from __future__ import annotations

import base64
import csv
import hashlib
import io
import json
import re
import secrets
import sqlite3
import threading
import time
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken
import os

try:
    import psycopg
    _PG_INTEGRITY_ERROR: tuple[type[BaseException], ...] = (psycopg.IntegrityError,)
    _PG_RECONNECT_ERRORS: tuple[type[BaseException], ...] = (psycopg.OperationalError, psycopg.InterfaceError)
except ImportError:  # pragma: no cover - sqlite-only environment
    psycopg = None  # type: ignore[assignment]
    _PG_INTEGRITY_ERROR = ()
    _PG_RECONNECT_ERRORS = ()

_INTEGRITY_ERRORS: tuple[type[BaseException], ...] = (sqlite3.IntegrityError,) + _PG_INTEGRITY_ERROR

_PG_TABLE_PKS: dict[str, tuple[str, ...]] = {
    "orders": ("id",),
    "cycles": ("id",),
    "settings": ("key",),
    "users": ("user_id",),
    "bot_users": ("user_id",),
    "user_daily_activity": ("user_id", "day"),
    "auto_loops": ("user_id", "symbol"),
    "referral_codes": ("user_id",),
    "referrals": ("referred_user_id",),
    "user_preferences": ("user_id",),
}

_PG_SCHEMA_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class _PgRow(dict):
    """Dict-like row that also supports integer indexing (row[0]) like sqlite3.Row."""

    def __init__(self, columns: list[str], values: tuple):
        super().__init__(zip(columns, values))
        self._values = values

    def __getitem__(self, key):
        if isinstance(key, int):
            return self._values[key]
        return super().__getitem__(key)


def _split_sql_statements(script: str) -> list[str]:
    """Split a multi-statement SQL script on semicolons outside single-quoted literals and -- comments."""
    stmts: list[str] = []
    buf: list[str] = []
    in_quote = False
    i = 0
    n = len(script)
    while i < n:
        ch = script[i]
        if in_quote:
            buf.append(ch)
            if ch == "'":
                if i + 1 < n and script[i + 1] == "'":
                    buf.append(script[i + 1])
                    i += 2
                    continue
                in_quote = False
            i += 1
            continue
        if ch == "-" and i + 1 < n and script[i + 1] == "-":
            while i < n and script[i] != "\n":
                i += 1
            continue
        if ch == "'":
            in_quote = True
            buf.append(ch)
            i += 1
            continue
        if ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                stmts.append(stmt)
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts


def _replace_outside_quotes(sql: str, fn) -> str:
    """Apply transform function fn(segment) only to parts of SQL outside single-quoted string literals."""
    out: list[str] = []
    i = 0
    n = len(sql)
    start = 0
    in_quote = False
    while i < n:
        ch = sql[i]
        if in_quote:
            if ch == "'":
                if i + 1 < n and sql[i + 1] == "'":
                    i += 2
                    continue
                out.append(sql[start : i + 1])
                start = i + 1
                in_quote = False
            i += 1
        else:
            if ch == "'":
                if i > start:
                    out.append(fn(sql[start:i]))
                start = i
                in_quote = True
            i += 1
    if start < n:
        out.append(sql[start:] if in_quote else fn(sql[start:]))
    return "".join(out)


def translate_sql_for_postgres(sql: str, *, has_params: bool = False) -> str:
    """Translate SQLite-dialect SQL used by Store into PostgreSQL-compatible SQL."""
    s = sql.strip()
    if not s:
        return s

    # DDL translations
    s = re.sub(r"\bINTEGER\s+PRIMARY\s+KEY\s+AUTOINCREMENT\b", "SERIAL PRIMARY KEY", s, flags=re.IGNORECASE)
    s = re.sub(r"\bUNIQUE\s+COLLATE\s+NOCASE\b", "", s, flags=re.IGNORECASE)

    # Case-insensitive equality: WHERE code=? COLLATE NOCASE -> WHERE LOWER(code)=LOWER(?)
    s = re.sub(
        r"\b([A-Za-z_][A-Za-z0-9_.]*)\s*=\s*\?\s+COLLATE\s+NOCASE\b",
        r"LOWER(\1)=LOWER(?)",
        s,
        flags=re.IGNORECASE,
    )

    # REAL -> DOUBLE PRECISION (Postgres REAL is 32-bit float4, insufficient for Unix timestamps)
    s = _replace_outside_quotes(s, lambda seg: re.sub(r"\bREAL\b", "DOUBLE PRECISION", seg, flags=re.IGNORECASE))

    # 2-arg scalar MIN(a, b) / MAX(a, b) -> LEAST(a, b) / GREATEST(a, b)
    s = _replace_outside_quotes(
        s,
        lambda seg: re.sub(r"\bMIN\s*\(([^(),]+,\s*[^(),]+)\)", r"LEAST(\1)", seg, flags=re.IGNORECASE),
    )
    s = _replace_outside_quotes(
        s,
        lambda seg: re.sub(r"\bMAX\s*\(([^(),]+,\s*[^(),]+)\)", r"GREATEST(\1)", seg, flags=re.IGNORECASE),
    )

    # INSERT OR IGNORE INTO ... -> INSERT INTO ... ON CONFLICT DO NOTHING
    if re.match(r"^INSERT\s+OR\s+IGNORE\s+INTO\b", s, flags=re.IGNORECASE):
        s = re.sub(r"^INSERT\s+OR\s+IGNORE\s+INTO\b", "INSERT INTO", s, count=1, flags=re.IGNORECASE)
        if not re.search(r"\bON\s+CONFLICT\b", s, flags=re.IGNORECASE):
            s = s.rstrip(";") + " ON CONFLICT DO NOTHING"

    # INSERT OR REPLACE INTO table(cols) VALUES(...) -> ON CONFLICT(pk) DO UPDATE SET ...
    m_rep = re.match(
        r"^INSERT\s+OR\s+REPLACE\s+INTO\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(([^)]+)\)",
        s,
        flags=re.IGNORECASE,
    )
    if m_rep:
        tbl = m_rep.group(1).lower()
        cols = [c.strip() for c in m_rep.group(2).split(",")]
        pks = _PG_TABLE_PKS.get(tbl, (cols[0],))
        non_pk = [c for c in cols if c not in pks]
        s = re.sub(r"^INSERT\s+OR\s+REPLACE\s+INTO\b", "INSERT INTO", s, count=1, flags=re.IGNORECASE)
        if non_pk:
            updates = ", ".join(f"{c}=excluded.{c}" for c in non_pk)
            s = s.rstrip(";") + f" ON CONFLICT({', '.join(pks)}) DO UPDATE SET {updates}"
        else:
            s = s.rstrip(";") + f" ON CONFLICT({', '.join(pks)}) DO NOTHING"

    # INSERT INTO cycles(...) -> RETURNING id so cur.lastrowid works
    if re.match(r"^INSERT\s+INTO\s+cycles\b", s, flags=re.IGNORECASE) and not re.search(
        r"\bRETURNING\b", s, flags=re.IGNORECASE
    ):
        s = s.rstrip(";") + " RETURNING id"

    # Escape literal '%' when params are present (psycopg parses %s placeholders), then replace '?' -> '%s'
    if has_params:
        s = s.replace("%", "%%")
    s = _replace_outside_quotes(s, lambda seg: seg.replace("?", "%s"))
    return s


class _PgCursor:
    """Thin cursor wrapper matching sqlite3.Cursor (fetchone, fetchall, iteration, rowcount, lastrowid)."""

    def __init__(self, rows: list[_PgRow], rowcount: int, lastrowid: int | None = None):
        self._rows = rows
        self._idx = 0
        self.rowcount = rowcount
        self.lastrowid = lastrowid

    def fetchone(self) -> _PgRow | None:
        if self._idx >= len(self._rows):
            return None
        r = self._rows[self._idx]
        self._idx += 1
        return r

    def fetchall(self) -> list[_PgRow]:
        rest = self._rows[self._idx :]
        self._idx = len(self._rows)
        return rest

    def __iter__(self):
        return iter(self.fetchall())


class _PgConn:
    """PostgreSQL connection wrapper exposing sqlite3.Connection's interface with auto-reconnect."""

    def __init__(self, database_url: str, *, pg_schema: str | None = None, connect_fn=None):
        url = database_url.strip()
        if url.startswith("postgres://"):
            url = "postgresql://" + url[len("postgres://") :]
        self._url = url
        schema = (pg_schema if pg_schema is not None else os.environ.get("PG_SCHEMA", "")).strip()
        if schema and not _PG_SCHEMA_NAME_RE.match(schema):
            raise ValueError(f"Invalid PG_SCHEMA name: {schema!r}")
        self._schema = schema or None
        self._connect_fn = connect_fn
        self._conn = None
        self._connect()

    def _connect(self) -> None:
        if self._connect_fn is not None:
            self._conn = self._connect_fn(self._url)
        else:
            if psycopg is None:
                raise RuntimeError("psycopg[binary] is required when DATABASE_URL is set")
            self._conn = psycopg.connect(
                self._url,
                autocommit=False,
                keepalives=1,
                keepalives_idle=30,
                keepalives_interval=10,
                keepalives_count=5,
            )
        if self._schema:
            with self._conn.cursor() as cur:
                cur.execute(f"CREATE SCHEMA IF NOT EXISTS {self._schema}")
                cur.execute(f"SET search_path TO {self._schema}, public")
            self._conn.commit()

    def _ensure_conn(self) -> None:
        if self._conn is None or getattr(self._conn, "closed", False):
            self._connect()

    def _run_once(self, pg_sql: str, params: tuple | list | None) -> _PgCursor:
        self._ensure_conn()
        with self._conn.cursor() as cur:
            if params:
                cur.execute(pg_sql, params)
            else:
                cur.execute(pg_sql)
            rows: list[_PgRow] = []
            lastrowid: int | None = None
            if cur.description is not None:
                cols = [d[0] for d in cur.description]
                raw_rows = cur.fetchall()
                rows = [_PgRow(cols, tuple(r)) for r in raw_rows]
                if rows and "id" in rows[-1] and re.search(r"\bRETURNING\s+id\b", pg_sql, re.IGNORECASE):
                    try:
                        lastrowid = int(rows[-1]["id"])
                    except (TypeError, ValueError):
                        lastrowid = None
            return _PgCursor(rows, cur.rowcount if cur.rowcount is not None else 0, lastrowid=lastrowid)

    def execute(self, sql: str, params: tuple | list = ()) -> _PgCursor:
        has_params = bool(params)
        pg_sql = translate_sql_for_postgres(sql, has_params=has_params)
        try:
            return self._run_once(pg_sql, params if has_params else None)
        except _PG_RECONNECT_ERRORS:
            try:
                if self._conn is not None:
                    self._conn.close()
            except Exception:
                pass
            self._conn = None
            self._connect()
            return self._run_once(pg_sql, params if has_params else None)

    def executescript(self, script: str) -> None:
        for stmt in _split_sql_statements(script):
            self.execute(stmt)

    def commit(self) -> None:
        if self._conn is not None and not getattr(self._conn, "closed", False):
            self._conn.commit()

    def rollback(self) -> None:
        if self._conn is not None and not getattr(self._conn, "closed", False):
            self._conn.rollback()

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
  id TEXT PRIMARY KEY,
  user_id TEXT NOT NULL DEFAULT '0',
  mode TEXT NOT NULL,              -- dry | live
  symbol TEXT NOT NULL,
  side TEXT NOT NULL,              -- buy | sell
  type TEXT NOT NULL,              -- limit | market
  price TEXT,
  qty TEXT NOT NULL,
  filled_qty TEXT NOT NULL DEFAULT '0',
  avg_price TEXT,
  fee TEXT NOT NULL DEFAULT '0',
  status TEXT NOT NULL,            -- active | complete | canceled | failed
  liquidity TEXT,                  -- maker | taker | mixed
  source TEXT NOT NULL DEFAULT 'manual',  -- manual | auto
  realized_pnl TEXT,
  points TEXT,
  note TEXT,
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS cycles (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id TEXT NOT NULL DEFAULT '0',
  mode TEXT NOT NULL,
  symbol TEXT NOT NULL,
  buy_order_id TEXT,
  sell_order_id TEXT,
  qty TEXT,
  buy_price TEXT,
  sell_price TEXT,
  pnl TEXT,
  points TEXT,
  status TEXT NOT NULL,
  created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS settings (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS users (
  user_id TEXT PRIMARY KEY,
  key_id TEXT NOT NULL,
  encrypted_key TEXT NOT NULL,
  connected_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS bot_users (
  user_id TEXT PRIMARY KEY,
  username TEXT,
  first_name TEXT,
  first_seen REAL NOT NULL,
  last_seen REAL NOT NULL,
  interaction_count INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS user_daily_activity (
  user_id TEXT NOT NULL,
  day TEXT NOT NULL,
  interactions INTEGER NOT NULL DEFAULT 1,
  PRIMARY KEY (user_id, day)
);
CREATE TABLE IF NOT EXISTS auto_loops (
  user_id TEXT NOT NULL,
  symbol TEXT NOT NULL,
  mode TEXT NOT NULL,
  usd_per_trade TEXT NOT NULL,
  delay_sec REAL NOT NULL,
  max_cycles INTEGER NOT NULL DEFAULT 0,
  cycles_done INTEGER NOT NULL DEFAULT 0,
  strategy TEXT NOT NULL DEFAULT 'maker',
  position_qty TEXT NOT NULL DEFAULT '0',
  buy_price TEXT,
  chat_id TEXT,
  active INTEGER NOT NULL DEFAULT 1,
  updated_at REAL NOT NULL,
  PRIMARY KEY (user_id, symbol)
);
"""


def _fernet(secret: str) -> Fernet:
    if not secret:
        raise ValueError("encryption secret is required")
    digest = hashlib.sha256(f"{secret}|truemarket-user-keys-v1".encode("utf-8")).digest()
    return Fernet(base64.urlsafe_b64encode(digest))

try:
    from tmclient import LOW_LIQ_SYMBOLS as LOW_LIQ_SYMBOLS_FOR_POINTS
except Exception:  # noqa: BLE001
    LOW_LIQ_SYMBOLS_FOR_POINTS = {"AAPLC", "MSFTC", "AMZNC", "SNDKC", "ANTC", "AMDC", "HOODC", "SPY", "QQQ", "MSTR", "TSLA", "NVDA"}


def _dec(v, default: str = "0") -> Decimal:
    try:
        if v in (None, ""):
            return Decimal(default)
        d = Decimal(str(v))
        return d if d.is_finite() else Decimal(default)
    except Exception:  # noqa: BLE001
        return Decimal(default)


def utc_day_start(now: float | None = None) -> float:
    dt = datetime.fromtimestamp(now if now is not None else time.time(), tz=timezone.utc)
    return datetime(dt.year, dt.month, dt.day, tzinfo=timezone.utc).timestamp()


def _maker_part(o: dict, notional: Decimal) -> Decimal:
    mn = o.get("maker_notional")
    if mn not in (None, ""):
        try:
            return min(max(Decimal(str(mn)), Decimal(0)), notional)
        except Exception:  # noqa: BLE001
            pass
    return notional if o.get("liquidity") == "maker" else Decimal(0)


def aggregate_performance(rows: list[dict], timeframe: str = "all", now: float | None = None) -> dict:
    """Aggregate filled orders (chronological) into dashboard metrics.

    Realized P&L uses average cost per symbol over the full history so a sell today that closes a
    position opened earlier is measured against its real cost; only sells executed inside the
    timeframe count toward that timeframe's realized P&L. Volume, maker/taker split, points and
    fills count only fills inside the timeframe.
    """
    timeframe = "today" if str(timeframe).lower() in ("today", "day", "1d") else "all"
    since = utc_day_start(now) if timeframe == "today" else None

    def blank() -> dict:
        return {"volume": Decimal(0), "maker_volume": Decimal(0), "taker_volume": Decimal(0),
                "maker_points": Decimal(0), "taker_points": Decimal(0), "points": Decimal(0),
                "realized_pnl": Decimal(0), "fills": 0, "buys": 0, "sells": 0, "fees": Decimal(0)}

    tot = blank()
    pairs: dict[str, dict] = {}
    pos: dict[str, list[Decimal]] = {}
    for o in rows:
        fq = _dec(o.get("filled_qty"))
        if fq <= 0:
            continue
        sym = str(o.get("symbol") or "?").upper()
        px = _dec(o.get("avg_price") or o.get("price"))
        fee = _dec(o.get("fee"))
        ts = float(o.get("updated_at") or o.get("created_at") or 0)
        in_range = since is None or ts >= since
        p = pairs.setdefault(sym, blank())
        q, c = pos.get(sym, [Decimal(0), Decimal(0)])
        if o.get("side") == "buy":
            q += fq
            c += fq * px + fee
            if in_range:
                tot["buys"] += 1
                p["buys"] += 1
        else:
            if q > 0:
                avg = c / q
                closed = min(fq, q)
                trade_pnl = (px - avg) * closed - fee
            else:
                avg = px
                closed = Decimal(0)
                trade_pnl = -fee
            if in_range:
                tot["realized_pnl"] += trade_pnl
                p["realized_pnl"] += trade_pnl
                tot["sells"] += 1
                p["sells"] += 1
            q -= closed
            c = avg * q if q > 0 else Decimal(0)
        pos[sym] = [q, c]
        if not in_range:
            continue
        n = fq * px
        m = _maker_part(o, n)
        tk = n - m
        mult = Decimal(10) if sym in LOW_LIQ_SYMBOLS_FOR_POINTS else Decimal(1)
        stored_pts = o.get("points")
        if stored_pts not in (None, ""):
            pts = _dec(stored_pts)
            w_m, w_t = m * 3, tk
            if w_m + w_t > 0:
                mp = pts * w_m / (w_m + w_t)
            else:
                mp = pts if o.get("liquidity") == "maker" else Decimal(0)
        else:
            mp = m * 3 * mult
            pts = mp + tk * mult
        for t in (tot, p):
            t["volume"] += n
            t["maker_volume"] += m
            t["taker_volume"] += tk
            t["maker_points"] += mp
            t["points"] += pts
            t["taker_points"] += pts - mp
            t["fills"] += 1
            t["fees"] += fee

    def finish(t: dict) -> dict:
        vol = t["volume"]
        t["maker_ratio"] = (t["maker_volume"] / vol * 100) if vol > 0 else Decimal(0)
        t["pnl_per_1k"] = (t["realized_pnl"] / vol * 1000) if vol > 0 else Decimal(0)
        t["pnl_bps"] = (t["realized_pnl"] / vol * 10000) if vol > 0 else Decimal(0)
        t["points_per_cost"] = (t["points"] / -t["realized_pnl"]) if t["realized_pnl"] < 0 else None
        return t

    finish(tot)
    pair_rows = []
    for sym, p in pairs.items():
        if p["fills"] == 0 and p["realized_pnl"] == 0:
            continue
        finish(p)
        p["symbol"] = sym
        pair_rows.append(p)
    pair_rows.sort(key=lambda x: (-x["volume"], x["symbol"]))
    tot["pairs"] = pair_rows
    tot["timeframe"] = timeframe
    tot["since"] = since
    return tot


# ---------------- referrals ----------------
REFERRAL_CODE_RE = re.compile(r"^[A-Za-z0-9_-]{3,24}$")
RESERVED_REFERRAL_CODES = {"admin", "support", "bot", "start", "help", "ref", "referral", "truemarket"}
# Unambiguous alphabet (no 0/O/1/I/l) for auto-generated codes.
_REFERRAL_ALPHABET = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"

REFERRAL_SCHEMA = """
CREATE TABLE IF NOT EXISTS referral_codes (
  user_id TEXT PRIMARY KEY,
  code TEXT NOT NULL UNIQUE COLLATE NOCASE,
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS referrals (
  referred_user_id TEXT PRIMARY KEY,
  referrer_user_id TEXT NOT NULL,
  code_used TEXT NOT NULL,
  created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_referrals_referrer ON referrals(referrer_user_id, created_at);
"""



MENU_CORE_BUTTONS: list[tuple[str, str]] = [
    ("auto", "🤖 Auto Trade"),
    ("stop", "🛑 Stop"),
    ("settings", "⚙️ Settings"),
]

MENU_OPTIONAL_BUTTONS: list[tuple[str, str]] = [
    ("markets", "📊 Markets"),
    ("balance", "💰 Balance"),
    ("stats", "📈 Stats"),
    ("leaderboard", "🏆 Leaderboard"),
    ("execution", "📈 Execution"),
    ("referral", "🔗 Referral"),
    ("withdraw", "💸 Withdraw"),
    ("export", "📥 Export CSV"),
    ("alerts", "🔔 Alerts"),
    ("deposit", "💰 Deposit"),
]

MENU_OPTIONAL_KEYS: set[str] = {k for k, _ in MENU_OPTIONAL_BUTTONS}
MENU_BUTTON_LABELS: dict[str, str] = {**dict(MENU_CORE_BUTTONS), **dict(MENU_OPTIONAL_BUTTONS)}

MENU_LAYOUT_PRESETS: dict[str, list[str]] = {
    "compact": ["markets", "balance"],
    "trader": ["markets", "balance", "stats", "execution", "alerts", "withdraw"],
    "full": [k for k, _ in MENU_OPTIONAL_BUTTONS],
}

DEFAULT_MENU_LAYOUT = "trader"
DEFAULT_QUICK_SIZES: list[str] = ["5", "10", "20", "30", "50", "100"]
DEFAULT_AUTO_ROTATE_TOP_N = 3
VALID_AUTO_ROTATE_COUNTS = (2, 3, 5)


def _normalize_menu_buttons(raw, layout: str | None = None) -> list[str]:
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except Exception:  # noqa: BLE001
            parsed = None
    elif isinstance(raw, (list, tuple)):
        parsed = list(raw)
    else:
        parsed = None

    if isinstance(parsed, list):
        seen: set[str] = set()
        out: list[str] = []
        for item in parsed:
            k = str(item or "").strip().lower()
            if k in MENU_OPTIONAL_KEYS and k not in seen:
                seen.add(k)
                out.append(k)
        # Preserve canonical display order
        order = {k: i for i, (k, _) in enumerate(MENU_OPTIONAL_BUTTONS)}
        out.sort(key=lambda k: order[k])
        return out

    lay = (layout or DEFAULT_MENU_LAYOUT).strip().lower()
    return list(MENU_LAYOUT_PRESETS.get(lay, MENU_LAYOUT_PRESETS[DEFAULT_MENU_LAYOUT]))


def _normalize_quick_sizes(raw) -> list[str]:
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except Exception:  # noqa: BLE001
            parsed = None
    elif isinstance(raw, (list, tuple)):
        parsed = list(raw)
    else:
        parsed = None

    if isinstance(parsed, list) and len(parsed) in (4, 6):
        cleaned: list[Decimal] = []
        for x in parsed:
            d = _dec(x, "0")
            if d >= Decimal("1") and d <= Decimal("200000"):
                cleaned.append(d)
        if len(cleaned) == len(parsed) and len(set(cleaned)) == len(parsed):
            cleaned.sort()
            return [format(v.normalize(), "f") for v in cleaned]
    return list(DEFAULT_QUICK_SIZES)


def _normalize_rotate_top_n(val) -> int:
    try:
        n = int(val)
    except Exception:  # noqa: BLE001
        return DEFAULT_AUTO_ROTATE_TOP_N
    return n if n in (2, 3, 4, 5) else DEFAULT_AUTO_ROTATE_TOP_N


PREFERENCES_SCHEMA = """
CREATE TABLE IF NOT EXISTS user_preferences (
  user_id TEXT PRIMARY KEY,
  leaderboard_public INTEGER NOT NULL DEFAULT 0,
  loop_alerts INTEGER NOT NULL DEFAULT 1,
  daily_recap INTEGER NOT NULL DEFAULT 1,
  recap_last_sent_day TEXT,
  active_preset TEXT,
  inventory_skew_enabled INTEGER NOT NULL DEFAULT 1,
  menu_layout TEXT NOT NULL DEFAULT 'trader',
  menu_buttons_json TEXT,
  quick_sizes_json TEXT,
  auto_rotate_top_n INTEGER NOT NULL DEFAULT 3,
  updated_at REAL NOT NULL
);
"""


def anonymized_handle(user_id: int | str) -> str:
    """Deterministic anonymized leaderboard handle like 'Trader #4821'."""
    uid = str(user_id)
    num = int(hashlib.sha256(f"truemarket-lb-v1|{uid}".encode("utf-8")).hexdigest()[:6], 16) % 9000 + 1000
    return f"Trader #{num}"


def _timeframe_since(timeframe: str, now: float | None = None) -> tuple[str, float | None]:
    tf = (timeframe or "all").strip().lower()
    if tf in ("day", "daily", "today", "24h", "1d"):
        return "today", utc_day_start(now)
    if tf in ("7d", "week", "weekly", "7"):
        ts = now if now is not None else time.time()
        return "7d", ts - 7 * 86400
    return "all", None


class ReferralCodeError(ValueError):
    """Raised when a custom referral code is invalid, reserved or already taken."""


def validate_referral_code(code) -> str:
    """Return the cleaned custom code or raise ReferralCodeError with a user-friendly message."""
    c = str(code or "").strip()
    if not c:
        raise ReferralCodeError("Please provide a code, for example: /referral set mycode")
    if len(c) < 3 or len(c) > 24:
        raise ReferralCodeError("Referral codes must be 3 to 24 characters long.")
    if not REFERRAL_CODE_RE.match(c):
        raise ReferralCodeError("Referral codes can only use letters, numbers, underscores (_) and hyphens (-).")
    if c.lower() in RESERVED_REFERRAL_CODES:
        raise ReferralCodeError(f'"{c}" is reserved. Please choose a different code.')
    return c


def _live_fill_notional(o) -> Decimal:
    fq = _dec(o["filled_qty"])
    if fq <= 0:
        return Decimal(0)
    return fq * _dec(o["avg_price"] or o["price"])


class Store:
    def __init__(
        self,
        path: str | Path | None = None,
        *,
        database_url: str | None = None,
        pg_schema: str | None = None,
        pg_connect_fn=None,
    ):
        self._lock = threading.RLock()
        # In-memory TTL cache for hot read-only settings and key presence. Every write through
        # set_setting / save_user_key / delete_user_key updates or drops the cached value, so a
        # change is visible immediately; the TTL only bounds staleness from outside writers.
        self._settings_cache: dict[str, tuple[float, str | None]] = {}
        self._settings_cache_ttl = 60.0
        self._key_cache: dict[str, tuple[float, bool]] = {}
        url = (database_url or "").strip()
        if not url and path is not None and str(path).startswith(("postgres://", "postgresql://")):
            url = str(path).strip()
        elif not url and path is None:
            url = os.environ.get("DATABASE_URL", "").strip()

        if url:
            self.backend = "postgres"
            self.path = "postgres"
            self.pg_schema = (pg_schema if pg_schema is not None else os.environ.get("PG_SCHEMA", "")).strip() or None
            self.conn = _PgConn(url, pg_schema=self.pg_schema, connect_fn=pg_connect_fn)
            with self._lock:
                self.conn.executescript(SCHEMA)
                self._migrate()
                self.conn.commit()
        else:
            if path is None:
                raise ValueError("Store requires either a SQLite file path or DATABASE_URL")
            self.backend = "sqlite"
            self.path = str(path)
            self.pg_schema = None
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
            self.conn = sqlite3.connect(self.path, check_same_thread=False, timeout=30)
            self.conn.row_factory = sqlite3.Row
            with self._lock:
                self.conn.execute("PRAGMA journal_mode=WAL")
                self.conn.execute("PRAGMA synchronous=NORMAL")
                self.conn.executescript(SCHEMA)
                self._migrate()
                self.conn.commit()

    def _table_columns(self, table: str) -> set[str]:
        if self.backend == "postgres":
            rows = self.conn.execute(
                "SELECT column_name AS name FROM information_schema.columns "
                "WHERE table_schema = current_schema() AND table_name = ?",
                (table,),
            ).fetchall()
            return {str(r["name"]) for r in rows}
        return {r["name"] for r in self.conn.execute(f"PRAGMA table_info({table})").fetchall()}

    def _migrate(self) -> None:
        for tbl in ("orders", "cycles"):
            cols = self._table_columns(tbl)
            if "user_id" not in cols:
                self.conn.execute(f"ALTER TABLE {tbl} ADD COLUMN user_id TEXT NOT NULL DEFAULT '0'")
        cols = self._table_columns("orders")
        if "maker_notional" not in cols:
            self.conn.execute("ALTER TABLE orders ADD COLUMN maker_notional TEXT")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_orders_user_mode ON orders(user_id, mode, created_at)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_cycles_user_mode ON cycles(user_id, mode, id)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_activity_day ON user_daily_activity(day)")
        self._backfill_user_activity()
        loop_cols = self._table_columns("auto_loops")
        if "rotate_top_n" not in loop_cols:
            self.conn.execute("ALTER TABLE auto_loops ADD COLUMN rotate_top_n INTEGER NOT NULL DEFAULT 0")
        if "current_symbol" not in loop_cols:
            self.conn.execute("ALTER TABLE auto_loops ADD COLUMN current_symbol TEXT")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_auto_loops_active ON auto_loops(active, user_id)")
        if "requote_count" not in cols:
            self.conn.execute("ALTER TABLE orders ADD COLUMN requote_count INTEGER NOT NULL DEFAULT 0")
        cyc_cols = self._table_columns("cycles")
        if "requote_count" not in cyc_cols:
            self.conn.execute("ALTER TABLE cycles ADD COLUMN requote_count INTEGER NOT NULL DEFAULT 0")
        if "spread_bps" not in cyc_cols:
            self.conn.execute("ALTER TABLE cycles ADD COLUMN spread_bps TEXT")
        self.conn.executescript(REFERRAL_SCHEMA)
        if self.backend == "postgres":
            self.conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_referral_codes_code_lower "
                "ON referral_codes (LOWER(code))"
            )
        self.conn.executescript(PREFERENCES_SCHEMA)
        pref_cols = self._table_columns("user_preferences")
        if "inventory_skew_enabled" not in pref_cols:
            self.conn.execute("ALTER TABLE user_preferences ADD COLUMN inventory_skew_enabled INTEGER NOT NULL DEFAULT 1")
        if "menu_layout" not in pref_cols:
            self.conn.execute("ALTER TABLE user_preferences ADD COLUMN menu_layout TEXT NOT NULL DEFAULT 'trader'")
        if "menu_buttons_json" not in pref_cols:
            self.conn.execute("ALTER TABLE user_preferences ADD COLUMN menu_buttons_json TEXT")
        if "quick_sizes_json" not in pref_cols:
            self.conn.execute("ALTER TABLE user_preferences ADD COLUMN quick_sizes_json TEXT")
        if "auto_rotate_top_n" not in pref_cols:
            self.conn.execute("ALTER TABLE user_preferences ADD COLUMN auto_rotate_top_n INTEGER NOT NULL DEFAULT 3")

        # One-time upgrade: saved limits and preferences otherwise override the new defaults.
        migration = "migration_max_order_500_buy_sizes_v1"
        done = self.conn.execute("SELECT value FROM settings WHERE key=?", (migration,)).fetchone()
        if not done:
            target = "500"
            env_limit = os.environ.get("MAX_ORDER_USD", "").strip()
            if env_limit:
                try:
                    env_value = Decimal(env_limit)
                    if env_value.is_finite() and env_value > 0:
                        target = env_limit
                except (InvalidOperation, ValueError):
                    pass
            rows = self.conn.execute("SELECT key, value FROM settings").fetchall()
            for row in rows:
                key = str(row["key"])
                if key != "limit_max_order" and not (key.startswith("u:") and key.endswith(":limit_max_order")):
                    continue
                try:
                    saved = Decimal(str(row["value"]))
                except (InvalidOperation, ValueError):
                    saved = Decimal(0)
                if not saved.is_finite() or saved <= 0 or saved < Decimal(target):
                    self.conn.execute("UPDATE settings SET value=? WHERE key=?", (target, key))
            rows = self.conn.execute("SELECT user_id, quick_sizes_json FROM user_preferences").fetchall()
            for row in rows:
                raw = row["quick_sizes_json"]
                try:
                    parsed = json.loads(raw) if raw else None
                    old_default = parsed is None or (
                        isinstance(parsed, list) and [Decimal(str(x)) for x in parsed] ==
                        [Decimal("25"), Decimal("50"), Decimal("100"), Decimal("250")]
                    )
                except (ValueError, TypeError, InvalidOperation):
                    old_default = True
                if old_default:
                    self.conn.execute("UPDATE user_preferences SET quick_sizes_json=? WHERE user_id=?",
                                      (json.dumps(DEFAULT_QUICK_SIZES), row["user_id"]))
            self.conn.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO NOTHING",
                              (migration, "1"))

        # One-time upgrade of daily volume limits set to the previous $30,000 cap.
        volume_migration = "migration_max_daily_volume_200000_v1"
        done = self.conn.execute("SELECT value FROM settings WHERE key=?", (volume_migration,)).fetchone()
        if not done:
            rows = self.conn.execute("SELECT key, value FROM settings").fetchall()
            for row in rows:
                key = str(row["key"])
                if key != "limit_max_vol" and not (key.startswith("u:") and key.endswith(":limit_max_vol")):
                    continue
                try:
                    saved = Decimal(str(row["value"]))
                except (InvalidOperation, ValueError):
                    continue
                # Legacy values above the old cap were also clamped to $30,000.
                if saved.is_finite() and saved >= Decimal("30000"):
                    self.conn.execute("UPDATE settings SET value=? WHERE key=?", ("200000", key))
            self.conn.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO NOTHING",
                              (volume_migration, "1"))

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def for_user(self, user_id: int | str) -> UserStore:
        return UserStore(self, str(user_id))

    # settings (global, or prefixed by UserStore)
    def get_setting(self, key: str, default: str | None = None) -> str | None:
        now = time.monotonic()
        with self._lock:
            hit = self._settings_cache.get(key)
            if hit is not None and now - hit[0] < self._settings_cache_ttl:
                return hit[1] if hit[1] is not None else default
            row = self.conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
            val = row["value"] if row else None
            self._settings_cache[key] = (now, val)
        return val if val is not None else default

    def set_setting(self, key: str, value: str) -> None:
        value = str(value)
        now = time.monotonic()
        with self._lock:
            hit = self._settings_cache.get(key)
            if hit is not None and hit[1] == value and now - hit[0] < self._settings_cache_ttl:
                # Same value we recently read or wrote: skip the cross-region write + commit.
                return
            if hit is None or now - hit[0] >= self._settings_cache_ttl:
                row = self.conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
                if row is not None and row["value"] == value:
                    self._settings_cache[key] = (now, value)
                    return
            self.conn.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                              (key, value))
            self.conn.commit()
            self._settings_cache[key] = (time.monotonic(), value)

    def invalidate_settings_cache(self) -> None:
        with self._lock:
            self._settings_cache.clear()
            self._key_cache.clear()

    # encrypted per-user API keys
    def save_user_key(self, user_id: int | str, key_id: str, raw_json: str, secret: str) -> None:
        uid = str(user_id)
        now = time.time()
        token = _fernet(secret).encrypt(raw_json.encode("utf-8")).decode("ascii")
        with self._lock:
            self.conn.execute(
                "INSERT INTO users(user_id,key_id,encrypted_key,connected_at,updated_at) VALUES(?,?,?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET key_id=excluded.key_id, encrypted_key=excluded.encrypted_key, updated_at=excluded.updated_at",
                (uid, str(key_id), token, now, now))
            self.conn.commit()
            self._key_cache[uid] = (time.monotonic(), True)

    def load_user_key(self, user_id: int | str, secret: str,
                      fallback_secret: str | None = None) -> tuple[str, str] | None:
        """Decrypt a user's stored key with `secret`.

        If decryption fails and `fallback_secret` is provided (e.g. legacy bot-token-derived key),
        decrypt with `fallback_secret` and automatically re-encrypt in place using `secret`.
        """
        uid = str(user_id)
        with self._lock:
            row = self.conn.execute("SELECT key_id, encrypted_key FROM users WHERE user_id=?", (uid,)).fetchone()
        if not row:
            return None
        enc = row["encrypted_key"].encode("ascii")
        try:
            raw = _fernet(secret).decrypt(enc).decode("utf-8")
            return row["key_id"], raw
        except InvalidToken:
            if fallback_secret and fallback_secret != secret:
                try:
                    raw = _fernet(fallback_secret).decrypt(enc).decode("utf-8")
                except InvalidToken:
                    return None
                # Transparently migrate legacy encrypted record to the dedicated secret.
                self.save_user_key(uid, row["key_id"], raw, secret)
                return row["key_id"], raw
            return None

    def has_user_key(self, user_id: int | str) -> bool:
        uid = str(user_id)
        now = time.monotonic()
        with self._lock:
            hit = self._key_cache.get(uid)
            if hit is not None and now - hit[0] < self._settings_cache_ttl:
                return hit[1]
            row = self.conn.execute("SELECT 1 FROM users WHERE user_id=?", (uid,)).fetchone()
            self._key_cache[uid] = (now, row is not None)
        return row is not None

    def get_user_key_meta(self, user_id: int | str) -> dict | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT key_id, connected_at, updated_at FROM users WHERE user_id=?",
                (str(user_id),)).fetchone()
        if not row:
            return None
        return {
            "key_id": str(row["key_id"]),
            "connected_at": float(row["connected_at"] or 0.0),
            "updated_at": float(row["updated_at"] or 0.0),
        }

    def list_user_ids_with_keys(self) -> list[str]:
        with self._lock:
            rows = self.conn.execute("SELECT user_id FROM users ORDER BY connected_at ASC").fetchall()
        return [str(r["user_id"]) for r in rows]

    def delete_user_key(self, user_id: int | str) -> bool:
        with self._lock:
            cur = self.conn.execute("DELETE FROM users WHERE user_id=?", (str(user_id),))
            self.conn.commit()
            self._key_cache[str(user_id)] = (time.monotonic(), False)
            return cur.rowcount > 0

    # persisted auto loops
    def upsert_auto_loop(self, user_id: int | str, symbol: str, mode: str, usd_per_trade: str,
                         delay_sec: float, max_cycles: int = 0, cycles_done: int = 0,
                         strategy: str = "maker", position_qty: str = "0",
                         buy_price: str | None = None, chat_id: int | str | None = None,
                         active: int = 1, rotate_top_n: int = 0,
                         current_symbol: str | None = None) -> None:
        now = time.time()
        with self._lock:
            self.conn.execute(
                "INSERT INTO auto_loops(user_id,symbol,mode,usd_per_trade,delay_sec,max_cycles,cycles_done,"
                "strategy,position_qty,buy_price,chat_id,active,rotate_top_n,current_symbol,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(user_id,symbol) DO UPDATE SET "
                "mode=excluded.mode, usd_per_trade=excluded.usd_per_trade, delay_sec=excluded.delay_sec, "
                "max_cycles=excluded.max_cycles, cycles_done=excluded.cycles_done, strategy=excluded.strategy, "
                "position_qty=excluded.position_qty, buy_price=excluded.buy_price, chat_id=excluded.chat_id, "
                "active=excluded.active, rotate_top_n=excluded.rotate_top_n, "
                "current_symbol=excluded.current_symbol, updated_at=excluded.updated_at",
                (str(user_id), symbol.upper(), mode, str(usd_per_trade), float(delay_sec), int(max_cycles),
                 int(cycles_done), str(strategy), str(position_qty),
                 str(buy_price) if buy_price is not None else None,
                 str(chat_id) if chat_id is not None else None, int(active), int(rotate_top_n),
                 current_symbol.upper() if current_symbol else None, now))
            self.conn.commit()

    def delete_auto_loop(self, user_id: int | str, symbol: str) -> bool:
        with self._lock:
            cur = self.conn.execute("DELETE FROM auto_loops WHERE user_id=? AND symbol=?",
                                    (str(user_id), symbol.upper()))
            self.conn.commit()
            return cur.rowcount > 0

    def save_auto_loop(self, symbol: str, *, mode: str, usd_per_trade: str, delay_sec: float,
                       max_cycles: int = 0, cycles_done: int = 0, strategy: str = "maker",
                       position_qty: str = "0", buy_price: str | None = None,
                       chat_id: int | str | None = None, active: int = 1,
                       rotate_top_n: int = 0, current_symbol: str | None = None,
                       user_id: int | str = "0") -> None:
        self.upsert_auto_loop(user_id, symbol, mode, usd_per_trade, delay_sec, max_cycles,
                              cycles_done, strategy, position_qty, buy_price, chat_id, active,
                              rotate_top_n=rotate_top_n, current_symbol=current_symbol)

    def remove_auto_loop(self, symbol: str, user_id: int | str = "0") -> bool:
        return self.delete_auto_loop(user_id, symbol)

    def get_auto_loops(self, active_only: bool = False, user_id: int | str = "0") -> list[dict]:
        return self.list_auto_loops(user_id=user_id, active_only=active_only)

    def list_auto_loops(self, user_id: int | str | None = None, active_only: bool = False) -> list[dict]:
        q = "SELECT * FROM auto_loops WHERE 1=1"
        args: list = []
        if user_id is not None:
            q += " AND user_id=?"
            args.append(str(user_id))
        if active_only:
            q += " AND active=1"
        q += " ORDER BY updated_at ASC"
        with self._lock:
            return [dict(r) for r in self.conn.execute(q, args).fetchall()]

    # orders
    def insert_order(self, **o) -> None:
        """Insert an order row. Never raises on a duplicate orders.id.

        orders.id is the exchange order id (a global primary key). When the same True Markets
        account is used from a different Telegram user (e.g. the owner migrated accounts), the row
        already exists under the previous Telegram user id. In that case, if both Telegram users
        are linked to the same True Markets key_id, the existing row (and that previous user's
        other orders and cycles) is moved to the inserting user so their history stays complete.
        If the existing row belongs to the same user, or to a user with a different key, the
        insert is skipped instead of crashing.
        """
        now = time.time()
        o.setdefault("user_id", "0")
        o["user_id"] = str(o["user_id"])
        o.setdefault("created_at", now)
        o["updated_at"] = now
        cols = ",".join(o)
        with self._lock:
            try:
                self.conn.execute(f"INSERT INTO orders({cols}) VALUES({','.join('?' * len(o))})", tuple(o.values()))
                self.conn.commit()
                return
            except _INTEGRITY_ERRORS as exc:
                self.conn.rollback()
                # SQLite names the column ("UNIQUE constraint failed: orders.id"); PostgreSQL names the
                # primary-key constraint ("duplicate key value violates unique constraint "orders_pkey"").
                msg = str(exc)
                if not ("orders.id" in msg or "orders_pkey" in msg) or o.get("id") is None:
                    raise
            row = self.conn.execute("SELECT user_id FROM orders WHERE id=?", (str(o["id"]),)).fetchone()
            if row is None:
                return
            prev = str(row["user_id"])
            if prev != o["user_id"] and prev in self._same_key_user_ids_locked(o["user_id"]):
                self._adopt_user_history_locked(prev, o["user_id"])
                self.conn.commit()

    def _same_key_user_ids_locked(self, user_id: str) -> list[str]:
        """Other Telegram user ids whose stored True Markets key_id equals this user's key_id."""
        row = self.conn.execute("SELECT key_id FROM users WHERE user_id=?", (str(user_id),)).fetchone()
        if not row or not row["key_id"]:
            return []
        rows = self.conn.execute("SELECT user_id FROM users WHERE key_id=? AND user_id<>?",
                                 (row["key_id"], str(user_id))).fetchall()
        return [str(r["user_id"]) for r in rows]

    def _adopt_user_history_locked(self, from_uid: str, to_uid: str) -> tuple[int, int]:
        o = self.conn.execute("UPDATE orders SET user_id=? WHERE user_id=?", (str(to_uid), str(from_uid))).rowcount
        c = self.conn.execute("UPDATE cycles SET user_id=? WHERE user_id=?", (str(to_uid), str(from_uid))).rowcount
        return int(o or 0), int(c or 0)

    def adopt_history_from_same_key(self, user_id: int | str) -> dict:
        """Move orders and cycles saved under other Telegram ids that share this user's True Markets key.

        Used when a person reconnects the same API key from a new Telegram account. Settings,
        notification chats, stored keys and auto loops are deliberately left untouched.
        """
        uid = str(user_id)
        moved = {"from": [], "orders": 0, "cycles": 0}
        with self._lock:
            for prev in self._same_key_user_ids_locked(uid):
                n_orders = self.conn.execute("SELECT COUNT(*) FROM orders WHERE user_id=?", (prev,)).fetchone()[0]
                n_cycles = self.conn.execute("SELECT COUNT(*) FROM cycles WHERE user_id=?", (prev,)).fetchone()[0]
                if not n_orders and not n_cycles:
                    continue
                o, c = self._adopt_user_history_locked(prev, uid)
                moved["from"].append(prev)
                moved["orders"] += o
                moved["cycles"] += c
            if moved["from"]:
                self.conn.commit()
        return moved

    def update_order(self, order_id: str, user_id: str | None = None, **fields) -> None:
        fields["updated_at"] = time.time()
        sets = ",".join(f"{k}=?" for k in fields)
        with self._lock:
            if user_id is not None:
                self.conn.execute(f"UPDATE orders SET {sets} WHERE id=? AND user_id=?",
                                  (*fields.values(), order_id, str(user_id)))
            else:
                self.conn.execute(f"UPDATE orders SET {sets} WHERE id=?", (*fields.values(), order_id))
            self.conn.commit()

    def set_updated_at(self, order_id: str, ts: float, user_id: str | None = None) -> None:
        with self._lock:
            if user_id is not None:
                self.conn.execute("UPDATE orders SET updated_at=? WHERE id=? AND user_id=?", (ts, order_id, str(user_id)))
            else:
                self.conn.execute("UPDATE orders SET updated_at=? WHERE id=?", (ts, order_id))
            self.conn.commit()

    # ---- batched live fill sync helpers ----
    _SYNC_UPDATE_COLUMNS = ("status", "filled_qty", "avg_price", "fee", "note", "liquidity",
                            "maker_notional", "points", "updated_at")
    _SYNC_INSERT_COLUMNS = ("id", "user_id", "mode", "symbol", "side", "type", "price", "qty",
                            "status", "source", "created_at", "updated_at")
    _SYNC_CHUNK = 400

    def list_orders_for_sync(self, user_id: str | None = None) -> list[dict]:
        """Every order row visible to get_order() for this user, in ONE query."""
        with self._lock:
            if user_id is not None:
                rows = self.conn.execute("SELECT * FROM orders WHERE user_id=?", (str(user_id),)).fetchall()
            else:
                rows = self.conn.execute("SELECT * FROM orders").fetchall()
        return [dict(r) for r in rows]

    def order_owners(self, order_ids: list[str]) -> dict[str, str]:
        """{order_id: owning user_id} for the ids that already exist (any user)."""
        ids = [str(i) for i in order_ids]
        out: dict[str, str] = {}
        with self._lock:
            for i in range(0, len(ids), self._SYNC_CHUNK):
                chunk = ids[i:i + self._SYNC_CHUNK]
                rows = self.conn.execute(
                    f"SELECT id, user_id FROM orders WHERE id IN ({','.join('?' * len(chunk))})", chunk).fetchall()
                for r in rows:
                    out[str(r["id"])] = str(r["user_id"])
        return out

    def insert_orders_bulk(self, rows: list[dict], user_id: str | None = None) -> None:
        """Insert new order rows with one multi-row INSERT per chunk, in a single transaction.

        Raises on a duplicate id (caller falls back to the per-row insert_order path, which
        handles cross-user duplicates / history adoption).
        """
        if not rows:
            return
        now = time.time()
        cols = self._SYNC_INSERT_COLUMNS
        values: list[tuple] = []
        for o in rows:
            o = dict(o)
            o["user_id"] = str(user_id) if user_id is not None else str(o.get("user_id", "0"))
            o.setdefault("created_at", now)
            o["updated_at"] = now
            values.append(tuple(o.get(c) for c in cols))
        one = "(" + ",".join("?" * len(cols)) + ")"
        with self._lock:
            try:
                for i in range(0, len(values), self._SYNC_CHUNK):
                    chunk = values[i:i + self._SYNC_CHUNK]
                    params = tuple(v for row in chunk for v in row)
                    self.conn.execute(
                        f"INSERT INTO orders({','.join(cols)}) VALUES" + ",".join([one] * len(chunk)), params)
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

    def update_orders_bulk(self, updates: list[tuple[str, dict]], user_id: str | None = None) -> None:
        """Apply many order updates in ONE transaction (one UPDATE ... FROM (VALUES ...) per column set).

        updates: [(order_id, fields)]. Each update matches the exact order id, like update_order().
        """
        if not updates:
            return
        groups: dict[tuple[str, ...], list[tuple]] = {}
        for oid, fields in updates:
            unknown = set(fields) - set(self._SYNC_UPDATE_COLUMNS)
            if unknown:
                raise ValueError(f"update_orders_bulk: unsupported columns {sorted(unknown)}")
            cols = tuple(c for c in self._SYNC_UPDATE_COLUMNS if c in fields)
            groups.setdefault(cols, []).append((str(oid), *(fields[c] for c in cols)))
        with self._lock:
            try:
                for cols, rows in groups.items():
                    sets = ", ".join(
                        f"{c} = CAST(v.column{n + 2} AS {'REAL' if c == 'updated_at' else 'TEXT'})"
                        for n, c in enumerate(cols))
                    width = len(cols) + 1
                    one = "(" + ",".join("?" * width) + ")"
                    for i in range(0, len(rows), self._SYNC_CHUNK):
                        chunk = rows[i:i + self._SYNC_CHUNK]
                        params: list = [v for row in chunk for v in row]
                        where_user = ""
                        if user_id is not None:
                            where_user = " AND o.user_id = ?"
                            params.append(str(user_id))
                        sql = (f"UPDATE orders AS o SET {sets} FROM (VALUES " + ",".join([one] * len(chunk))
                               + f") AS v WHERE o.id = v.column1{where_user}")
                        self.conn.execute(sql, params)
                self.conn.commit()
            except Exception:
                self.conn.rollback()
                raise

    def get_order(self, order_id: str, user_id: str | None = None) -> dict | None:
        with self._lock:
            if user_id is not None:
                row = self.conn.execute(
                    "SELECT * FROM orders WHERE user_id=? AND (id=? OR id LIKE ?)",
                    (str(user_id), order_id, order_id + "%")).fetchall()
            else:
                row = self.conn.execute(
                    "SELECT * FROM orders WHERE id=? OR id LIKE ?", (order_id, order_id + "%")).fetchall()
        if len(row) == 1:
            return dict(row[0])
        for r in row:
            if r["id"] == order_id:
                return dict(r)
        return None

    def list_orders(self, mode: str | None = None, status: str | None = None, symbol: str | None = None,
                    limit: int = 500, user_id: str | None = None) -> list[dict]:
        q = "SELECT * FROM orders WHERE 1=1"
        args: list = []
        if user_id is not None:
            q += " AND user_id=?"
            args.append(str(user_id))
        if mode:
            q += " AND mode=?"
            args.append(mode)
        if status:
            q += " AND status=?"
            args.append(status)
        if symbol:
            q += " AND symbol=?"
            args.append(symbol)
        q += " ORDER BY created_at DESC LIMIT ?"
        args.append(limit)
        with self._lock:
            return [dict(r) for r in self.conn.execute(q, args).fetchall()]

    def performance_stats(self, mode: str, timeframe: str = "all", user_id: str | None = None,
                          now: float | None = None) -> dict:
        out = aggregate_performance(self.filled_orders_chrono(mode, user_id=user_id), timeframe, now)
        out["mode"] = mode
        return out

    def filled_orders_chrono(self, mode: str, user_id: str | None = None) -> list[dict]:
        with self._lock:
            if user_id is not None:
                rows = self.conn.execute(
                    "SELECT * FROM orders WHERE user_id=? AND mode=? AND CAST(filled_qty AS REAL) > 0 "
                    "ORDER BY updated_at ASC, created_at ASC", (str(user_id), mode)).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM orders WHERE mode=? AND CAST(filled_qty AS REAL) > 0 "
                    "ORDER BY updated_at ASC, created_at ASC", (mode,)).fetchall()
        return [dict(r) for r in rows]

    # cycles
    def insert_cycle(self, **c) -> int:
        c.setdefault("user_id", "0")
        c["user_id"] = str(c["user_id"])
        c.setdefault("created_at", time.time())
        cols = ",".join(c)
        with self._lock:
            cur = self.conn.execute(f"INSERT INTO cycles({cols}) VALUES({','.join('?' * len(c))})", tuple(c.values()))
            self.conn.commit()
            return int(cur.lastrowid)

    def list_cycles(self, mode: str, limit: int = 10, user_id: str | None = None) -> list[dict]:
        with self._lock:
            if user_id is not None:
                return [dict(r) for r in self.conn.execute(
                    "SELECT * FROM cycles WHERE user_id=? AND mode=? ORDER BY id DESC LIMIT ?",
                    (str(user_id), mode, limit)).fetchall()]
            return [dict(r) for r in self.conn.execute(
                "SELECT * FROM cycles WHERE mode=? ORDER BY id DESC LIMIT ?", (mode, limit)).fetchall()]

    # ---------------- admin analytics ----------------
    def record_user_activity(self, user_id: int | str, username: str | None = None,
                             first_name: str | None = None, ts: float | None = None, count: int = 1) -> None:
        """Record `count` interactions. Fast upsert; safe to call on every update."""
        count = max(1, int(count))
        uid = str(user_id)
        if not uid or uid in ("0", "None"):
            return
        now = float(ts if ts is not None else time.time())
        day = datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m-%d")
        uname = (username or "").strip().lstrip("@") or None
        fname = (first_name or "").strip() or None
        with self._lock:
            self.conn.execute(
                "INSERT INTO bot_users(user_id, username, first_name, first_seen, last_seen, interaction_count) "
                "VALUES(?,?,?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET "
                "username=COALESCE(excluded.username, bot_users.username), "
                "first_name=COALESCE(excluded.first_name, bot_users.first_name), "
                "first_seen=MIN(bot_users.first_seen, excluded.first_seen), "
                "last_seen=MAX(bot_users.last_seen, excluded.last_seen), "
                "interaction_count=bot_users.interaction_count+?",
                (uid, uname, fname, now, now, count, count))
            self.conn.execute(
                "INSERT INTO user_daily_activity(user_id, day, interactions) VALUES(?,?,?) "
                "ON CONFLICT(user_id, day) DO UPDATE SET interactions=user_daily_activity.interactions+?",
                (uid, day, count, count))
            self.conn.commit()

    def _backfill_user_activity(self) -> None:
        """One-time idempotent backfill of historical users from keys, orders, cycles, loops and settings."""
        if self.conn.execute("SELECT 1 FROM settings WHERE key='analytics_backfill_v1'").fetchone():
            return
        seen: dict[str, list[float]] = {}

        def add(uid, ts) -> None:
            uid = str(uid or "").strip()
            if not uid or uid == "0" or not uid.isdigit():
                return
            try:
                t = float(ts) if ts is not None else 0.0
            except (TypeError, ValueError):
                t = 0.0
            seen.setdefault(uid, []).append(t)

        for r in self.conn.execute("SELECT user_id, connected_at, updated_at FROM users"):
            add(r["user_id"], r["connected_at"])
            add(r["user_id"], r["updated_at"])
        for r in self.conn.execute("SELECT user_id, created_at, updated_at FROM orders"):
            add(r["user_id"], r["created_at"])
            add(r["user_id"], r["updated_at"])
        for r in self.conn.execute("SELECT user_id, created_at FROM cycles"):
            add(r["user_id"], r["created_at"])
        for r in self.conn.execute("SELECT user_id, updated_at FROM auto_loops"):
            add(r["user_id"], r["updated_at"])
        for r in self.conn.execute("SELECT key FROM settings WHERE key LIKE 'u:%'"):
            parts = r["key"].split(":", 2)
            if len(parts) == 3:
                add(parts[1], None)
        for uid, stamps in seen.items():
            stamps = [t for t in stamps if t > 0]
            first = min(stamps) if stamps else 0.0
            last = max(stamps) if stamps else 0.0
            self.conn.execute(
                "INSERT INTO bot_users(user_id, first_seen, last_seen, interaction_count) VALUES(?,?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET first_seen=MIN(bot_users.first_seen, excluded.first_seen), "
                "last_seen=MAX(bot_users.last_seen, excluded.last_seen)",
                (uid, first, last, max(1, len(stamps))))
            days: dict[str, int] = {}
            for t in stamps:
                d = datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%d")
                days[d] = days.get(d, 0) + 1
            for d, n in days.items():
                self.conn.execute(
                    "INSERT OR IGNORE INTO user_daily_activity(user_id, day, interactions) VALUES(?,?,?)",
                    (uid, d, n))
        self.conn.execute("INSERT OR REPLACE INTO settings(key, value) VALUES('analytics_backfill_v1', ?)",
                          (str(time.time()),))

    def user_analytics(self, now_ts: float | None = None) -> dict:
        from datetime import timedelta
        now = float(now_ts if now_ts is not None else time.time())
        today_start = datetime.fromtimestamp(now, timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        today = today_start.strftime("%Y-%m-%d")

        def day_n(n: int) -> str:
            return (today_start - timedelta(days=n)).strftime("%Y-%m-%d")

        with self._lock:
            c = self.conn

            def one(sql: str, args: tuple = ()) -> int:
                return int(c.execute(sql, args).fetchone()[0] or 0)

            out: dict = {}
            out["dau_today"] = one("SELECT COUNT(DISTINCT user_id) FROM user_daily_activity WHERE day=?", (today,))
            out["dau_24h"] = one("SELECT COUNT(*) FROM bot_users WHERE last_seen>=? AND last_seen<=?",
                                 (now - 86400, now))
            out["wau_7d"] = one("SELECT COUNT(DISTINCT user_id) FROM user_daily_activity WHERE day>=? AND day<=?",
                                (day_n(6), today))
            out["mau_30d"] = one("SELECT COUNT(DISTINCT user_id) FROM user_daily_activity WHERE day>=? AND day<=?",
                                 (day_n(29), today))
            out["wau_rolling"] = one("SELECT COUNT(*) FROM bot_users WHERE last_seen>=?", (now - 7 * 86400,))
            out["mau_rolling"] = one("SELECT COUNT(*) FROM bot_users WHERE last_seen>=?", (now - 30 * 86400,))
            out["total_users"] = one("SELECT COUNT(*) FROM bot_users")
            out["new_today"] = one("SELECT COUNT(*) FROM bot_users WHERE first_seen>=? AND first_seen<=?",
                                   (today_start.timestamp(), now))
            out["new_7d"] = one("SELECT COUNT(*) FROM bot_users WHERE first_seen>=? AND first_seen<=?",
                                (now - 7 * 86400, now))
            out["new_30d"] = one("SELECT COUNT(*) FROM bot_users WHERE first_seen>=? AND first_seen<=?",
                                 (now - 30 * 86400, now))
            out["connected_keys"] = one("SELECT COUNT(*) FROM users")
            out["live_confirmed_users"] = one(
                "SELECT COUNT(*) FROM settings WHERE key LIKE 'u:%:live_confirmed' AND value='1'")
            out["active_loops"] = one("SELECT COUNT(*) FROM auto_loops WHERE active=1")
            breakdown = []
            for n in range(6, -1, -1):
                d = day_n(n)
                row = c.execute("SELECT COUNT(DISTINCT user_id), COALESCE(SUM(interactions),0) "
                                "FROM user_daily_activity WHERE day=?", (d,)).fetchone()
                breakdown.append({"day": d, "unique_users": int(row[0] or 0), "interactions": int(row[1] or 0)})
            out["daily_breakdown"] = breakdown
            out["recent_users"] = [dict(r) for r in c.execute(
                "SELECT user_id, username, first_name, first_seen, last_seen, interaction_count FROM bot_users "
                "ORDER BY last_seen DESC LIMIT 10").fetchall()]
            out["now"] = now
            return out


    # ---------------- referrals ----------------
    def _referral_code_locked(self, uid: str) -> str:
        row = self.conn.execute("SELECT code FROM referral_codes WHERE user_id=?", (uid,)).fetchone()
        if row:
            return str(row["code"])
        now = time.time()
        for _ in range(50):
            code = "".join(secrets.choice(_REFERRAL_ALPHABET) for _ in range(8))
            try:
                self.conn.execute(
                    "INSERT INTO referral_codes(user_id, code, created_at, updated_at) VALUES(?,?,?,?)",
                    (uid, code, now, now))
                self.conn.commit()
                return code
            except _INTEGRITY_ERRORS:
                self.conn.rollback()
                row = self.conn.execute("SELECT code FROM referral_codes WHERE user_id=?", (uid,)).fetchone()
                if row:
                    return str(row["code"])
        raise RuntimeError("could not generate a unique referral code")

    def get_or_create_referral_code(self, user_id: int | str) -> str:
        """Return the user's referral code, creating a short random one on first use."""
        with self._lock:
            return self._referral_code_locked(str(user_id))

    def get_referral_code(self, user_id: int | str) -> str | None:
        with self._lock:
            row = self.conn.execute("SELECT code FROM referral_codes WHERE user_id=?", (str(user_id),)).fetchone()
        return str(row["code"]) if row else None

    def find_referrer_by_code(self, code: str) -> str | None:
        c = str(code or "").strip()
        if not c:
            return None
        with self._lock:
            row = self.conn.execute("SELECT user_id FROM referral_codes WHERE code=? COLLATE NOCASE", (c,)).fetchone()
        return str(row["user_id"]) if row else None

    def set_referral_code(self, user_id: int | str, custom_code: str) -> str:
        """Set a custom referral code. Raises ReferralCodeError if invalid, reserved or taken.

        A user may change the casing of their own code. Earlier attributions keep the code that
        was used at the time (stored in referrals.code_used).
        """
        uid = str(user_id)
        c = validate_referral_code(custom_code)
        with self._lock:
            self._referral_code_locked(uid)
            row = self.conn.execute("SELECT user_id FROM referral_codes WHERE code=? COLLATE NOCASE", (c,)).fetchone()
            if row and str(row["user_id"]) != uid:
                raise ReferralCodeError(f'"{c}" is already taken. Please choose a different code.')
            try:
                self.conn.execute("UPDATE referral_codes SET code=?, updated_at=? WHERE user_id=?",
                                  (c, time.time(), uid))
                self.conn.commit()
            except _INTEGRITY_ERRORS:
                self.conn.rollback()
                raise ReferralCodeError(f'"{c}" is already taken. Please choose a different code.') from None
        return c

    def get_referrer_of(self, user_id: int | str) -> dict | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM referrals WHERE referred_user_id=?", (str(user_id),)).fetchone()
        return dict(row) if row else None

    def record_referral(self, referred_user_id: int | str, code: str) -> dict:
        """First-touch attribution of a user to the owner of the given code.

        Returns {"status": ..., "referrer_user_id": ..., "code": ...} where status is one of
        "attributed", "already_attributed", "self_referral", "unknown_code", "invalid".
        Never overwrites an existing attribution and never raises for bad input.
        """
        uid = str(referred_user_id or "").strip()
        c = str(code or "").strip()
        if not uid or uid in ("0", "None") or not c or len(c) > 64:
            return {"status": "invalid", "referrer_user_id": None, "code": c}
        with self._lock:
            row = self.conn.execute("SELECT user_id, code FROM referral_codes WHERE code=? COLLATE NOCASE",
                                    (c,)).fetchone()
            if not row:
                return {"status": "unknown_code", "referrer_user_id": None, "code": c}
            referrer = str(row["user_id"])
            used = str(row["code"])
            if referrer == uid:
                return {"status": "self_referral", "referrer_user_id": referrer, "code": used}
            existing = self.conn.execute("SELECT referrer_user_id FROM referrals WHERE referred_user_id=?",
                                         (uid,)).fetchone()
            if existing:
                return {"status": "already_attributed", "referrer_user_id": str(existing["referrer_user_id"]),
                        "code": used}
            try:
                self.conn.execute(
                    "INSERT INTO referrals(referred_user_id, referrer_user_id, code_used, created_at) VALUES(?,?,?,?)",
                    (uid, referrer, used, time.time()))
                self.conn.commit()
            except _INTEGRITY_ERRORS:
                self.conn.rollback()
                existing = self.conn.execute("SELECT referrer_user_id FROM referrals WHERE referred_user_id=?",
                                             (uid,)).fetchone()
                return {"status": "already_attributed",
                        "referrer_user_id": str(existing["referrer_user_id"]) if existing else None, "code": used}
        return {"status": "attributed", "referrer_user_id": referrer, "code": used}

    def _referred_metrics_locked(self, referred_ids: list[str]) -> dict:
        connected = 0
        active = 0
        volume = Decimal(0)
        for rid in referred_ids:
            if self.conn.execute("SELECT 1 FROM users WHERE user_id=?", (rid,)).fetchone():
                connected += 1
            rows = self.conn.execute(
                "SELECT filled_qty, avg_price, price FROM orders WHERE user_id=? AND mode='live' "
                "AND CAST(filled_qty AS REAL) > 0", (rid,)).fetchall()
            if rows:
                active += 1
                for o in rows:
                    volume += _live_fill_notional(o)
        return {"connected_count": connected, "active_traders": active, "total_referred_volume": volume}

    def get_referral_stats(self, user_id: int | str, recent_limit: int = 5) -> dict:
        uid = str(user_id)
        with self._lock:
            code = self._referral_code_locked(uid)
            rows = self.conn.execute(
                "SELECT r.referred_user_id, r.referred_user_id AS user_id, r.code_used, r.created_at, b.username, b.first_name "
                "FROM referrals r LEFT JOIN bot_users b ON b.user_id = r.referred_user_id "
                "WHERE r.referrer_user_id=? ORDER BY r.created_at DESC", (uid,)).fetchall()
            ids = [str(r["referred_user_id"]) for r in rows]
            m = self._referred_metrics_locked(ids)
            week_ago = time.time() - 7 * 86400
            recent_7d = sum(1 for r in rows if float(r["created_at"] or 0) >= week_ago)
        return {
            "user_id": uid,
            "code": code,
            "invited_count": len(ids),
            "connected_count": m["connected_count"],
            "active_traders": m["active_traders"],
            "total_referred_volume": m["total_referred_volume"],
            "recent_count_7d": recent_7d,
            "recent_referrals": [dict(r) for r in rows[:max(0, int(recent_limit))]],
        }

    def get_top_referrers(self, limit: int = 5) -> dict:
        with self._lock:
            total = int(self.conn.execute("SELECT COUNT(*) FROM referrals").fetchone()[0] or 0)
            referrers = int(self.conn.execute("SELECT COUNT(DISTINCT referrer_user_id) FROM referrals").fetchone()[0] or 0)
            groups = self.conn.execute(
                "SELECT referrer_user_id, COUNT(*) AS n FROM referrals GROUP BY referrer_user_id").fetchall()
            out = []
            for g in groups:
                rid = str(g["referrer_user_id"])
                ids = [str(r["referred_user_id"]) for r in self.conn.execute(
                    "SELECT referred_user_id FROM referrals WHERE referrer_user_id=?", (rid,)).fetchall()]
                m = self._referred_metrics_locked(ids)
                code_row = self.conn.execute("SELECT code FROM referral_codes WHERE user_id=?", (rid,)).fetchone()
                u = self.conn.execute("SELECT username, first_name FROM bot_users WHERE user_id=?", (rid,)).fetchone()
                out.append({
                    "user_id": rid,
                    "username": u["username"] if u else None,
                    "first_name": u["first_name"] if u else None,
                    "code": str(code_row["code"]) if code_row else None,
                    "invited_count": len(ids),
                    "connected_count": m["connected_count"],
                    "active_traders": m["active_traders"],
                    "referred_volume": m["total_referred_volume"],
                })
        out.sort(key=lambda x: (-x["invited_count"], -x["referred_volume"], x["user_id"]))
        return {"total_referred_users": total, "total_referrers": referrers,
                "top_referrers": out[:max(0, int(limit))]}



    # ---------------- user preferences (leaderboard privacy, alerts, daily recap, presets, custom buttons) ----------------
    def get_user_preferences(self, user_id: int | str) -> dict:
        uid = str(user_id)
        with self._lock:
            row = self.conn.execute(
                "SELECT user_id, leaderboard_public, loop_alerts, daily_recap, recap_last_sent_day, "
                "active_preset, inventory_skew_enabled, menu_layout, menu_buttons_json, quick_sizes_json, "
                "auto_rotate_top_n, updated_at FROM user_preferences WHERE user_id=?",
                (uid,)).fetchone()
        if not row:
            return {
                "user_id": uid,
                "leaderboard_public": False,
                "loop_alerts": True,
                "daily_recap": True,
                "recap_last_sent_day": None,
                "active_preset": None,
                "inventory_skew_enabled": True,
                "menu_layout": DEFAULT_MENU_LAYOUT,
                "menu_buttons": list(MENU_LAYOUT_PRESETS[DEFAULT_MENU_LAYOUT]),
                "quick_sizes": list(DEFAULT_QUICK_SIZES),
                "auto_rotate_top_n": DEFAULT_AUTO_ROTATE_TOP_N,
                "updated_at": 0.0,
            }
        skew_val = row["inventory_skew_enabled"]
        layout = (row["menu_layout"] or DEFAULT_MENU_LAYOUT).strip().lower()
        if layout not in (*MENU_LAYOUT_PRESETS.keys(), "custom"):
            layout = DEFAULT_MENU_LAYOUT
        menu_btns = _normalize_menu_buttons(row["menu_buttons_json"], layout=layout)
        quick_sizes = _normalize_quick_sizes(row["quick_sizes_json"])
        rot_n = _normalize_rotate_top_n(row["auto_rotate_top_n"])
        return {
            "user_id": uid,
            "leaderboard_public": bool(row["leaderboard_public"]),
            "loop_alerts": bool(row["loop_alerts"]),
            "daily_recap": bool(row["daily_recap"]),
            "recap_last_sent_day": row["recap_last_sent_day"],
            "active_preset": row["active_preset"],
            "inventory_skew_enabled": True if skew_val is None else bool(skew_val),
            "menu_layout": layout,
            "menu_buttons": menu_btns,
            "quick_sizes": quick_sizes,
            "auto_rotate_top_n": rot_n,
            "updated_at": float(row["updated_at"] or 0.0),
        }

    def set_user_preferences(self, user_id: int | str, **fields) -> dict:
        uid = str(user_id)
        cur = self.get_user_preferences(uid)
        lb_pub = int(bool(fields["leaderboard_public"])) if "leaderboard_public" in fields else int(cur["leaderboard_public"])
        loop_al = int(bool(fields["loop_alerts"])) if "loop_alerts" in fields else int(cur["loop_alerts"])
        recap = int(bool(fields["daily_recap"])) if "daily_recap" in fields else int(cur["daily_recap"])
        last_day = fields["recap_last_sent_day"] if "recap_last_sent_day" in fields else cur["recap_last_sent_day"]
        preset = fields["active_preset"] if "active_preset" in fields else cur["active_preset"]
        inv_skew = int(bool(fields["inventory_skew_enabled"])) if "inventory_skew_enabled" in fields else int(cur["inventory_skew_enabled"])
        layout = str(fields["menu_layout"]).strip().lower() if "menu_layout" in fields and fields["menu_layout"] else cur["menu_layout"]
        if layout not in (*MENU_LAYOUT_PRESETS.keys(), "custom"):
            layout = DEFAULT_MENU_LAYOUT
        if "menu_buttons" in fields:
            menu_btns = _normalize_menu_buttons(fields["menu_buttons"], layout=layout)
        elif "menu_layout" in fields and layout in MENU_LAYOUT_PRESETS:
            menu_btns = list(MENU_LAYOUT_PRESETS[layout])
        else:
            menu_btns = list(cur["menu_buttons"])
        if "quick_sizes" in fields:
            q_sizes = _normalize_quick_sizes(fields["quick_sizes"])
        else:
            q_sizes = list(cur["quick_sizes"])
        rot_n = _normalize_rotate_top_n(fields["auto_rotate_top_n"]) if "auto_rotate_top_n" in fields else int(cur["auto_rotate_top_n"])
        now = time.time()
        with self._lock:
            self.conn.execute(
                "INSERT INTO user_preferences(user_id, leaderboard_public, loop_alerts, daily_recap, "
                "recap_last_sent_day, active_preset, inventory_skew_enabled, menu_layout, menu_buttons_json, "
                "quick_sizes_json, auto_rotate_top_n, updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET "
                "leaderboard_public=excluded.leaderboard_public, loop_alerts=excluded.loop_alerts, "
                "daily_recap=excluded.daily_recap, recap_last_sent_day=excluded.recap_last_sent_day, "
                "active_preset=excluded.active_preset, inventory_skew_enabled=excluded.inventory_skew_enabled, "
                "menu_layout=excluded.menu_layout, menu_buttons_json=excluded.menu_buttons_json, "
                "quick_sizes_json=excluded.quick_sizes_json, auto_rotate_top_n=excluded.auto_rotate_top_n, "
                "updated_at=excluded.updated_at",
                (uid, lb_pub, loop_al, recap, last_day, preset, inv_skew, layout,
                 json.dumps(menu_btns), json.dumps(q_sizes), rot_n, now))
            self.conn.commit()
        return self.get_user_preferences(uid)

    def get_menu_buttons(self, user_id: int | str) -> list[str]:
        return list(self.get_user_preferences(user_id)["menu_buttons"])

    def toggle_menu_button(self, user_id: int | str, key: str) -> tuple[bool, dict]:
        k = (key or "").strip().lower()
        if k not in MENU_OPTIONAL_KEYS:
            raise ValueError(f"Unknown menu button: {key!r}")
        cur = list(self.get_menu_buttons(user_id))
        if k in cur:
            cur.remove(k)
            enabled = False
        else:
            cur.append(k)
            enabled = True
        prefs = self.set_user_preferences(user_id, menu_buttons=cur, menu_layout="custom")
        return enabled, prefs

    def apply_menu_layout(self, user_id: int | str, layout: str) -> dict:
        lay = (layout or DEFAULT_MENU_LAYOUT).strip().lower()
        if lay == "default":
            lay = DEFAULT_MENU_LAYOUT
        if lay not in MENU_LAYOUT_PRESETS:
            raise ValueError(f"Unknown menu layout: {layout!r}")
        return self.set_user_preferences(user_id, menu_layout=lay, menu_buttons=list(MENU_LAYOUT_PRESETS[lay]))

    def get_quick_sizes(self, user_id: int | str) -> list[Decimal]:
        return [_dec(x) for x in self.get_user_preferences(user_id)["quick_sizes"]]

    def set_quick_sizes(self, user_id: int | str, sizes: list[Decimal] | list[str]) -> dict:
        norm = [format(_dec(s).normalize(), "f") for s in sizes]
        return self.set_user_preferences(user_id, quick_sizes=norm)

    def get_auto_rotate_top_n(self, user_id: int | str) -> int:
        return int(self.get_user_preferences(user_id)["auto_rotate_top_n"])

    def set_auto_rotate_top_n(self, user_id: int | str, top_n: int) -> dict:
        return self.set_user_preferences(user_id, auto_rotate_top_n=_normalize_rotate_top_n(top_n))

    def list_recap_targets(self, day_str: str) -> list[dict]:
        """Return users with a saved notify_chat_id who have daily_recap enabled and haven't been sent today's recap."""
        targets: list[dict] = []
        seen: set[str] = set()
        with self._lock:
            rows = self.conn.execute(
                "SELECT key, value FROM settings WHERE key='notify_chat_id' OR key LIKE 'u:%:notify_chat_id'"
            ).fetchall()
            owner_id = self.get_setting("owner_id")
            for r in rows:
                k = str(r["key"])
                chat_id = str(r["value"] or "").strip()
                if not chat_id:
                    continue
                if k == "notify_chat_id":
                    uid = str(owner_id) if owner_id else "0"
                else:
                    parts = k.split(":")
                    if len(parts) != 3:
                        continue
                    uid = parts[1]
                if uid in seen:
                    continue
                seen.add(uid)
                prefs = self.get_user_preferences(uid)
                if not prefs["daily_recap"]:
                    continue
                if prefs["recap_last_sent_day"] == day_str:
                    continue
                targets.append({"user_id": uid, "chat_id": chat_id, "prefs": prefs})
        return targets

    # ---------------- public leaderboard ----------------
    def _lb_display_name_locked(self, uid: str) -> tuple[str, bool]:
        pref = self.conn.execute(
            "SELECT leaderboard_public FROM user_preferences WHERE user_id=?", (uid,)).fetchone()
        is_pub = bool(pref["leaderboard_public"]) if pref else False
        if is_pub:
            u = self.conn.execute("SELECT username, first_name FROM bot_users WHERE user_id=?", (uid,)).fetchone()
            if u and u["username"]:
                return f"@{str(u['username']).lstrip('@')}", True
            if u and u["first_name"]:
                return str(u["first_name"]), True
        return anonymized_handle(uid), is_pub

    def get_volume_leaderboard(self, timeframe: str = "all", limit: int = 10,
                               caller_user_id: int | str | None = None,
                               now: float | None = None) -> dict:
        tf, since = _timeframe_since(timeframe, now=now)
        with self._lock:
            q = ("SELECT user_id, filled_qty, avg_price, price, created_at FROM orders "
                 "WHERE mode='live' AND CAST(filled_qty AS REAL) > 0")
            args: list = []
            if since is not None:
                q += " AND created_at >= ?"
                args.append(float(since))
            rows = self.conn.execute(q, args).fetchall()
            totals: dict[str, dict] = {}
            for r in rows:
                uid = str(r["user_id"])
                notional = _live_fill_notional(r)
                if notional <= 0:
                    continue
                acc = totals.setdefault(uid, {"live_volume": Decimal(0), "fills": 0})
                acc["live_volume"] += notional
                acc["fills"] += 1
            ranked = []
            for uid, acc in totals.items():
                name, is_pub = self._lb_display_name_locked(uid)
                ranked.append({
                    "user_id": uid,
                    "display_name": name,
                    "is_public": is_pub,
                    "live_volume": acc["live_volume"],
                    "fills": acc["fills"],
                })
            ranked.sort(key=lambda x: (-x["live_volume"], -x["fills"], x["user_id"]))
            for idx, item in enumerate(ranked, 1):
                item["rank"] = idx

            caller_entry = None
            if caller_user_id is not None:
                cuid = str(caller_user_id)
                for item in ranked:
                    if item["user_id"] == cuid:
                        caller_entry = dict(item)
                        break
                if caller_entry is None:
                    cname, cpub = self._lb_display_name_locked(cuid)
                    caller_entry = {
                        "rank": None,
                        "user_id": cuid,
                        "display_name": cname,
                        "is_public": cpub,
                        "live_volume": Decimal(0),
                        "fills": 0,
                    }
        return {
            "view": "volume",
            "timeframe": tf,
            "entries": ranked[:max(0, int(limit))],
            "total_traders": len(ranked),
            "caller": caller_entry,
        }

    def get_referral_leaderboard(self, timeframe: str = "all", limit: int = 10,
                                 caller_user_id: int | str | None = None,
                                 now: float | None = None) -> dict:
        tf, since = _timeframe_since(timeframe, now=now)
        with self._lock:
            groups = self.conn.execute(
                "SELECT referrer_user_id FROM referrals GROUP BY referrer_user_id").fetchall()
            ranked = []
            for g in groups:
                rid = str(g["referrer_user_id"])
                ref_ids = [str(r["referred_user_id"]) for r in self.conn.execute(
                    "SELECT referred_user_id FROM referrals WHERE referrer_user_id=?", (rid,)).fetchall()]
                active = 0
                vol = Decimal(0)
                for ref_uid in ref_ids:
                    q = ("SELECT filled_qty, avg_price, price FROM orders "
                         "WHERE user_id=? AND mode='live' AND CAST(filled_qty AS REAL) > 0")
                    args: list = [ref_uid]
                    if since is not None:
                        q += " AND created_at >= ?"
                        args.append(float(since))
                    orows = self.conn.execute(q, args).fetchall()
                    user_vol = Decimal(0)
                    for o in orows:
                        user_vol += _live_fill_notional(o)
                    if user_vol > 0:
                        active += 1
                        vol += user_vol
                name, is_pub = self._lb_display_name_locked(rid)
                ranked.append({
                    "user_id": rid,
                    "display_name": name,
                    "is_public": is_pub,
                    "referred_volume": vol,
                    "active_traders": active,
                    "invited_count": len(ref_ids),
                })
            ranked.sort(key=lambda x: (-x["referred_volume"], -x["active_traders"], -x["invited_count"], x["user_id"]))
            for idx, item in enumerate(ranked, 1):
                item["rank"] = idx

            caller_entry = None
            if caller_user_id is not None:
                cuid = str(caller_user_id)
                for item in ranked:
                    if item["user_id"] == cuid:
                        caller_entry = dict(item)
                        break
                if caller_entry is None:
                    cname, cpub = self._lb_display_name_locked(cuid)
                    caller_entry = {
                        "rank": None,
                        "user_id": cuid,
                        "display_name": cname,
                        "is_public": cpub,
                        "referred_volume": Decimal(0),
                        "active_traders": 0,
                        "invited_count": 0,
                    }
        return {
            "view": "referrals",
            "timeframe": tf,
            "entries": ranked[:max(0, int(limit))],
            "total_referrers": len(ranked),
            "caller": caller_entry,
        }



    # ---------------- execution quality telemetry & CSV export ----------------
    def execution_telemetry(self, mode: str = "live", timeframe: str = "all",
                            user_id: str | None = None, now: float | None = None) -> dict:
        """Compute execution quality metrics from real orders & cycles history."""
        tf_norm, since = _timeframe_since(timeframe, now)
        with self._lock:
            o_q = "SELECT * FROM orders WHERE mode=?"
            o_args: list = [mode]
            if user_id is not None:
                o_q += " AND user_id=?"
                o_args.append(str(user_id))
            if since is not None:
                o_q += " AND COALESCE(updated_at, created_at) >= ?"
                o_args.append(float(since))
            order_rows = [dict(r) for r in self.conn.execute(o_q, o_args).fetchall()]

            c_q = "SELECT * FROM cycles WHERE mode=?"
            c_args: list = [mode]
            if user_id is not None:
                c_q += " AND user_id=?"
                c_args.append(str(user_id))
            if since is not None:
                c_q += " AND created_at >= ?"
                c_args.append(float(since))
            cycle_rows = [dict(r) for r in self.conn.execute(c_q, c_args).fetchall()]

        total_fills = 0
        maker_fills = 0
        taker_fills = 0
        mixed_fills = 0
        total_vol = Decimal(0)
        maker_vol = Decimal(0)
        taker_vol = Decimal(0)
        order_requotes = 0

        for o in order_rows:
            try:
                order_requotes += max(0, int(o.get("requote_count") or 0))
            except (TypeError, ValueError):
                pass
            fq = _dec(o.get("filled_qty"))
            if fq <= 0:
                continue
            px = _dec(o.get("avg_price") or o.get("price"))
            notional = fq * px
            total_fills += 1
            total_vol += notional
            m_part = _maker_part(o, notional)
            t_part = max(notional - m_part, Decimal(0))
            maker_vol += m_part
            taker_vol += t_part
            liq = (o.get("liquidity") or "").lower()
            if liq == "maker" or (not liq and m_part > 0 and t_part == 0):
                maker_fills += 1
            elif liq == "mixed" or (m_part > 0 and t_part > 0):
                mixed_fills += 1
            else:
                taker_fills += 1

        spreads: list[Decimal] = []
        cycle_requotes = 0
        for c in cycle_rows:
            try:
                cycle_requotes += max(0, int(c.get("requote_count") or 0))
            except (TypeError, ValueError):
                pass
            sp_raw = c.get("spread_bps")
            if sp_raw is not None and str(sp_raw).strip() != "":
                try:
                    spreads.append(Decimal(str(sp_raw)))
                    continue
                except Exception:  # noqa: BLE001
                    pass
            bp = _dec(c.get("buy_price"))
            sp = _dec(c.get("sell_price"))
            if bp > 0 and sp > 0:
                spreads.append(((sp - bp) / bp) * Decimal("10000"))

        total_requotes = max(order_requotes, cycle_requotes)
        maker_fill_rate_pct = (Decimal(maker_fills) / Decimal(total_fills) * Decimal(100)) if total_fills > 0 else None
        maker_volume_pct = (maker_vol / total_vol * Decimal(100)) if total_vol > 0 else None
        avg_spread_bps = (sum(spreads, Decimal(0)) / Decimal(len(spreads))) if spreads else None
        requote_ratio = (Decimal(total_requotes) / Decimal(total_fills)) if total_fills > 0 else None

        est_points_actual = maker_vol * Decimal(3) + taker_vol * Decimal(1)
        est_points_taker = total_vol * Decimal(1)
        est_points_gain = est_points_actual - est_points_taker
        eff_mult = (est_points_actual / total_vol) if total_vol > 0 else None

        return {
            "mode": mode,
            "timeframe": tf_norm,
            "total_fills": total_fills,
            "maker_fills": maker_fills,
            "taker_fills": taker_fills,
            "mixed_fills": mixed_fills,
            "maker_fill_rate_pct": maker_fill_rate_pct,
            "maker_volume_pct": maker_volume_pct,
            "total_volume_usd": total_vol,
            "maker_volume_usd": maker_vol,
            "taker_volume_usd": taker_vol,
            "completed_cycles": len(spreads),
            "avg_spread_captured_bps": avg_spread_bps,
            "total_requotes": total_requotes,
            "requote_to_fill_ratio": requote_ratio,
            "est_points_actual": est_points_actual,
            "est_points_taker_only": est_points_taker,
            "est_points_gain": est_points_gain,
            "effective_multiplier": eff_mult,
        }

    def _export_rows_locked(self, user_id: str | None = None, scope: str = "live",
                            now: float | None = None) -> list[dict]:
        sc = (scope or "live").strip().lower()
        q = "SELECT * FROM orders WHERE CAST(filled_qty AS REAL) > 0"
        args: list = []
        if user_id is not None:
            q += " AND user_id=?"
            args.append(str(user_id))
        if sc == "live":
            q += " AND mode='live'"
        elif sc in ("30d", "month", "last30"):
            now_ts = float(now if now is not None else time.time())
            q += " AND COALESCE(updated_at, created_at) >= ?"
            args.append(now_ts - 30 * 86400.0)
        q += " ORDER BY COALESCE(updated_at, created_at) ASC, created_at ASC"
        return [dict(r) for r in self.conn.execute(q, args).fetchall()]

    def export_trade_counts(self, user_id: str | None = None, now: float | None = None) -> dict[str, int]:
        with self._lock:
            return {
                "live": len(self._export_rows_locked(user_id=user_id, scope="live", now=now)),
                "all": len(self._export_rows_locked(user_id=user_id, scope="all", now=now)),
                "30d": len(self._export_rows_locked(user_id=user_id, scope="30d", now=now)),
            }

    def export_trades_csv(self, user_id: str | None = None, scope: str = "live",
                          now: float | None = None) -> tuple[bytes, int, str]:
        """Generate a UTF-8 CSV of filled trades. Returns (csv_bytes, row_count, filename)."""
        now_ts = float(now if now is not None else time.time())
        day_tag = datetime.fromtimestamp(now_ts, tz=timezone.utc).strftime("%Y%m%d")
        filename = f"truemarket-trades-{day_tag}.csv"
        with self._lock:
            rows = self._export_rows_locked(user_id=user_id, scope=scope, now=now_ts)
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\n")
        writer.writerow([
            "timestamp_utc", "mode", "pair", "side", "order_type", "role_maker_taker",
            "price", "filled_qty", "notional_usd", "fee_usd", "realized_pnl_usd", "order_id",
        ])
        for o in rows:
            ts_val = o.get("updated_at") or o.get("created_at") or 0
            try:
                ts_iso = datetime.fromtimestamp(float(ts_val), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            except Exception:  # noqa: BLE001
                ts_iso = ""
            fq = _dec(o.get("filled_qty"))
            px = _dec(o.get("avg_price") or o.get("price"))
            notional = (fq * px).quantize(Decimal("0.0001")) if fq > 0 and px > 0 else Decimal(0)
            fee = _dec(o.get("fee"))
            pnl_raw = o.get("realized_pnl")
            pnl_s = str(pnl_raw) if pnl_raw is not None and str(pnl_raw).strip() != "" else ""
            role = (o.get("liquidity") or "").lower() or "unknown"
            writer.writerow([
                ts_iso,
                str(o.get("mode") or ""),
                str(o.get("symbol") or ""),
                str(o.get("side") or ""),
                str(o.get("type") or ""),
                role,
                str(o.get("avg_price") or o.get("price") or ""),
                str(o.get("filled_qty") or ""),
                format(notional.normalize(), "f"),
                format(fee.normalize(), "f"),
                pnl_s,
                str(o.get("id") or ""),
            ])
        return buf.getvalue().encode("utf-8"), len(rows), filename


class UserStore:
    """Strictly isolated per-user view over a shared Store."""

    def __init__(self, store: Store, user_id: str):
        self._store = store
        self.user_id = str(user_id)

    @property
    def backend(self) -> str:
        return self._store.backend

    def _k(self, key: str) -> str:
        return f"u:{self.user_id}:{key}"

    def get_setting(self, key: str, default: str | None = None) -> str | None:
        return self._store.get_setting(self._k(key), default)

    def set_setting(self, key: str, value: str) -> None:
        self._store.set_setting(self._k(key), value)

    def get_user_preferences(self, user_id: int | str | None = None) -> dict:
        return self._store.get_user_preferences(self.user_id if user_id is None else user_id)

    def set_user_preferences(self, user_id: int | str | None = None, **fields) -> dict:
        return self._store.set_user_preferences(self.user_id if user_id is None else user_id, **fields)

    def get_menu_buttons(self) -> list[str]:
        return self._store.get_menu_buttons(self.user_id)

    def toggle_menu_button(self, key: str) -> tuple[bool, dict]:
        return self._store.toggle_menu_button(self.user_id, key)

    def apply_menu_layout(self, layout: str) -> dict:
        return self._store.apply_menu_layout(self.user_id, layout)

    def get_quick_sizes(self) -> list[Decimal]:
        return self._store.get_quick_sizes(self.user_id)

    def set_quick_sizes(self, sizes: list[Decimal] | list[str]) -> dict:
        return self._store.set_quick_sizes(self.user_id, sizes)

    def get_auto_rotate_top_n(self) -> int:
        return self._store.get_auto_rotate_top_n(self.user_id)

    def set_auto_rotate_top_n(self, top_n: int) -> dict:
        return self._store.set_auto_rotate_top_n(self.user_id, top_n)

    def upsert_auto_loop(self, symbol: str, mode: str, usd_per_trade: str, delay_sec: float,
                         max_cycles: int = 0, cycles_done: int = 0, strategy: str = "maker",
                         position_qty: str = "0", buy_price: str | None = None,
                         chat_id: int | str | None = None, active: int = 1,
                         rotate_top_n: int = 0, current_symbol: str | None = None) -> None:
        self._store.upsert_auto_loop(self.user_id, symbol, mode, usd_per_trade, delay_sec, max_cycles,
                                     cycles_done, strategy, position_qty, buy_price, chat_id, active,
                                     rotate_top_n=rotate_top_n, current_symbol=current_symbol)

    def delete_auto_loop(self, symbol: str) -> bool:
        return self._store.delete_auto_loop(self.user_id, symbol)

    def save_auto_loop(self, symbol: str, *, mode: str, usd_per_trade: str, delay_sec: float,
                       max_cycles: int = 0, cycles_done: int = 0, strategy: str = "maker",
                       position_qty: str = "0", buy_price: str | None = None,
                       chat_id: int | str | None = None, active: int = 1,
                       rotate_top_n: int = 0, current_symbol: str | None = None) -> None:
        self.upsert_auto_loop(symbol, mode, usd_per_trade, delay_sec, max_cycles, cycles_done,
                              strategy, position_qty, buy_price, chat_id, active,
                              rotate_top_n=rotate_top_n, current_symbol=current_symbol)

    def remove_auto_loop(self, symbol: str) -> bool:
        return self._store.delete_auto_loop(self.user_id, symbol)

    def get_auto_loops(self, active_only: bool = False) -> list[dict]:
        return self._store.list_auto_loops(user_id=self.user_id, active_only=active_only)

    def list_auto_loops(self, active_only: bool = False) -> list[dict]:
        return self._store.list_auto_loops(user_id=self.user_id, active_only=active_only)

    def insert_order(self, **o) -> None:
        o["user_id"] = self.user_id
        self._store.insert_order(**o)

    def adopt_history_from_same_key(self) -> dict:
        return self._store.adopt_history_from_same_key(self.user_id)

    def update_order(self, order_id: str, **fields) -> None:
        self._store.update_order(order_id, user_id=self.user_id, **fields)

    def set_updated_at(self, order_id: str, ts: float) -> None:
        self._store.set_updated_at(order_id, ts, user_id=self.user_id)

    def list_orders_for_sync(self) -> list[dict]:
        return self._store.list_orders_for_sync(user_id=self.user_id)

    def order_owners(self, order_ids: list[str]) -> dict[str, str]:
        return self._store.order_owners(order_ids)

    def insert_orders_bulk(self, rows: list[dict]) -> None:
        self._store.insert_orders_bulk(rows, user_id=self.user_id)

    def update_orders_bulk(self, updates: list[tuple[str, dict]]) -> None:
        self._store.update_orders_bulk(updates, user_id=self.user_id)

    def get_order(self, order_id: str) -> dict | None:
        return self._store.get_order(order_id, user_id=self.user_id)

    def list_orders(self, mode: str | None = None, status: str | None = None, symbol: str | None = None,
                    limit: int = 500) -> list[dict]:
        return self._store.list_orders(mode=mode, status=status, symbol=symbol, limit=limit, user_id=self.user_id)

    def filled_orders_chrono(self, mode: str) -> list[dict]:
        return self._store.filled_orders_chrono(mode, user_id=self.user_id)

    def performance_stats(self, mode: str, timeframe: str = "all", now: float | None = None) -> dict:
        return self._store.performance_stats(mode, timeframe, user_id=self.user_id, now=now)

    def insert_cycle(self, **c) -> int:
        c["user_id"] = self.user_id
        return self._store.insert_cycle(**c)

    def list_cycles(self, mode: str, limit: int = 10) -> list[dict]:
        return self._store.list_cycles(mode, limit=limit, user_id=self.user_id)

    def execution_telemetry(self, mode: str = "live", timeframe: str = "all", now: float | None = None) -> dict:
        return self._store.execution_telemetry(mode=mode, timeframe=timeframe, user_id=self.user_id, now=now)

    def export_trade_counts(self, now: float | None = None) -> dict[str, int]:
        return self._store.export_trade_counts(user_id=self.user_id, now=now)

    def export_trades_csv(self, scope: str = "live", now: float | None = None) -> tuple[bytes, int, str]:
        return self._store.export_trades_csv(user_id=self.user_id, scope=scope, now=now)
