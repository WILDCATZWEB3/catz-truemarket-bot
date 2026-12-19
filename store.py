"""SQLite storage (WAL mode) for per-user orders, fills, auto cycles, settings and encrypted API keys."""
from __future__ import annotations

import base64
import hashlib
import sqlite3
import threading
import time
from pathlib import Path

from cryptography.fernet import Fernet, InvalidToken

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
  liquidity TEXT,                  -- maker | taker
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
"""


def _fernet(secret: str) -> Fernet:
    if not secret:
        raise ValueError("encryption secret is required")
    digest = hashlib.sha256(f"{secret}|truemarket-user-keys-v1".encode("utf-8")).digest()
    return Fernet(base64.urlsafe_b64encode(digest))


class Store:
    def __init__(self, path: str | Path):
        self.path = str(path)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(self.path, check_same_thread=False, timeout=30)
        self.conn.row_factory = sqlite3.Row
        with self._lock:
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
            self.conn.executescript(SCHEMA)
            self._migrate()
            self.conn.commit()

    def _migrate(self) -> None:
        for tbl in ("orders", "cycles"):
            cols = {r["name"] for r in self.conn.execute(f"PRAGMA table_info({tbl})").fetchall()}
            if "user_id" not in cols:
                self.conn.execute(f"ALTER TABLE {tbl} ADD COLUMN user_id TEXT NOT NULL DEFAULT '0'")
        cols = {r["name"] for r in self.conn.execute("PRAGMA table_info(orders)").fetchall()}
        if "maker_notional" not in cols:
            self.conn.execute("ALTER TABLE orders ADD COLUMN maker_notional TEXT")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_orders_user_mode ON orders(user_id, mode, created_at)")
        self.conn.execute("CREATE INDEX IF NOT EXISTS idx_cycles_user_mode ON cycles(user_id, mode, id)")

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def for_user(self, user_id: int | str) -> UserStore:
        return UserStore(self, str(user_id))

    # settings (global, or prefixed by UserStore)
    def get_setting(self, key: str, default: str | None = None) -> str | None:
        with self._lock:
            row = self.conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

    def set_setting(self, key: str, value: str) -> None:
        with self._lock:
            self.conn.execute("INSERT INTO settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                              (key, str(value)))
            self.conn.commit()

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

    def load_user_key(self, user_id: int | str, secret: str) -> tuple[str, str] | None:
        uid = str(user_id)
        with self._lock:
            row = self.conn.execute("SELECT key_id, encrypted_key FROM users WHERE user_id=?", (uid,)).fetchone()
        if not row:
            return None
        try:
            raw = _fernet(secret).decrypt(row["encrypted_key"].encode("ascii")).decode("utf-8")
        except InvalidToken:
            return None
        return row["key_id"], raw

    def has_user_key(self, user_id: int | str) -> bool:
        with self._lock:
            row = self.conn.execute("SELECT 1 FROM users WHERE user_id=?", (str(user_id),)).fetchone()
        return row is not None

    def delete_user_key(self, user_id: int | str) -> bool:
        with self._lock:
            cur = self.conn.execute("DELETE FROM users WHERE user_id=?", (str(user_id),))
            self.conn.commit()
            return cur.rowcount > 0

    # orders
    def insert_order(self, **o) -> None:
        now = time.time()
        o.setdefault("user_id", "0")
        o["user_id"] = str(o["user_id"])
        o.setdefault("created_at", now)
        o["updated_at"] = now
        cols = ",".join(o)
        with self._lock:
            self.conn.execute(f"INSERT INTO orders({cols}) VALUES({','.join('?' * len(o))})", tuple(o.values()))
            self.conn.commit()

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


class UserStore:
    """Strictly isolated per-user view over a shared Store."""

    def __init__(self, store: Store, user_id: str):
        self._store = store
        self.user_id = str(user_id)

    def _k(self, key: str) -> str:
        return f"u:{self.user_id}:{key}"

    def get_setting(self, key: str, default: str | None = None) -> str | None:
        return self._store.get_setting(self._k(key), default)

    def set_setting(self, key: str, value: str) -> None:
        self._store.set_setting(self._k(key), value)

    def insert_order(self, **o) -> None:
        o["user_id"] = self.user_id
        self._store.insert_order(**o)

    def update_order(self, order_id: str, **fields) -> None:
        self._store.update_order(order_id, user_id=self.user_id, **fields)

    def set_updated_at(self, order_id: str, ts: float) -> None:
        self._store.set_updated_at(order_id, ts, user_id=self.user_id)

    def get_order(self, order_id: str) -> dict | None:
        return self._store.get_order(order_id, user_id=self.user_id)

    def list_orders(self, mode: str | None = None, status: str | None = None, symbol: str | None = None,
                    limit: int = 500) -> list[dict]:
        return self._store.list_orders(mode=mode, status=status, symbol=symbol, limit=limit, user_id=self.user_id)

    def filled_orders_chrono(self, mode: str) -> list[dict]:
        return self._store.filled_orders_chrono(mode, user_id=self.user_id)

    def insert_cycle(self, **c) -> int:
        c["user_id"] = self.user_id
        return self._store.insert_cycle(**c)

    def list_cycles(self, mode: str, limit: int = 10) -> list[dict]:
        return self._store.list_cycles(mode, limit=limit, user_id=self.user_id)
