"""Ensure only one deployed bot process runs trading loops during rolling deployments."""
from __future__ import annotations

import asyncio
import hashlib
import logging
import time

log = logging.getLogger("truemarket.handoff")


class DeploymentLock:
    def __init__(self, store, connect_fn=None):
        self.store = store
        self.connect_fn = connect_fn
        self.conn = None
        name = "truemarket-trading-loop:" + str(getattr(store, "pg_schema", None) or "public")
        self.key = int.from_bytes(hashlib.sha256(name.encode()).digest()[:8], "big", signed=True)

    def _connect(self):
        url = self.store.conn._url
        if self.connect_fn is not None:
            return self.connect_fn(url)
        import psycopg
        return psycopg.connect(url, autocommit=True, connect_timeout=10,
                               keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=5)

    def try_acquire(self) -> bool:
        if self.conn is None:
            self.conn = self._connect()
        with self.conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (self.key,))
            row = cur.fetchone()
        return bool(row and (next(iter(row.values())) if isinstance(row, dict) else row[0]))

    async def acquire(self, timeout: float = 180.0, interval: float = 1.0) -> None:
        start = time.monotonic()
        announced = False
        try:
            while True:
                if await asyncio.to_thread(self.try_acquire):
                    log.info("deployment lock acquired after %.1fs", time.monotonic() - start)
                    return
                if not announced:
                    log.info("waiting for previous bot instance to finish shutdown")
                    announced = True
                if time.monotonic() - start >= timeout:
                    raise TimeoutError("Previous bot instance did not release the trading lock")
                await asyncio.sleep(interval)
        except BaseException:
            self.release()
            raise

    def release(self) -> None:
        conn, self.conn = self.conn, None
        if conn is not None:
            try:
                conn.close()
            except Exception:
                log.warning("could not close deployment lock connection")
