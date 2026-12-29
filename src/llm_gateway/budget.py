"""Per-key spend ledger in SQLite. Amounts are integer micro-USD (no float drift).

A reservation is one conditional UPDATE: it succeeds only if spent + reserved + amount
stays within the limit. The check and the write are a single statement, so parallel
requests cannot both pass the check.
"""

from __future__ import annotations

import sqlite3
import threading
from pathlib import Path


def usd_to_micro(usd: float) -> int:
    return round(usd * 1_000_000)


class Budget:
    def __init__(self, path: str) -> None:
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._lock = threading.Lock()
        with self._lock:
            self._db.execute(
                "CREATE TABLE IF NOT EXISTS budgets ("
                " key_name TEXT PRIMARY KEY,"
                " limit_micro INTEGER NOT NULL,"
                " spent_micro INTEGER NOT NULL DEFAULT 0,"
                " reserved_micro INTEGER NOT NULL DEFAULT 0)"
            )
            # shortcut: assumes one gateway process; a crash leaves reservations
            # open, so they are cleared at startup. Upgrade to a lease with expiry
            # before running several processes on one database.
            self._db.execute("UPDATE budgets SET reserved_micro = 0")

    def set_limit(self, key_name: str, limit_micro: int) -> None:
        with self._lock:
            self._db.execute(
                "INSERT INTO budgets (key_name, limit_micro) VALUES (?, ?) "
                "ON CONFLICT(key_name) DO UPDATE SET limit_micro = excluded.limit_micro",
                (key_name, limit_micro),
            )

    def reserve(self, key_name: str, amount: int) -> bool:
        with self._lock:
            cur = self._db.execute(
                "UPDATE budgets SET reserved_micro = reserved_micro + ? "
                "WHERE key_name = ? AND spent_micro + reserved_micro + ? <= limit_micro",
                (amount, key_name, amount),
            )
            return cur.rowcount == 1

    def settle(self, key_name: str, reserved: int, actual: int) -> None:
        with self._lock:
            self._db.execute(
                "UPDATE budgets SET reserved_micro = reserved_micro - ?, "
                "spent_micro = spent_micro + ? WHERE key_name = ?",
                (reserved, actual, key_name),
            )

    def snapshot(self, key_name: str) -> dict[str, int]:
        with self._lock:
            row = self._db.execute(
                "SELECT limit_micro, spent_micro, reserved_micro FROM budgets WHERE key_name = ?",
                (key_name,),
            ).fetchone()
        if row is None:
            raise KeyError(key_name)
        return {"limit_micro": row[0], "spent_micro": row[1], "reserved_micro": row[2]}

    def close(self) -> None:
        with self._lock:
            self._db.close()
