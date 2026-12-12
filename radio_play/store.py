"""Disk-backed store for closed script lines.

Keeping every closed line in RAM would make the process footprint grow with
the number of backlogged sentences, which the task explicitly forbids once
the chunk size and maximum line length are fixed.  Completed lines are
therefore spooled to a local SQLite database; only the current line's text
lives in parser memory and claim queries ever load a single row.

All access is serialised by the owning :class:`~radio_play.session.Session`
lock, and the conditional ``UPDATE ... WHERE delivered = 0`` makes a
duplicate delivery impossible even at the SQL level.
"""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from typing import Any, Iterable, Optional

__all__ = ["LineStore"]


class LineStore:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        # Bounded cache; the workload is point queries / ordered scans.
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA cache_size=-2048")  # ~2 MiB page cache
        self.conn.execute("PRAGMA temp_store=FILE")
        self.conn.execute("PRAGMA busy_timeout=5000")
        self._create_schema()

    def _create_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS lines (
                seq          INTEGER PRIMARY KEY,
                role         TEXT NOT NULL,
                text         TEXT NOT NULL,
                delivered    INTEGER NOT NULL DEFAULT 0,
                voice        TEXT,
                delivered_at REAL,
                created_at   REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_lines_pending
                ON lines(delivered, seq);
            CREATE INDEX IF NOT EXISTS idx_lines_role
                ON lines(role, seq);
            """
        )
        self.conn.commit()

    # -- writes -------------------------------------------------------------

    def insert_closed_line(self, seq: int, role: str, text: str) -> None:
        self.conn.execute(
            "INSERT INTO lines(seq, role, text, delivered, created_at) "
            "VALUES (?, ?, ?, 0, ?)",
            (seq, role, text, time.time()),
        )
        self.conn.commit()

    def mark_delivered(self, seq: int, voice: str) -> bool:
        """Atomically mark a line delivered.  Returns False if already sent."""
        cur = self.conn.execute(
            "UPDATE lines SET delivered = 1, voice = ?, delivered_at = ? "
            "WHERE seq = ? AND delivered = 0",
            (voice, time.time(), seq),
        )
        self.conn.commit()
        return cur.rowcount == 1

    def reset(self) -> None:
        self.conn.execute("DELETE FROM lines")
        self.conn.commit()

    def close(self) -> None:
        try:
            self.conn.close()
        except sqlite3.Error:
            pass

    # -- reads --------------------------------------------------------------

    def get_line(self, seq: int) -> Optional[dict[str, Any]]:
        row = self.conn.execute(
            "SELECT seq, role, text, delivered, voice, delivered_at "
            "FROM lines WHERE seq = ?",
            (seq,),
        ).fetchone()
        return dict(row) if row else None

    def earliest_claimable(
        self, determined_roles: Iterable[str]
    ) -> Optional[dict[str, Any]]:
        """Earliest closed, undelivered line whose role is settled."""
        roles = list(determined_roles)
        if not roles:
            return None
        placeholders = ",".join("?" for _ in roles)
        row = self.conn.execute(
            f"SELECT seq, role, text FROM lines "
            f"WHERE delivered = 0 AND role IN ({placeholders}) "
            f"ORDER BY seq ASC LIMIT 1",
            roles,
        ).fetchone()
        return dict(row) if row else None

    def list_lines(
        self,
        status: str = "all",
        after_seq: int = 0,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 1000))
        sql = (
            "SELECT seq, role, text, delivered, voice, delivered_at "
            "FROM lines WHERE seq > ?"
        )
        params: list[Any] = [int(after_seq)]
        if status == "pending":
            sql += " AND delivered = 0"
        elif status == "delivered":
            sql += " AND delivered = 1"
        sql += " ORDER BY seq ASC LIMIT ?"
        params.append(limit)
        return [dict(r) for r in self.conn.execute(sql, params).fetchall()]

    def counts(self) -> dict[str, int]:
        row = self.conn.execute(
            "SELECT COUNT(*) AS total, "
            "COALESCE(SUM(delivered), 0) AS delivered FROM lines"
        ).fetchone()
        return {"closed": int(row["total"]), "delivered": int(row["delivered"])}

    def counts_by_role(self) -> dict[str, dict[str, int]]:
        rows = self.conn.execute(
            "SELECT role, COUNT(*) AS total, "
            "COALESCE(SUM(delivered), 0) AS delivered "
            "FROM lines GROUP BY role"
        ).fetchall()
        return {
            r["role"]: {"line_count": int(r["total"]),
                        "delivered_count": int(r["delivered"])}
            for r in rows
        }

    def max_seq(self) -> int:
        row = self.conn.execute(
            "SELECT COALESCE(MAX(seq), 0) AS m FROM lines"
        ).fetchone()
        return int(row["m"])

    def delivered_locks(self) -> dict[str, str]:
        """Recover frozen role voices from already-delivered lines.

        The service invariant guarantees all delivered lines of one role
        used the same (locked) voice.
        """
        rows = self.conn.execute(
            "SELECT role, voice FROM lines "
            "WHERE delivered = 1 AND voice IS NOT NULL "
            "GROUP BY role"
        ).fetchall()
        return {r["role"]: r["voice"] for r in rows}
