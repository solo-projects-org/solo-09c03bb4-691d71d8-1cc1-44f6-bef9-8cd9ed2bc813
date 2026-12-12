"""Disk-backed store for closed script lines and pronunciation dictionaries.

Keeping every closed line (and every lexicon entry) in RAM would make the
process footprint grow with the number of backlogged sentences / entries,
which the task explicitly forbids once the chunk size, the longest line and
the largest single lexeme are fixed.  Completed lines and dictionary entries
are therefore spooled to a local SQLite database; only the current line's
text and the currently open lexeme live in parser memory, and queries ever
load a single row (or one bounded page of rows).

Three dictionary tables exist per session:

* ``dict_active``  -- the committed whole dictionary used by claim;
* ``dict_staging`` -- entries collected during an in-progress chunked
  upload, replacing one another by grapheme (last write wins);
* an in-progress upload is tracked in ``dict_meta`` so a restart discards
  truncated staging data while keeping the last committed dictionary.

All access is serialised by the owning :class:`~radio_play.session.Session`
lock, and conditional ``UPDATE ... WHERE`` statements make duplicate
delivery / re-recording impossible even at the SQL level.
"""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from typing import Any, Iterable, Optional

__all__ = ["LineStore"]

# Flush batched staging upserts at this many pending rows.  The bound keeps
# the uncommitted working set fixed regardless of the dictionary size.
_STAGING_FLUSH_EVERY = 256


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
        self._staging_dirty = 0
        self._create_schema()

    def _create_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS lines (
                seq            INTEGER PRIMARY KEY,
                role           TEXT NOT NULL,
                text           TEXT NOT NULL,
                delivered      INTEGER NOT NULL DEFAULT 0,
                voice          TEXT,
                delivered_at   REAL,
                created_at     REAL NOT NULL,
                last_reading   TEXT,
                rerecord_count INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_lines_pending
                ON lines(delivered, seq);
            CREATE INDEX IF NOT EXISTS idx_lines_role
                ON lines(role, seq);

            CREATE TABLE IF NOT EXISTS dict_active (
                grapheme TEXT PRIMARY KEY,
                alias    TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS dict_staging (
                -- Same grapheme appears at most once: every later lexeme in
                -- an upload overwrites the earlier one (last write wins).
                grapheme TEXT PRIMARY KEY,
                alias    TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS dict_meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            -- Persistent re-recording queue, rebuilt once per committed
            -- dictionary swap.  A row means "this delivered line's stored
            -- reading is stale under the active dictionary".  Living in
            -- SQLite keeps memory independent of the number of lines and
            -- makes each hand-off an O(log n) point operation.
            CREATE TABLE IF NOT EXISTS rerecord_queue (
                seq        INTEGER PRIMARY KEY,
                created_at REAL NOT NULL
            );
            -- seq is the INTEGER PRIMARY KEY (rowid alias), so ordered
            -- window/pop scans already use the built-in index.
            """
        )
        # Migrate databases created before the reading columns existed.
        existing = {
            r["name"]
            for r in self.conn.execute("PRAGMA table_info(lines)").fetchall()
        }
        if "last_reading" not in existing:
            self.conn.execute("ALTER TABLE lines ADD COLUMN last_reading TEXT")
        if "rerecord_count" not in existing:
            self.conn.execute(
                "ALTER TABLE lines ADD COLUMN rerecord_count INTEGER NOT NULL DEFAULT 0"
            )
        # A restart mid-upload discards the truncated upload: no HTTP request
        # can survive a process restart, so any staging data / marker left on
        # disk belongs to an upload that will never finish.  The committed
        # active dictionary is kept untouched.
        self.conn.execute("DELETE FROM dict_staging")
        self.conn.execute("DELETE FROM dict_meta WHERE key = 'uploading'")
        self.conn.commit()

    # -- writes -------------------------------------------------------------

    def insert_closed_line(self, seq: int, role: str, text: str) -> None:
        self.conn.execute(
            "INSERT INTO lines(seq, role, text, delivered, created_at) "
            "VALUES (?, ?, ?, 0, ?)",
            (seq, role, text, time.time()),
        )
        self.conn.commit()

    def mark_delivered(
        self, seq: int, voice: str, reading: str
    ) -> bool:
        """Atomically mark a line delivered and record its spoken reading.

        Returns False if the line was already sent.  ``last_reading`` always
        reflects the script of the most recent hand-off (claim or re-record).
        """
        cur = self.conn.execute(
            "UPDATE lines SET delivered = 1, voice = ?, delivered_at = ?, "
            "last_reading = ? WHERE seq = ? AND delivered = 0",
            (voice, time.time(), reading, seq),
        )
        self.conn.commit()
        return cur.rowcount == 1

    def mark_rerecorded(self, seq: int, reading: str) -> bool:
        """Record one more re-recording hand-off with a new spoken script.

        Conditional on the line having been delivered before: an unclaimed
        line can never join the re-recording queue.
        """
        cur = self.conn.execute(
            "UPDATE lines SET last_reading = ?, rerecord_count = rerecord_count + 1 "
            "WHERE seq = ? AND delivered = 1",
            (reading, seq),
        )
        self.conn.commit()
        return cur.rowcount == 1

    def reset(self) -> None:
        self.conn.execute("DELETE FROM lines")
        self.conn.execute("DELETE FROM dict_active")
        self.conn.execute("DELETE FROM dict_staging")
        self.conn.execute("DELETE FROM dict_meta")
        self.conn.execute("DELETE FROM rerecord_queue")
        self.conn.commit()
        self._staging_dirty = 0

    def close(self) -> None:
        try:
            self.conn.close()
        except sqlite3.Error:
            pass

    # -- reads --------------------------------------------------------------

    def get_line(self, seq: int) -> Optional[dict[str, Any]]:
        row = self.conn.execute(
            "SELECT seq, role, text, delivered, voice, delivered_at, "
            "last_reading, rerecord_count FROM lines WHERE seq = ?",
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
            "SELECT seq, role, text, delivered, voice, delivered_at, "
            "last_reading, rerecord_count FROM lines WHERE seq > ?"
        )
        params: list[Any] = [int(after_seq)]
        if status == "pending":
            sql += " AND delivered = 0"
        elif status == "delivered":
            sql += " AND delivered = 1"
        sql += " ORDER BY seq ASC LIMIT ?"
        params.append(limit)
        return [dict(r) for r in self.conn.execute(sql, params).fetchall()]

    def delivered_window(
        self, after_seq: int, limit: int
    ) -> list[dict[str, Any]]:
        """One bounded page of delivered lines in seq order."""
        limit = max(1, min(int(limit), 1000))
        rows = self.conn.execute(
            "SELECT seq, role, text, voice, last_reading, rerecord_count "
            "FROM lines WHERE delivered = 1 AND seq > ? ORDER BY seq ASC LIMIT ?",
            (int(after_seq), limit),
        ).fetchall()
        return [dict(r) for r in rows]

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

    # -- pronunciation dictionaries ----------------------------------------

    def begin_staging(self) -> None:
        """Start a fresh chunked upload, dropping any previous staging."""
        self.conn.execute("DELETE FROM dict_staging")
        self.conn.execute(
            "INSERT INTO dict_meta(key, value) VALUES('uploading', '1') "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value"
        )
        self.conn.commit()
        self._staging_dirty = 0

    def upsert_staging(self, grapheme: str, alias: str) -> None:
        """Add/overwrite one staging entry; same grapheme -> last wins.

        Writes are batched inside one transaction and flushed every
        ``_STAGING_FLUSH_EVERY`` entries, so the parser still buffers at most
        a fixed number of pending rows while fsync cost does not grow with
        the number of lexemes.  A crash before the next flush loses only the
        current upload, which restart cleanup discards anyway.
        """
        self.conn.execute(
            "INSERT INTO dict_staging(grapheme, alias) VALUES(?, ?) "
            "ON CONFLICT(grapheme) DO UPDATE SET alias = excluded.alias",
            (grapheme, alias),
        )
        self._staging_dirty += 1
        if self._staging_dirty >= _STAGING_FLUSH_EVERY:
            self.conn.commit()
            self._staging_dirty = 0

    def _flush_staging(self) -> None:
        if self._staging_dirty:
            self.conn.commit()
            self._staging_dirty = 0

    def discard_staging(self) -> None:
        """Throw away the in-progress upload; the active dict is untouched."""
        self.conn.rollback()
        self.conn.execute("DELETE FROM dict_staging")
        self.conn.execute("DELETE FROM dict_meta WHERE key = 'uploading'")
        self.conn.commit()
        self._staging_dirty = 0

    def commit_staging(self) -> int:
        """Atomically replace the whole active dictionary with staging.

        Returns the number of entries in the new dictionary.  The swap runs
        inside one transaction so concurrent readers either see the old
        dictionary or the new one, never a mixture.
        """
        self._flush_staging()
        try:
            self.conn.execute("BEGIN IMMEDIATE")
            self.conn.execute("DELETE FROM dict_active")
            self.conn.execute(
                "INSERT INTO dict_active(grapheme, alias) "
                "SELECT grapheme, alias FROM dict_staging"
            )
            self.conn.execute("DELETE FROM dict_staging")
            self.conn.execute("DELETE FROM dict_meta WHERE key = 'uploading'")
            row = self.conn.execute(
                "SELECT COUNT(*) AS n FROM dict_active"
            ).fetchone()
            self.conn.commit()
        except sqlite3.Error:
            self.conn.rollback()
            raise
        self._staging_dirty = 0
        return int(row["n"])

    def staging_count(self) -> int:
        return int(
            self.conn.execute(
                "SELECT COUNT(*) AS n FROM dict_staging"
            ).fetchone()["n"]
        )

    def active_count(self) -> int:
        return int(
            self.conn.execute(
                "SELECT COUNT(*) AS n FROM dict_active"
            ).fetchone()["n"]
        )

    def matching_entries(self, text: str, table: str) -> list[tuple[str, str]]:
        """All entries whose grapheme occurs in ``text``.

        ``table`` is ``dict_active`` or ``dict_staging`` (validated by the
        caller).  Only entries matching this single line are loaded, so the
        query's memory is bounded by the line length rather than by the total
        number of dictionary entries.
        """
        if table not in ("dict_active", "dict_staging"):
            raise ValueError(f"unknown dictionary table: {table}")
        rows = self.conn.execute(
            f"SELECT grapheme, alias FROM {table} "
            f"WHERE instr(?, grapheme) > 0",
            (text,),
        ).fetchall()
        return [(r["grapheme"], r["alias"]) for r in rows]

    # -- re-recording queue -------------------------------------------------

    def clear_rerecord_queue(self) -> None:
        self.conn.execute("DELETE FROM rerecord_queue")
        self.conn.commit()

    def append_rerecord_queue(self, seqs: Iterable[int]) -> None:
        """Append one bounded batch of stale seqs (ascending order kept).

        Batched in a single transaction so rebuilding a large queue costs
        one fsync per fixed-size batch instead of one per line.
        """
        now = time.time()
        self.conn.executemany(
            "INSERT INTO rerecord_queue(seq, created_at) VALUES(?, ?)",
            ((int(seq), now) for seq in seqs),
        )
        self.conn.commit()

    def pop_earliest_rerecord(self) -> Optional[int]:
        """Remove and return the lowest queued seq, or None when empty."""
        row = self.conn.execute(
            "SELECT seq FROM rerecord_queue ORDER BY seq ASC LIMIT 1"
        ).fetchone()
        if row is None:
            return None
        self.conn.execute(
            "DELETE FROM rerecord_queue WHERE seq = ?", (int(row["seq"]),)
        )
        self.conn.commit()
        return int(row["seq"])

    def rerecord_queue_count(self) -> int:
        return int(
            self.conn.execute(
                "SELECT COUNT(*) AS n FROM rerecord_queue"
            ).fetchone()["n"]
        )

    def rerecord_queue_window(
        self, after_seq: int, limit: int
    ) -> list[int]:
        """One bounded page of queued seqs in ascending order."""
        limit = max(1, min(int(limit), 1000))
        rows = self.conn.execute(
            "SELECT seq FROM rerecord_queue WHERE seq > ? "
            "ORDER BY seq ASC LIMIT ?",
            (int(after_seq), limit),
        ).fetchall()
        return [int(r["seq"]) for r in rows]

    def rerecord_queue_has_after(self, seq: int) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM rerecord_queue WHERE seq > ? LIMIT 1",
            (int(seq),),
        ).fetchone()
        return row is not None
