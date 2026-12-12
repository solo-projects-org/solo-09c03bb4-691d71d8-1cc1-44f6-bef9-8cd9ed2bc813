"""A single play session: streaming ingestion + voice control + claim queue.

All public operations take the session's condition lock, so concurrent
``feed`` / ``assign`` / ``revoke`` / ``claim`` calls are linearised exactly
as if they ran one at a time.  Claim additionally uses a conditional SQL
update, guaranteeing every line is delivered at most once.
"""

from __future__ import annotations

import threading
import time
import uuid
from pathlib import Path
from typing import Any, Optional

from .assignment import determined_voices, effective_forced, feasible
from .config import DEFAULT_SPOOL_DIR, load_config, normalize_config
from .parser import PlayParseError, PlayStreamParser
from .store import LineStore

__all__ = ["SessionError", "Session", "SessionManager"]


class SessionError(Exception):
    def __init__(
        self,
        code: str,
        message: str,
        status: int = 400,
        details: Optional[dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, **self.details}


def _safe_filename(name: str) -> str:
    out = "".join(c if c.isalnum() or c in "._-" else "_" for c in name)
    return out[:80] or "session"


class Session:
    def __init__(self, sid: str, config: dict[str, Any], db_path: str | Path) -> None:
        self.id = sid
        self.config = config
        # One condition/lock serialises every state transition.
        self._cv = threading.Condition()

        self.voices: list[dict[str, str]] = list(config["voices"])
        self.voice_ids: list[str] = [v["id"] for v in self.voices]
        self.voice_labels: dict[str, str] = {
            v["id"]: v["label"] for v in self.voices
        }

        # role -> {"allowed": [voice ids in catalog order],
        #          "pin": str|None (director designation),
        #          "lock": str|None (frozen after a delivered line)}
        self.roles: dict[str, dict[str, Any]] = {}
        for rc in config["roles"]:
            self.roles[rc["role"]] = {
                "allowed": list(rc["voices"]),
                "pin": None,
                "lock": None,
            }

        self.store = LineStore(db_path)
        self.parser = PlayStreamParser(self)

        self.status: str = "receiving"  # receiving | finished | error
        self.error: Optional[dict[str, Any]] = None
        self.seq_counter = 0
        self.bytes_received = 0
        self.created_at = time.time()
        self.finished_at: Optional[float] = None

        self._recover_from_spool()

    def _recover_from_spool(self) -> None:
        """Restore sequence counter and immutable locks after a restart.

        The SQLite spool is durable (and lives on the Compose volume); without
        this, a restarted process would restart seq numbering (PK collision)
        and forget roles whose lines were already delivered.
        """
        self.seq_counter = self.store.max_seq()
        for role, counts in self.store.counts_by_role().items():
            self._register_role_locked(role)
        for role, voice in self.store.delivered_locks().items():
            entry = self._register_role_locked(role)
            if voice in self.voice_ids and voice in entry["allowed"]:
                entry["lock"] = voice
            else:
                # Voice catalog changed across deploys; keep the historical
                # voice as a forced constraint anyway (it is what was sent).
                entry["allowed"] = list(dict.fromkeys(entry["allowed"] + [voice]))
                entry["lock"] = voice

    # -- parser sink (invoked with the condition lock held) ----------------

    def on_line_start(self, role: str) -> int:
        self._register_role_locked(role)
        self.seq_counter += 1
        return self.seq_counter

    def on_line_closed(self, seq: int, role: str, text: str) -> None:
        self.store.insert_closed_line(seq, role, text)
        self._cv.notify_all()

    # -- helpers ------------------------------------------------------------

    def _register_role_locked(self, role: str) -> dict[str, Any]:
        entry = self.roles.get(role)
        if entry is None:
            # Roles first seen in the stream may use every catalog voice.
            entry = {"allowed": list(self.voice_ids), "pin": None, "lock": None}
            self.roles[role] = entry
        return entry

    def _role_names_locked(self) -> list[str]:
        return list(self.roles.keys())

    def _allowed_map_locked(self) -> dict[str, list[str]]:
        return {r: e["allowed"] for r, e in self.roles.items()}

    def _forced_locked(self) -> dict[str, str]:
        pins = {r: e["pin"] for r, e in self.roles.items() if e["pin"]}
        locks = {r: e["lock"] for r, e in self.roles.items() if e["lock"]}
        return effective_forced(pins, locks)

    def _fail_locked(self, exc: PlayParseError, stage: str) -> None:
        self.status = "error"
        info = exc.to_dict()
        info["stage"] = stage
        self.error = info
        self._cv.notify_all()

    # -- ingestion ----------------------------------------------------------

    def feed(self, chunk: bytes) -> dict[str, Any]:
        with self._cv:
            if self.status == "error":
                raise SessionError(
                    self.error.get("code", "XML_PARSE_ERROR"),
                    f"剧本已因 XML 错误停收：{self.error.get('message')}",
                    status=409,
                    details={"error": self.error},
                )
            if self.status == "finished":
                raise SessionError(
                    "SESSION_FINISHED",
                    "剧本已收尾，不能再接收数据；如需重新开始请调用 reset",
                    status=409,
                )
            self.bytes_received += len(chunk)
            try:
                self.parser.feed(chunk)
            except PlayParseError as exc:
                self._fail_locked(exc, stage="feed")
                raise SessionError(
                    exc.code, exc.message, status=400,
                    details={"error": exc.to_dict()},
                ) from exc
            self._cv.notify_all()
            return {
                "ok": True,
                "session_id": self.id,
                "bytes_received": self.bytes_received,
                "status": self.status,
            }

    def finish(self) -> dict[str, Any]:
        with self._cv:
            if self.status == "error":
                raise SessionError(
                    self.error.get("code", "XML_PARSE_ERROR"),
                    f"剧本已因 XML 错误停收：{self.error.get('message')}",
                    status=409,
                    details={"error": self.error},
                )
            if self.status == "finished":
                return {"ok": True, "session_id": self.id,
                        "status": "finished", "already_finished": True}
            try:
                self.parser.finish()
            except PlayParseError as exc:
                self._fail_locked(exc, stage="finish")
                raise SessionError(
                    exc.code, exc.message, status=400,
                    details={"error": exc.to_dict()},
                ) from exc
            self.status = "finished"
            self.finished_at = time.time()
            self._cv.notify_all()
            counts = self.store.counts()
            return {
                "ok": True,
                "session_id": self.id,
                "status": "finished",
                "closed_lines": counts["closed"],
                "bytes_received": self.bytes_received,
            }

    # -- director operations ------------------------------------------------

    def assign(self, role: str, voice: str) -> dict[str, Any]:
        if not isinstance(role, str) or not role.strip():
            raise SessionError("BAD_REQUEST", "role 不能为空", 400)
        if not isinstance(voice, str) or not voice.strip():
            raise SessionError("BAD_REQUEST", "voice 不能为空", 400)
        role = role.strip()
        voice = voice.strip()

        with self._cv:
            entry = self._register_role_locked(role)
            if voice not in self.voice_ids:
                raise SessionError(
                    "UNKNOWN_VOICE",
                    f"未知音色 {voice!r}；可选：{', '.join(self.voice_ids)}",
                    status=404,
                    details={"voices": self.voice_ids},
                )
            if voice not in entry["allowed"]:
                raise SessionError(
                    "VOICE_NOT_ALLOWED",
                    f"角色 {role!r} 的可选音色为 {entry['allowed']}，不含 {voice!r}",
                    status=422,
                    details={"role": role, "candidate_voices": entry["allowed"]},
                )

            locked = entry["lock"]
            if locked is not None:
                if voice == locked:
                    entry["pin"] = voice
                    return {
                        "ok": True, "role": role, "voice": voice,
                        "changed": False, "locked": True,
                        "session": self._snapshot_locked(),
                    }
                raise SessionError(
                    "ROLE_LOCKED",
                    f"角色 {role!r} 已有台词被领取，音色已锁定为 {locked}，"
                    "不能再更换",
                    status=409,
                    details={"role": role, "locked_voice": locked},
                )

            old_pin = entry["pin"]
            entry["pin"] = voice
            forced = self._forced_locked()
            if not feasible(
                self._role_names_locked(),
                self.voice_ids,
                self._allowed_map_locked(),
                forced,
            ):
                # Reject the operation and restore the exact prior state.
                entry["pin"] = old_pin
                raise SessionError(
                    "NO_FEASIBLE_ASSIGNMENT",
                    f"将角色 {role!r} 指定为音色 {voice!r} 后不存在可行配法，"
                    "操作已拒绝并保持原状",
                    status=409,
                    details={
                        "role": role,
                        "voice": voice,
                        "current_forced": forced,
                    },
                )

            self._cv.notify_all()
            return {
                "ok": True,
                "role": role,
                "voice": voice,
                "changed": old_pin != voice,
                "locked": False,
                "session": self._snapshot_locked(),
            }

    def revoke(self, role: str) -> dict[str, Any]:
        if not isinstance(role, str) or not role.strip():
            raise SessionError("BAD_REQUEST", "role 不能为空", 400)
        role = role.strip()
        with self._cv:
            if role not in self.roles:
                raise SessionError(
                    "UNKNOWN_ROLE",
                    f"未知角色 {role!r}；当前角色：{', '.join(self.roles) or '（尚无）'}",
                    status=404,
                    details={"roles": self._role_names_locked()},
                )
            entry = self.roles[role]
            if entry["lock"] is not None:
                raise SessionError(
                    "ROLE_LOCKED",
                    f"角色 {role!r} 已有台词被领取，音色锁定为 {entry['lock']}，"
                    "不能撤销或更换",
                    status=409,
                    details={"role": role, "locked_voice": entry["lock"]},
                )
            existed = entry["pin"] is not None
            entry["pin"] = None
            self._cv.notify_all()
            return {
                "ok": True,
                "role": role,
                "changed": existed,
                "session": self._snapshot_locked(),
            }

    # -- synthesis claim -----------------------------------------------------

    def claim(self, wait: float = 0.0) -> dict[str, Any]:
        """Pop the earliest currently-claimable line (at most one)."""
        wait = max(0.0, min(float(wait or 0.0), 30.0))
        deadline = time.monotonic() + wait
        with self._cv:
            while True:
                line = self._claim_once_locked()
                if line is not None:
                    return {"ok": True, "line": line}
                remaining = deadline - time.monotonic()
                if wait <= 0 or remaining <= 0:
                    snap = self._snapshot_locked()
                    return {
                        "ok": True,
                        "line": None,
                        "reason": self._empty_reason_locked(snap),
                        "session": snap,
                    }
                self._cv.wait(timeout=min(0.5, remaining))

    def _empty_reason_locked(self, snap: dict[str, Any]) -> str:
        stats = snap["stats"]
        if not snap["feasible"]:
            return "NO_FEASIBLE_ASSIGNMENT"
        if stats["closed_lines"] == 0:
            return "NO_CLOSED_LINE"
        if stats["pending_lines"] == 0:
            return "ALL_LINES_DELIVERED"
        if stats["claimable_pending"] == 0:
            return "NO_SETTLED_ROLE_LINE"
        return "NO_CLAIMABLE_NOW"

    def _claim_once_locked(self) -> Optional[dict[str, Any]]:
        determined_map, is_feasible = determined_voices(
            self._role_names_locked(),
            self.voice_ids,
            self._allowed_map_locked(),
            self._forced_locked(),
        )
        if not is_feasible:
            return None
        settled = {r: v for r, v in determined_map.items() if v is not None}
        if not settled:
            return None

        row = self.store.earliest_claimable(settled.keys())
        if row is None:
            return None

        seq = int(row["seq"])
        role = row["role"]
        voice = settled[role]

        # SQL-level once-only guard plus the process-wide lock.
        if not self.store.mark_delivered(seq, voice):
            return None

        # A claimed role can never change timbre again: freeze the exact
        # voice under which this line is recorded as an immutable lock.
        entry = self._register_role_locked(role)
        if entry["lock"] is None:
            entry["lock"] = voice
        self._cv.notify_all()

        return {
            "seq": seq,
            "original_seq": seq,
            "index": seq,
            "role": role,
            "voice": voice,
            "voice_id": voice,
            "voice_label": self.voice_labels.get(voice, voice),
            "text": row["text"],
        }

    # -- observation / maintenance -----------------------------------------

    def snapshot(self) -> dict[str, Any]:
        with self._cv:
            return self._snapshot_locked()

    def _snapshot_locked(self) -> dict[str, Any]:
        determined_map, is_feasible = determined_voices(
            self._role_names_locked(),
            self.voice_ids,
            self._allowed_map_locked(),
            self._forced_locked(),
        )
        counts = self.store.counts()
        by_role = self.store.counts_by_role()

        roles_out: list[dict[str, Any]] = []
        claimable_pending = 0
        for name, entry in self.roles.items():
            rc = by_role.get(name, {"line_count": 0, "delivered_count": 0})
            pending = rc["line_count"] - rc["delivered_count"]
            det = determined_map.get(name)
            if det is not None and pending > 0:
                claimable_pending += pending
            roles_out.append(
                {
                    "role": name,
                    "candidate_voices": list(entry["allowed"]),
                    "pin": entry["pin"],
                    "locked_voice": entry["lock"],
                    "determined_voice": det,
                    "settled": det is not None,
                    "line_count": rc["line_count"],
                    "delivered_count": rc["delivered_count"],
                    "pending_count": pending,
                }
            )

        return {
            "session_id": self.id,
            "status": self.status,
            "error": self.error,
            "feasible": is_feasible,
            "voices": [dict(v) for v in self.voices],
            "role_voices": {name: list(e["allowed"]) for name, e in self.roles.items()},
            "roles": roles_out,
            "stats": {
                "received_bytes": self.bytes_received,
                "closed_lines": counts["closed"],
                "delivered_lines": counts["delivered"],
                "pending_lines": counts["closed"] - counts["delivered"],
                "claimable_pending": claimable_pending,
            },
            "created_at": self.created_at,
            "finished_at": self.finished_at,
        }

    def list_lines(self, status: str, after_seq: int, limit: int) -> list[dict[str, Any]]:
        with self._cv:
            return self.store.list_lines(status, after_seq, limit)

    def get_line(self, seq: int) -> dict[str, Any]:
        with self._cv:
            row = self.store.get_line(seq)
        if row is None:
            raise SessionError("LINE_NOT_FOUND", f"没有序号为 {seq} 的台词", 404)
        return row

    def reset(self) -> dict[str, Any]:
        with self._cv:
            self.store.reset()
            for entry in self.roles.values():
                entry["pin"] = None
                entry["lock"] = None
            # Keep config-defined roles; drop stream-auto-registered ones?
            # Restore exactly the configured roster.
            configured = {rc["role"] for rc in self.config["roles"]}
            for name in list(self.roles.keys()):
                if name not in configured:
                    del self.roles[name]
            self.parser = PlayStreamParser(self)
            self.status = "receiving"
            self.error = None
            self.seq_counter = 0
            self.bytes_received = 0
            self.finished_at = None
            self._cv.notify_all()
            return {"ok": True, "session_id": self.id, "reset": True}

    def close(self) -> None:
        with self._cv:
            self.store.close()


class SessionManager:
    """Owns the singleton default session plus ad-hoc sessions."""

    def __init__(
        self,
        spool_dir: str | Path | None = None,
        default_config: Optional[dict[str, Any]] = None,
    ) -> None:
        self.spool_dir = Path(spool_dir or DEFAULT_SPOOL_DIR)
        self.spool_dir.mkdir(parents=True, exist_ok=True)
        self._guard = threading.Lock()
        self._sessions: dict[str, Session] = {}
        config = load_config(default_config)
        self.default = self._build("default", config)
        self._sessions["default"] = self.default

    def _build(self, sid: str, config: dict[str, Any]) -> Session:
        db_path = self.spool_dir / f"{_safe_filename(sid)}.db"
        return Session(sid, config, db_path)

    def create(self, config_raw: Optional[dict[str, Any]] = None) -> Session:
        with self._guard:
            for _ in range(10):
                sid = uuid.uuid4().hex[:12]
                if sid not in self._sessions:
                    break
            else:  # pragma: no cover
                raise SessionError("INTERNAL", "无法分配会话 id", 500)
            try:
                config = (
                    normalize_config(config_raw)
                    if config_raw is not None else load_config()
                )
            except ValueError as exc:
                raise SessionError("INVALID_CONFIG", str(exc), status=400) from exc
            session = self._build(sid, config)
            self._sessions[sid] = session
            return session
    def get(self, sid: Optional[str]) -> Session:
        if not sid or sid == "default":
            return self.default
        with self._guard:
            session = self._sessions.get(sid)
        if session is None:
            raise SessionError(
                "SESSION_NOT_FOUND", f"未知会话 {sid!r}", status=404,
                details={"sessions": self.list_ids()},
            )
        return session

    def list_ids(self) -> list[str]:
        with self._guard:
            return list(self._sessions.keys())

    def list_sessions(self) -> list[dict[str, Any]]:
        with self._guard:
            sessions = list(self._sessions.values())
        return [
            {"session_id": s.id, "status": s.status,
             "stats": s.store.counts()}
            for s in sessions
        ]

    def close_all(self) -> None:
        with self._guard:
            for s in self._sessions.values():
                s.close()
