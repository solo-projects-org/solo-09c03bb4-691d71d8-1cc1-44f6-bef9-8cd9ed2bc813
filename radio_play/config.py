"""Service configuration.

Configuration precedence (highest first):

1. explicit mapping passed to :class:`~radio_play.session.SessionManager`;
2. JSON file pointed to by ``RADIO_CONFIG`` (or ``config.json`` next to the
   package parent when present);
3. ``RADIO_VOICES`` / ``RADIO_ROLES`` comma-separated environment variables;
4. built-in demo roster (roles 甲/乙/丙, voices v1..v4).

JSON shape::

    {
      "voices": ["v1", {"id": "v2", "label": "音色 B"}],
      "roles": [
        "甲",
        {"role": "乙", "voices": ["v1", "v2"]}
      ]
    }

A role without an explicit ``voices`` list may use every catalog voice.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from .assignment import feasible

__all__ = ["load_config", "normalize_config", "DEFAULT_CONFIG"]

PACKAGE_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SPOOL_DIR = PACKAGE_ROOT / "data"

DEFAULT_CONFIG: dict[str, Any] = {
    "voices": [
        {"id": "v1", "label": "音色 A"},
        {"id": "v2", "label": "音色 B"},
        {"id": "v3", "label": "音色 C"},
        {"id": "v4", "label": "音色 D"},
    ],
    "roles": ["甲", "乙", "丙"],
}


def _normalize_voice(item: Any, index: int) -> tuple[str, str]:
    if isinstance(item, str):
        vid = item.strip()
        if not vid:
            raise ValueError(f"voices[{index}] is empty")
        return vid, vid
    if isinstance(item, dict):
        vid = str(item.get("id") or item.get("voice") or "").strip()
        if not vid:
            raise ValueError(f"voices[{index}] missing id")
        label = str(item.get("label") or item.get("name") or vid)
        return vid, label
    raise ValueError(f"invalid voice entry at index {index}: {item!r}")


def _normalize_role(item: Any, all_voice_ids: list[str]) -> dict[str, Any]:
    if isinstance(item, str):
        name = item.strip()
        if not name:
            raise ValueError("role name is empty")
        return {"role": name, "voices": list(all_voice_ids)}
    if isinstance(item, dict):
        name = str(item.get("role") or item.get("name") or "").strip()
        if not name:
            raise ValueError(f"invalid role entry: {item!r}")
        raw_candidates = item.get("voices") or item.get("candidates")
        if raw_candidates is None:
            candidates = list(all_voice_ids)
        else:
            candidates = []
            for i, v in enumerate(raw_candidates):
                vid, _ = _normalize_voice(v, i)
                if vid not in all_voice_ids:
                    raise ValueError(
                        f"role {name!r} references unknown voice {vid!r}"
                    )
                if vid not in candidates:
                    candidates.append(vid)
        if not candidates:
            raise ValueError(f"role {name!r} has no candidate voices")
        return {"role": name, "voices": candidates}
    raise ValueError(f"invalid role entry: {item!r}")


def normalize_config(raw: dict[str, Any] | None) -> dict[str, Any]:
    """Validate and canonicalise a config mapping."""
    raw = raw or {}
    if not isinstance(raw, dict):
        raise ValueError("config must be a JSON object")

    raw_voices = raw.get("voices")
    if raw_voices is None:
        raw_voices = DEFAULT_CONFIG["voices"]
    if not isinstance(raw_voices, list) or not raw_voices:
        raise ValueError("config.voices must be a non-empty list")

    voices: list[dict[str, str]] = []
    seen: set[str] = set()
    for i, item in enumerate(raw_voices):
        vid, label = _normalize_voice(item, i)
        if vid in seen:
            raise ValueError(f"duplicate voice id: {vid!r}")
        seen.add(vid)
        voices.append({"id": vid, "label": label})

    voice_ids = [v["id"] for v in voices]

    raw_roles = raw.get("roles")
    if raw_roles is None:
        raw_roles = DEFAULT_CONFIG["roles"]
    if not isinstance(raw_roles, list):
        raise ValueError("config.roles must be a list")

    roles: list[dict[str, Any]] = []
    role_seen: set[str] = set()
    for item in raw_roles:
        role = _normalize_role(item, voice_ids)
        if role["role"] in role_seen:
            raise ValueError(f"duplicate role: {role['role']!r}")
        role_seen.add(role["role"])
        roles.append(role)

    # The opening roster must admit at least one injective assignment:
    # every role gets one candidate voice and voices are not shared.
    role_names = [r["role"] for r in roles]
    allowed = {r["role"]: r["voices"] for r in roles}
    if not feasible(role_names, voice_ids, allowed, {}):
        raise ValueError(
            "配置无解：各角色候选音色无法构成一一分配（角色数多于音色数，"
            "或候选集合不满足匹配条件）"
        )

    return {"voices": voices, "roles": roles}


def _env_config() -> dict[str, Any] | None:
    voices_env = os.environ.get("RADIO_VOICES", "").strip()
    roles_env = os.environ.get("RADIO_ROLES", "").strip()
    if not voices_env and not roles_env:
        return None
    raw: dict[str, Any] = {}
    if voices_env:
        raw["voices"] = [v.strip() for v in voices_env.split(",") if v.strip()]
    if roles_env:
        raw["roles"] = [r.strip() for r in roles_env.split(",") if r.strip()]
    return normalize_config(raw)


def load_config(explicit: dict[str, Any] | None = None) -> dict[str, Any]:
    if explicit is not None:
        return normalize_config(explicit)

    path = os.environ.get("RADIO_CONFIG", "").strip()
    if not path:
        candidate = PACKAGE_ROOT / "config.json"
        if candidate.is_file():
            path = str(candidate)

    if path:
        try:
            with open(path, "r", encoding="utf-8") as fh:
                raw = json.load(fh)
        except OSError as exc:
            raise ValueError(f"cannot read config {path}: {exc}") from exc
        except json.JSONDecodeError as exc:
            raise ValueError(f"invalid JSON in config {path}: {exc}") from exc
        return normalize_config(raw)

    env_cfg = _env_config()
    if env_cfg is not None:
        return env_cfg
    return normalize_config(DEFAULT_CONFIG)
