"""Voice assignment constraint solving.

The director's world is a bipartite matching problem:

* roles (角色) each need exactly one voice (音色);
* a voice can be used by at most one role (不能共用);
* a role may only use voices in its candidate list;
* director designations (pins) and post-claim locks are hard constraints.

A role's timbre is "已定" (settled) exactly when the role takes the same
voice in *every* feasible injective assignment.  This module computes both
overall feasibility and the per-role set of possible voices.

The cast/voice pools in this domain are small (a radio drama has a fixed
handful of roles and voices), so the solver uses plain augmenting-path
matching and re-checks feasibility per candidate edge.  The streaming memory
bound required by the task concerns script lines, not the cast.
"""

from __future__ import annotations

from typing import Iterable, Mapping, Optional

__all__ = [
    "feasible",
    "possible_voices",
    "determined_voices",
    "effective_forced",
    "AssignmentError",
]


class AssignmentError(ValueError):
    """Raised when an assignment request is structurally invalid."""


def _as_set(values: Optional[Iterable[str]]) -> set[str]:
    return set(values or ())


def feasible(
    roles: Iterable[str],
    voices: Iterable[str],
    allowed: Mapping[str, Iterable[str]],
    forced: Optional[Mapping[str, str]] = None,
) -> bool:
    """Return whether a role-covering injective voice assignment exists.

    ``forced`` maps a role to a voice that every solution must use for that
    role (director pins or immutable post-claim locks).
    """
    roles = list(roles)
    voice_list = list(voices)
    voice_set = set(voice_list)
    forced = forced or {}

    # Validate and reserve the forced edges.
    reserved_voices: set[str] = set()
    forced_roles: set[str] = set()
    for role in roles:
        voice = forced.get(role)
        if voice is None:
            continue
        if voice not in voice_set:
            return False
        if voice not in _as_set(allowed.get(role)):
            return False
        if voice in reserved_voices:  # two roles pinned to one voice
            return False
        reserved_voices.add(voice)
        forced_roles.add(role)

    free_roles = [r for r in roles if r not in forced_roles]
    free_voices = [v for v in voice_list if v not in reserved_voices]

    if len(free_roles) > len(free_voices):
        return False

    # Edges of the residual matching problem.
    adjacency: dict[str, list[str]] = {}
    for role in free_roles:
        candidates = [v for v in free_voices if v in _as_set(allowed.get(role))]
        if not candidates:
            return False
        adjacency[role] = candidates

    # Kuhn augmenting-path matching: voice -> currently matched role.
    matched_role: dict[str, Optional[str]] = {v: None for v in free_voices}

    def augment(role: str, seen: set[str]) -> bool:
        for voice in adjacency[role]:
            if voice in seen:
                continue
            seen.add(voice)
            owner = matched_role[voice]
            if owner is None or augment(owner, seen):
                matched_role[voice] = role
                return True
        return False

    for role in free_roles:
        if not augment(role, set()):
            return False
    return True


def possible_voices(
    role: str,
    roles: Iterable[str],
    voices: Iterable[str],
    allowed: Mapping[str, Iterable[str]],
    forced: Optional[Mapping[str, str]] = None,
) -> list[str]:
    """Voices that ``role`` may take across all feasible assignments.

    Returned in ``voices`` catalog order.  Empty list means the overall
    constraint state is infeasible (or the role has no candidate).
    """
    voices = list(voices)
    forced = forced or {}
    if forced.get(role) is not None:
        pinned = forced[role]
        if feasible(roles, voices, allowed, forced):
            return [pinned]
        return []

    result: list[str] = []
    for voice in voices:
        if voice not in _as_set(allowed.get(role)):
            continue
        trial = dict(forced)
        trial[role] = voice
        if feasible(roles, voices, allowed, trial):
            result.append(voice)
    return result


def determined_voices(
    roles: Iterable[str],
    voices: Iterable[str],
    allowed: Mapping[str, Iterable[str]],
    forced: Optional[Mapping[str, str]] = None,
) -> tuple[dict[str, Optional[str]], bool]:
    """Compute the uniquely-determined voice of every role.

    Returns ``(determined, is_feasible)`` where ``determined[role]`` is the
    unique voice shared by every feasible assignment, or ``None`` when the
    role is still ambiguous (or no feasible assignment exists).
    """
    roles = list(roles)
    is_feasible = feasible(roles, voices, allowed, forced)
    determined: dict[str, Optional[str]] = {}
    if not is_feasible:
        return {r: None for r in roles}, False

    for role in roles:
        options = possible_voices(role, roles, voices, allowed, forced)
        determined[role] = options[0] if len(options) == 1 else None
    return determined, True


def effective_forced(
    pins: Mapping[str, str],
    locks: Mapping[str, str],
) -> dict[str, str]:
    """Merge director pins and post-claim locks.

    Locks are immutable and win if both exist (a locked role can never be
    re-pinned to a different voice).
    """
    merged = dict(pins)
    merged.update(locks)
    return merged
