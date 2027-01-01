"""Opaque immutable entity IDs and composite external source reference keys."""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass
from enum import Enum
from typing import Any, Iterable, Mapping

from ulid import ULID


class EntityType(str, Enum):
    """Canonical entity types owned by iceberg.identity.*."""

    COMPETITION = "competition"
    CLUB = "club"
    TEAM = "team"
    SEASON = "season"
    SEASON_PHASE = "season_phase"
    MATCH = "match"
    PLAYER = "player"
    REFEREE = "referee"
    MANAGER = "manager"
    VENUE = "venue"


ENTITY_PREFIXES: dict[EntityType, str] = {
    EntityType.COMPETITION: "cmp_",
    EntityType.CLUB: "clb_",
    EntityType.TEAM: "tem_",
    EntityType.SEASON: "sea_",
    EntityType.SEASON_PHASE: "phs_",
    EntityType.MATCH: "mch_",
    EntityType.PLAYER: "plr_",
    EntityType.REFEREE: "ref_",
    EntityType.MANAGER: "mgr_",
    EntityType.VENUE: "ven_",
}

PREFIX_TO_ENTITY_TYPE: dict[str, EntityType] = {
    prefix: etype for etype, prefix in ENTITY_PREFIXES.items()
}

ENTITY_ID_RE = re.compile(
    r"^(cmp|clb|tem|sea|phs|mch|plr|ref|mgr|ven)_[0-9a-hjkmnp-tv-z]{26}$"
)


def allocate_entity_id(entity_type: EntityType | str) -> str:
    """Allocate a fresh opaque lowercase ULID with the entity type prefix.

    IDs are never derived from names, DOB, external IDs, or cluster membership.
    """
    etype = EntityType(entity_type)
    prefix = ENTITY_PREFIXES[etype]
    return f"{prefix}{str(ULID()).lower()}"


def validate_entity_id(
    entity_id: str,
    expected_type: EntityType | str | None = None,
) -> EntityType:
    """Validate format (and optionally type) of a canonical entity ID."""
    if not isinstance(entity_id, str) or not ENTITY_ID_RE.match(entity_id):
        raise ValueError(f"Invalid canonical entity_id: {entity_id!r}")
    prefix = entity_id[:4]
    actual = PREFIX_TO_ENTITY_TYPE[prefix]
    if expected_type is not None:
        exp = EntityType(expected_type)
        if actual is not exp:
            raise ValueError(
                f"Entity ID {entity_id!r} has type {actual.value!r}, expected {exp.value!r}"
            )
    return actual


@dataclass(frozen=True, order=True, slots=True)
class SourceRefKey:
    """Composite external key (source_system, source_id_type, source_scope, source_id).

    Natural ordering implements the deterministic tiebreak contract required by P0.
    """

    source_system: str
    source_id_type: str
    source_scope: str
    source_id: str

    def __post_init__(self) -> None:
        for field_name in ("source_system", "source_id_type", "source_scope", "source_id"):
            val = getattr(self, field_name)
            if not isinstance(val, str) or not val.strip():
                raise ValueError(f"SourceRefKey.{field_name} must be non-empty string, got {val!r}")
            if val != val.strip():
                object.__setattr__(self, field_name, val.strip())

    def as_tuple(self) -> tuple[str, str, str, str]:
        return (self.source_system, self.source_id_type, self.source_scope, self.source_id)

    def as_token(self) -> str:
        return f"{self.source_system}:{self.source_id_type}:{self.source_scope}:{self.source_id}"


def build_persisted_entity_ref_index(
    assertions_map: Mapping[SourceRefKey, Mapping[str, Any]],
    redirect_map: Mapping[str, str],
    *,
    entity_prefix: str | None = None,
) -> tuple[dict[SourceRefKey, str], dict[str, set[SourceRefKey]]]:
    """Index persisted active/stale assertions onto their live redirected entity_id.

    Returns ``(eid_by_ref, active_refs_by_eid)`` so incremental resolvers can enforce
    within-source exclusivity and whole-cluster vetoes against already-persisted state.
    """

    def _follow(eid: str) -> str:
        seen: set[str] = set()
        cur = eid
        while cur in redirect_map and cur not in seen:
            seen.add(cur)
            cur = redirect_map[cur]
        return cur

    eid_by_ref: dict[SourceRefKey, str] = {}
    active_refs_by_eid: dict[str, set[SourceRefKey]] = defaultdict(set)
    for rk, meta in assertions_map.items():
        status = meta.get("status")
        if status not in ("active", "stale"):
            continue
        live_eid = _follow(str(meta["entity_id"]))
        if entity_prefix is not None and not live_eid.startswith(entity_prefix):
            continue
        eid_by_ref[rk] = live_eid
        if status == "active":
            active_refs_by_eid[live_eid].add(rk)
    return eid_by_ref, active_refs_by_eid


def has_persisted_namespace_conflict(
    keys_a: Iterable[SourceRefKey],
    keys_b: Iterable[SourceRefKey],
    eid_by_ref: Mapping[SourceRefKey, str] | None,
    active_refs_by_eid: Mapping[str, set[SourceRefKey]] | None,
    *,
    manual_force_links: set[tuple[SourceRefKey, SourceRefKey]] | None = None,
) -> bool:
    """Return True if merging keys_a and keys_b would place two distinct IDs from the
    same (source_system, source_id_type, source_scope) on one live entity.
    """
    eid_map = eid_by_ref or {}
    refs_map = active_refs_by_eid or {}
    force_links = manual_force_links or set()

    def _expand(keys: Iterable[SourceRefKey]) -> set[SourceRefKey]:
        expanded = set(keys)
        for k in list(expanded):
            eid = eid_map.get(k)
            if eid is not None:
                expanded.update(refs_map.get(eid, ()))
        return expanded

    exp_a = _expand(keys_a)
    exp_b = _expand(keys_b)
    for ka in exp_a:
        ns_a = (ka.source_system, ka.source_id_type, ka.source_scope)
        for kb in exp_b:
            if ka == kb:
                continue
            if (kb.source_system, kb.source_id_type, kb.source_scope) == ns_a and ka.source_id != kb.source_id:
                pair = (ka, kb) if ka <= kb else (kb, ka)
                if pair not in force_links:
                    return True
    return False
