"""Opaque immutable entity IDs and composite external source reference keys."""

from __future__ import annotations

import re
from dataclasses import dataclass
from enum import Enum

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


@dataclass(frozen=True, order=True)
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
