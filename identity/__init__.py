"""Cross-source entity resolution layer (iceberg.identity.*, Epic #2883 / P0 #2884)."""

from identity.ids import (
    ENTITY_ID_RE,
    ENTITY_PREFIXES,
    EntityType,
    SourceRefKey,
    allocate_entity_id,
    validate_entity_id,
)
from identity.schemas import IDENTITY_TABLES, IDENTITY_VIEWS, apply_ddl, pyiceberg_schemas
from identity.store import (
    CircuitBreakerTripped,
    IdentityStore,
    MergeCandidateMeta,
    ReconcileResult,
    SourceRefRecord,
    VetoViolationError,
    check_hard_vetoes,
    compute_store_fingerprint,
)

__all__ = [
    "ENTITY_ID_RE",
    "ENTITY_PREFIXES",
    "IDENTITY_TABLES",
    "IDENTITY_VIEWS",
    "CircuitBreakerTripped",
    "EntityType",
    "IdentityStore",
    "MergeCandidateMeta",
    "ReconcileResult",
    "SourceRefKey",
    "SourceRefRecord",
    "VetoViolationError",
    "allocate_entity_id",
    "apply_ddl",
    "check_hard_vetoes",
    "compute_store_fingerprint",
    "pyiceberg_schemas",
    "validate_entity_id",
]
