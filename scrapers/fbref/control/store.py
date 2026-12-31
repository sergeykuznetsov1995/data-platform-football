"""PostgreSQL-backed state machine for production FBref ingestion.

All claim, budget, and completion operations are transactional.  Workers may
crash at any point: an expired lease can be reclaimed, while a stale worker is
prevented from committing by the UUID token plus monotonically increasing
lease epoch.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import math
import os
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime
from time import monotonic
from typing import Any, Callable, Iterable, Mapping, Optional, Sequence
from urllib.parse import urlsplit, urlunsplit

from scrapers.base.sql_validator import validate_identifier
from scrapers.fbref.control.migrations import (
    MIGRATION_LOCK_KEY,
    MIGRATIONS,
    SCOPE_CTE_V13 as _FRONTIER_SCOPE_CTE_TEMPLATE,
    SCOPE_SUMMARY_LOCK_KEY,
    bootstrap_statements,
)
from scrapers.fbref.control.models import (
    BudgetReservation,
    CohortTarget,
    CompetitionRegistryEntry,
    CurrentSeasonRemediationEvidence,
    FrontierProvenance,
    FrontierTarget,
    ObservationLease,
    SeasonAlias,
    SeasonRegistryEntry,
    TargetLease,
    ThrottleSlot,
)
from scrapers.fbref.control.replay_effects import (
    build_replay_control_effects,
    make_replay_control_refresh_id,
    make_replay_control_target_id,
    normalize_replay_control_effects,
)
from scrapers.fbref.policy import (
    CURRENT_ENRICHMENT,
    DISCOVERY_SPINE_PAGE_KINDS,
    OTHER_PUBLICATION_CRITICAL_PAGE_KINDS,
    PUBLICATION_FRESHNESS_PAGE_KINDS,
)
from scrapers.fbref.settings import (
    DEFAULT_DOMAIN_INTERVAL_SECONDS,
    MIN_DOMAIN_INTERVAL_SECONDS,
)


class ControlStoreError(RuntimeError):
    """Base exception for control-plane failures."""


class ControlStoreConfigError(ControlStoreError):
    """The PostgreSQL connection configuration is missing or invalid."""


class MigrationError(ControlStoreError):
    """The installed migration history differs from this code version."""


class BudgetExceeded(ControlStoreError):
    """A fail-closed request or byte budget cannot fund a reservation."""


class LeaseLost(ControlStoreError):
    """A worker tried to mutate a target after losing its fenced lease."""


class StateConflict(ControlStoreError):
    """An idempotency key already exists with different immutable data."""


class _ScopeBackfillCursor:
    """Keep every statement inside the remaining batch time budget."""

    def __init__(self, cursor: Any, seconds: float = 25):
        self._cursor = cursor
        self._deadline = monotonic() + seconds

    def execute(self, sql, params=None):
        remaining_ms = math.ceil((self._deadline - monotonic()) * 1000)
        if remaining_ms <= 0:
            raise TimeoutError("page scope backfill batch exceeded its time budget")
        self._cursor.execute("SELECT set_config('statement_timeout', %s, true)",
                             (f"{remaining_ms}ms",))
        self._cursor.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self._cursor, name)


ConnectionFactory = Callable[[str], Any]
_CONTROL_URI_ENV = "FBREF_CONTROL_DB_URI"
_AIRFLOW_URI_ENV = "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"
_DATASET_STATES = {"pending", "succeeded", "failed", "skipped"}
_AVAILABILITY_STATES = {
    "available",
    "empty",
    "restricted",
    "not_applicable",
    "duplicate",
    "layout_only",
    "unknown",
    "error",
}
_SEASON_ALIAS_KINDS = {"source", "label", "url", "legacy", "operator"}
_RECOVERY_RUN_TYPES = {"current", "backfill"}
_PAGE_KIND_SLA_SECONDS = {
    "competition_index": 86_400,
    "schedule": 86_400,
    "match": 86_400,
    "competition": 604_800,
    "season": 604_800,
    "season_stats": 604_800,
    "standings": 604_800,
    "squad": 2_419_200,
    "player": 2_592_000,
    "matchlog": 2_592_000,
}
_PAGE_KIND_SLA_VALUES = ", ".join(
    f"('{page_kind}', {seconds})"
    for page_kind, seconds in sorted(_PAGE_KIND_SLA_SECONDS.items())
)
_PENDING_MATCH_SAMPLE_LIMIT = 10
# A season handover only moves addresses that carry the season in their path:
# the season overview and the per-season subpages FBref publishes under the
# bare competition URL while that edition is the current one.
_ROLLOVER_RELEASABLE_PAGE_KINDS = {
    "season",
    "schedule",
    "standings",
    "season_stats",
}
_MAX_FRONTIER_DISCOVERY_TARGETS = 1000
_MAX_FRONTIER_DISCOVERY_EDGES = 5000
_PUBLICATION_SCHEMA_VERSION = "publication-generation-v1"
_PUBLICATION_WRITER_FENCE = "fbref-control:publication-writer-fence"
_PUBLICATION_PHASES = {
    "writing",
    "ready",
    "consuming",
    "published",
    "abandoned",
    "failed",
}


_FRONTIER_SCOPE_CTE = _FRONTIER_SCOPE_CTE_TEMPLATE.format(
    with_clause="WITH ",
    declared_candidate_join="",
    edge_candidate_join="",
)

_SUMMARY_SCOPE_DECLARED_SQL = """
    WITH declared_scope AS (
        SELECT frontier.target_id, frontier.source,
               frontier.source_ids ->> 'competition_id' AS competition_id,
               frontier.source_ids ->> 'season_id' AS season_id
        FROM fbref_control.page_frontier AS frontier
        WHERE frontier.source_ids ? 'competition_id'
        UNION ALL
        SELECT summary.target_id, child.source,
               raw ->> 'competition_id' AS competition_id,
               raw ->> 'season_id' AS season_id
        FROM fbref_control.page_scope_summary AS summary
        JOIN fbref_control.page_frontier AS child
          ON child.target_id = summary.target_id
        CROSS JOIN LATERAL jsonb_array_elements(summary.provenance_scopes) AS raw
        WHERE summary.is_complete
          AND raw ->> 'competition_id' IS NOT NULL
    ),
"""
_FRONTIER_SUMMARY_SCOPE_CTE = (
    _SUMMARY_SCOPE_DECLARED_SQL
    + "    canonical_scope AS ("
    + _FRONTIER_SCOPE_CTE_TEMPLATE.split("    canonical_scope AS (", 1)[1]
)

_SUMMARY_SCOPE_ROLLUP_SELECT_BODY = """        SELECT summary.target_id,
               jsonb_array_length(summary.scopes) AS scope_count,
               summary.competition_missing,
               summary.has_female,
               summary.has_unknown,
               summary.has_current_ownership,
               summary.inactive_competition,
               summary.invalid_season,
               CASE
                   WHEN scope_frontier.page_kind <> 'competition'
                    AND NOT COALESCE(summary.competition_missing, true)
                    AND NOT COALESCE(summary.inactive_competition, true)
                    AND scope_frontier.refresh_policy <> 'historical_once'
                     THEN COALESCE(summary.has_current_ownership, false)
                   ELSE EXISTS (
                       SELECT 1
                       FROM jsonb_to_recordset(summary.scopes)
                           AS sc(competition_id text, season_id text)
                       JOIN fbref_control.season_registry AS sr
                         ON sr.source = scope_frontier.source
                        AND sr.competition_id = sc.competition_id
                        AND sr.season_id = sc.season_id
                       WHERE sc.season_id IS NOT NULL
                         AND sr.lifecycle_state = 'present'
                         AND sr.present
                         AND sr.is_current
                   )
               END AS has_current_season,
               (summary.scopes @> '[{"season_id": null}]'::jsonb)
                   AS has_competition_scope"""

_FULL_SUMMARY_SCOPE_ROLLUP_CTE = (
    "    WITH canonical_scope AS (\n"
    "        SELECT summary.target_id,\n"
    "               scope_frontier.source,\n"
    "               sc.competition_id,\n"
    "               sc.season_id\n"
    "        FROM fbref_control.page_scope_summary AS summary\n"
    "        JOIN fbref_control.page_frontier AS scope_frontier\n"
    "          ON scope_frontier.target_id = summary.target_id\n"
    "        CROSS JOIN LATERAL jsonb_to_recordset(summary.scopes)\n"
    "            AS sc(competition_id text, season_id text)\n"
    "    ),\n"
    "    scope_rollup AS (\n"
    + _SUMMARY_SCOPE_ROLLUP_SELECT_BODY
    + "\n        FROM fbref_control.page_scope_summary AS summary"
    + "\n        JOIN fbref_control.page_frontier AS scope_frontier"
    + "\n          ON scope_frontier.target_id = summary.target_id"
    + "\n        WHERE jsonb_array_length(summary.scopes) > 0\n    )\n"
)


def _summary_scope_cte_for_candidates(
    candidate_sql: str,
    *,
    include_canonical_scope: bool = False,
) -> str:
    """Return precomputed page_scope_summary rollup narrowed to candidates."""
    if "{" in candidate_sql or "}" in candidate_sql:
        raise ValueError("candidate_sql must not contain format placeholders")
    canonical_sql = ""
    if include_canonical_scope:
        canonical_sql = (
            "    canonical_scope AS (\n"
            "        SELECT summary.target_id,\n"
            "               scope_frontier.source,\n"
            "               sc.competition_id,\n"
            "               sc.season_id\n"
            "        FROM scope_candidates AS candidate\n"
            "        JOIN fbref_control.page_scope_summary AS summary\n"
            "          ON summary.target_id = candidate.target_id\n"
            "        JOIN fbref_control.page_frontier AS scope_frontier\n"
            "          ON scope_frontier.target_id = summary.target_id\n"
            "        CROSS JOIN LATERAL jsonb_to_recordset(summary.scopes)\n"
            "            AS sc(competition_id text, season_id text)\n"
            "    ),\n"
        )
    return (
        "WITH scope_candidates AS MATERIALIZED (\n"
        f"{candidate_sql}\n"
        "    ),\n"
        + canonical_sql
        + "    scope_rollup AS (\n"
        + _SUMMARY_SCOPE_ROLLUP_SELECT_BODY
        + "\n        FROM scope_candidates AS candidate"
        + "\n        JOIN fbref_control.page_scope_summary AS summary"
        + "\n          ON summary.target_id = candidate.target_id"
        + "\n        JOIN fbref_control.page_frontier AS scope_frontier"
        + "\n          ON scope_frontier.target_id = summary.target_id"
        + "\n        WHERE jsonb_array_length(summary.scopes) > 0\n    )\n"
    )


def _frontier_scope_cte_for_candidates(candidate_sql: str) -> str:
    """Return the shared scope rollup restricted to ``candidate_sql`` targets.

    The rollup itself is unchanged: both UNION branches only gain a join onto
    the candidate set, so the ``scope_rollup`` row of a candidate target is
    identical to the row the full-frontier form produces.  ``MATERIALIZED`` is
    mandatory - an inlined candidate body would evaluate ``clock_timestamp()``
    once per reference and let the two branches disagree about the set.
    """
    if "{" in candidate_sql or "}" in candidate_sql:
        raise ValueError("candidate_sql must not contain format placeholders")
    return _FRONTIER_SCOPE_CTE_TEMPLATE.format(
        with_clause=(
            "WITH scope_candidates AS MATERIALIZED (\n"
            f"{candidate_sql}\n"
            "    ),\n    "
        ),
        declared_candidate_join=(
            "\n        JOIN scope_candidates AS candidate"
            "\n          ON candidate.target_id = frontier.target_id"
        ),
        edge_candidate_join=(
            "\n        JOIN scope_candidates AS candidate"
            "\n          ON candidate.target_id = edge.child_target_id"
        ),
    )


def _postgres_dsn(uri: str) -> str:
    candidate = uri.strip()
    if not candidate:
        raise ControlStoreConfigError("FBref control database URI is empty")
    parsed = urlsplit(candidate)
    scheme = parsed.scheme.lower()
    if scheme in {"postgresql+psycopg2", "postgresql+psycopg"}:
        scheme = "postgresql"
    elif scheme == "postgres":
        scheme = "postgresql"
    if scheme != "postgresql" or not parsed.netloc:
        raise ControlStoreConfigError(
            "FBref control state requires a PostgreSQL URI"
        )
    return urlunsplit((scheme, parsed.netloc, parsed.path, parsed.query, ""))


def resolve_control_db_uri(
    environ: Optional[Mapping[str, str]] = None,
) -> str:
    """Resolve an explicit URI, then Airflow's configured metadata URI."""
    env = os.environ if environ is None else environ
    explicit = env.get(_CONTROL_URI_ENV, "").strip()
    if explicit:
        return _postgres_dsn(explicit)
    airflow_env = env.get(_AIRFLOW_URI_ENV, "").strip()
    if airflow_env:
        return _postgres_dsn(airflow_env)

    try:
        from airflow.configuration import conf

        airflow_default = conf.get("database", "sql_alchemy_conn").strip()
    except (ImportError, AttributeError, KeyError):
        airflow_default = ""
    if airflow_default:
        return _postgres_dsn(airflow_default)
    raise ControlStoreConfigError(
        f"Set {_CONTROL_URI_ENV} or {_AIRFLOW_URI_ENV} to the Airflow "
        "PostgreSQL database URI"
    )


def make_control_run_id(airflow_run_id: object, *, dag_id: object) -> str:
    """Map Airflow's free-form DAG/run identity to a stable UUID."""
    airflow_id = _text(airflow_run_id, "airflow_run_id")
    dag = _text(dag_id, "dag_id")
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"fbref-control:{dag}:{airflow_id}"))


def make_logical_refresh_id(run_id: object, target_id: object) -> str:
    """Return a stable retry-safe refresh UUID for one run/target pair."""
    run = str(uuid.UUID(str(run_id)))
    target = str(target_id).strip()
    if not target:
        raise ValueError("target_id must not be empty")
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"fbref:{run}:{target}"))


def make_budget_reservation_id(attempt_id: object) -> str:
    """Return the retry-safe budget idempotency key for one fetch attempt."""
    attempt = str(uuid.UUID(str(attempt_id)))
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"fbref-budget:{attempt}"))


def make_clearance_tail_reservation_id(session_id: object) -> str:
    """Return the retry-stable zero-request tail reservation identity."""

    session = str(uuid.UUID(str(session_id)))
    return str(
        uuid.uuid5(uuid.NAMESPACE_URL, f"fbref-clearance-tail:{session}")
    )


def make_frontier_provenance_id(
    *,
    parent_target_id: object,
    child_target_id: object,
    relation: object,
    parent_content_hash: object,
    parser_version: object,
    carried_competition_id: Optional[object] = None,
    carried_season_id: Optional[object] = None,
) -> str:
    """Return the stable identity of one immutable discovery edge."""
    competition = (
        None
        if carried_competition_id is None
        else _text(carried_competition_id, "carried_competition_id")
    )
    season = (
        None
        if carried_season_id is None
        else _text(carried_season_id, "carried_season_id")
    )
    if season is not None and competition is None:
        raise ValueError("A carried season requires a carried competition")
    identity = json.dumps(
        [
            _text(parent_target_id, "parent_target_id"),
            _text(child_target_id, "child_target_id"),
            _text(relation, "relation"),
            competition,
            season,
            _text(parent_content_hash, "parent_content_hash"),
            _text(parser_version, "parser_version"),
        ],
        separators=(",", ":"),
    )
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"fbref-provenance:{identity}"))


def _uuid(value: object, name: str) -> str:
    try:
        return str(uuid.UUID(str(value)))
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError(f"{name} must be a UUID") from exc


def _text(value: object, name: str) -> str:
    normalized = str(value).strip()
    if not normalized:
        raise ValueError(f"{name} must not be empty")
    return normalized


def _current_season_index_mapping(
    evidence: CurrentSeasonRemediationEvidence,
) -> dict[str, Any]:
    return {
        "schema_version": "fbref-current-season-index-evidence-v1",
        "snapshot_id": _uuid(evidence.index_snapshot_id, "index_snapshot_id"),
        "run_id": _uuid(evidence.index_run_id, "index_run_id"),
        "content_hash": _text(
            evidence.index_content_hash, "index_content_hash"
        ),
        "raw": {
            "attempt_id": _uuid(
                evidence.index_attempt_id, "index_attempt_id"
            ),
            "content_hash": _text(
                evidence.index_content_hash, "index_content_hash"
            ),
            "logical_refresh_id": _uuid(
                evidence.index_logical_refresh_id,
                "index_logical_refresh_id",
            ),
            "manifest_key": _text(
                evidence.index_raw_manifest_key,
                "index_raw_manifest_key",
            ),
            "target_id": _text(evidence.index_target_id, "index_target_id"),
        },
        "advertised": {
            "label": _text(evidence.advertised_label, "advertised_label"),
            "href": _text(evidence.advertised_href, "advertised_href"),
            "season_id": _text(
                evidence.advertised_season_id,
                "advertised_season_id",
            ),
        },
    }


def _normalized_current_season_remediation_evidence(
    evidence: Sequence[CurrentSeasonRemediationEvidence],
) -> list[CurrentSeasonRemediationEvidence]:
    items = list(evidence)
    if not 1 <= len(items) <= 25:
        raise ValueError("current-season remediation requires 1..25 inputs")
    normalized = []
    seen = set()
    history_runs = set()
    for item in items:
        if not isinstance(item, CurrentSeasonRemediationEvidence):
            raise TypeError("remediation evidence has the wrong type")
        competition_id = _text(item.competition_id, "competition_id")
        if competition_id in seen:
            raise ValueError("remediation competition IDs must be unique")
        seen.add(competition_id)
        _current_season_index_mapping(item)
        _text(item.resolved_season_id, "resolved_season_id")
        history_runs.add(_uuid(item.history_run_id, "history_run_id"))
        _uuid(item.history_attempt_id, "history_attempt_id")
        _text(item.history_target_id, "history_target_id")
        _uuid(item.history_logical_refresh_id, "history_logical_refresh_id")
        _text(item.history_content_hash, "history_content_hash")
        _text(item.history_raw_manifest_key, "history_raw_manifest_key")
        normalized.append(item)
    if len(history_runs) != 1:
        raise ValueError("one remediation batch must use one history source run")
    return sorted(normalized, key=lambda item: item.competition_id)


def _recovery_run_type(value: object) -> str:
    """Return one autonomous raw-recovery lane, rejecting every other type."""

    try:
        normalized = _text(value, "run_type").casefold()
    except ValueError:
        raise ValueError("run_type must be current or backfill") from None
    if normalized not in _RECOVERY_RUN_TYPES:
        raise ValueError("run_type must be current or backfill")
    return normalized


def _non_negative(value: object, name: str) -> int:
    normalized = int(value)
    if normalized < 0:
        raise ValueError(f"{name} must be non-negative")
    return normalized


def _json(value: Optional[Mapping[str, Any]]) -> str:
    return json.dumps(dict(value or {}), sort_keys=True, separators=(",", ":"))


def _evidence_sha256(value: Mapping[str, Any]) -> str:
    """Hash one immutable evidence object using the control JSON encoding."""

    return hashlib.sha256(_json(value).encode("utf-8")).hexdigest()


def _json_mapping(value: object, name: str) -> dict[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError as exc:
            raise StateConflict(f"{name} is not valid JSON") from exc
    if not isinstance(value, Mapping):
        raise StateConflict(f"{name} must be a JSON object")
    return dict(value)


def _detached_json_mapping(value: object, name: str) -> dict[str, Any]:
    """Validate and detach a mapping before persisting it as JSON."""

    if not isinstance(value, Mapping):
        raise ValueError(f"{name} must be a mapping")
    try:
        detached = json.loads(_json(value))
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be JSON serializable") from exc
    if not isinstance(detached, dict):  # pragma: no cover - _json guarantees it
        raise ValueError(f"{name} must be a JSON object")
    return detached


_REPLAY_CONTROL_TARGET_FIELDS = {
    "ordinal",
    "target_id",
    "logical_refresh_id",
    "page_kind",
    "source_ids",
    "canonical_url",
    "content_hash",
    "parser_version",
    "typed_parser_version",
    "stateful_parser_version",
    "evidence_class",
}


def _replay_control_targets(
    values: Sequence[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    if not isinstance(values, Sequence) or isinstance(values, (str, bytes)):
        raise ValueError("replay control targets must be a sequence")
    if not 1 <= len(values) <= 25:
        raise ValueError("replay control target count must be between 1 and 25")
    normalized = []
    for expected_ordinal, value in enumerate(values):
        if not isinstance(value, Mapping) or set(value) != (
            _REPLAY_CONTROL_TARGET_FIELDS
        ):
            raise ValueError("replay control target fields are invalid")
        ordinal = value.get("ordinal")
        if ordinal != expected_ordinal:
            raise ValueError("replay control target ordinals must be contiguous")
        target_id = _text(value.get("target_id"), "target_id")
        page_kind = _text(value.get("page_kind"), "page_kind").casefold()
        source_ids = _detached_json_mapping(
            value.get("source_ids"), "source_ids"
        )
        match_id = _text(source_ids.get("match_id"), "match_id")
        if page_kind != "match" or target_id != f"fbref:match:{match_id}":
            raise ValueError("replay control target must be a canonical match")
        normalized.append(
            {
                "ordinal": expected_ordinal,
                "target_id": target_id,
                "logical_refresh_id": _uuid(
                    value.get("logical_refresh_id"),
                    "logical_refresh_id",
                ),
                "page_kind": page_kind,
                "source_ids": source_ids,
                "canonical_url": _text(
                    value.get("canonical_url"), "canonical_url"
                ),
                "content_hash": _text(
                    value.get("content_hash"), "content_hash"
                ),
                "parser_version": _text(
                    value.get("parser_version"), "parser_version"
                ),
                "typed_parser_version": _text(
                    value.get("typed_parser_version"),
                    "typed_parser_version",
                ),
                "stateful_parser_version": _text(
                    value.get("stateful_parser_version"),
                    "stateful_parser_version",
                ),
                "evidence_class": _text(
                    value.get("evidence_class"), "evidence_class"
                ),
            }
        )
    identities = (
        [item["target_id"] for item in normalized],
        [item["logical_refresh_id"] for item in normalized],
    )
    if any(len(items) != len(set(items)) for items in identities):
        raise ValueError("replay control target identity is duplicate")
    return normalized


def _publication_metadata(
    metadata: object,
    *,
    source: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return mutable run metadata and its validated publication envelope."""

    run_metadata = _json_mapping(metadata, "crawl run metadata")
    publication = _json_mapping(
        run_metadata.get("publication"), "publication metadata"
    )
    if publication.get("schema_version") != _PUBLICATION_SCHEMA_VERSION:
        raise StateConflict("Publication metadata schema is unsupported")
    if publication.get("source") != source:
        raise StateConflict("Publication generation belongs to another source")
    phase = publication.get("phase")
    if phase not in _PUBLICATION_PHASES:
        raise StateConflict("Publication generation phase is invalid")
    publication["binding"] = _json_mapping(
        publication.get("binding"), "publication binding"
    )
    run_metadata["publication"] = publication
    return run_metadata, publication


def _publication_ttl(value: object) -> int:
    ttl = int(value)
    if not 60 <= ttl <= 14 * 24 * 60 * 60:
        raise ValueError("publication lock ttl_seconds must be 60..1209600")
    return ttl


def _sha256_hex(value: object, name: str) -> str:
    normalized = str(value).strip().lower()
    if len(normalized) != 64 or any(
        character not in "0123456789abcdef" for character in normalized
    ):
        raise ValueError(f"{name} must be a SHA256 hex digest")
    return normalized


def _raw_baseline_evidence(value: Mapping[str, Any]) -> dict[str, Any]:
    evidence = dict(value)
    schema_version = _text(
        evidence.get("schema_version"), "raw baseline schema_version"
    )
    if not schema_version.startswith("fbref-raw-inventory-v"):
        raise ValueError("raw baseline schema_version is unsupported")
    return {
        "schema_version": schema_version,
        "raw_root_sha256": _sha256_hex(
            evidence.get("raw_root_sha256"), "raw baseline raw_root_sha256"
        ),
        "object_count": _non_negative(
            evidence.get("object_count"), "raw baseline object_count"
        ),
        "encoded_bytes": _non_negative(
            evidence.get("encoded_bytes"), "raw baseline encoded_bytes"
        ),
        "fingerprint_sha256": _sha256_hex(
            evidence.get("fingerprint_sha256"),
            "raw baseline fingerprint_sha256",
        ),
        "baseline_sha256": _sha256_hex(
            evidence.get("baseline_sha256"), "raw baseline baseline_sha256"
        ),
    }


def _attempt_snapshot(attempt_ids: Iterable[object]) -> dict[str, Any]:
    normalized_ids = sorted(_uuid(item, "attempt_id") for item in attempt_ids)
    encoded = json.dumps(
        normalized_ids, sort_keys=True, separators=(",", ":")
    ).encode("ascii")
    return {
        "schema_version": "fbref-raw-attempt-snapshot-v1",
        "successful_attempt_count": len(normalized_ids),
        "successful_attempt_ids_sha256": hashlib.sha256(encoded).hexdigest(),
    }


def _validated_attempt_snapshot(value: Mapping[str, Any]) -> dict[str, Any]:
    snapshot = dict(value)
    if snapshot.get("schema_version") != "fbref-raw-attempt-snapshot-v1":
        raise StateConflict("raw fetch attempt snapshot schema is unsupported")
    return {
        "schema_version": "fbref-raw-attempt-snapshot-v1",
        "successful_attempt_count": _non_negative(
            snapshot.get("successful_attempt_count"),
            "successful_attempt_count",
        ),
        "successful_attempt_ids_sha256": _sha256_hex(
            snapshot.get("successful_attempt_ids_sha256"),
            "successful_attempt_ids_sha256",
        ),
    }


def _raw_audit_evidence(value: Mapping[str, Any]) -> dict[str, Any]:
    evidence = dict(value)
    if evidence.get("schema_version") != "fbref-raw-audit-anchor-v1":
        raise StateConflict("raw audit anchor schema is unsupported")
    if str(evidence.get("status") or "").casefold() != "passed":
        raise StateConflict("raw audit anchor must have passed status")
    run_type = str(evidence.get("run_type") or "").strip().casefold()
    if run_type not in {"current", "backfill", "replay"}:
        raise StateConflict("raw audit anchor run_type is unsupported")
    failure_count = _non_negative(
        evidence.get("failure_count"), "raw audit failure_count"
    )
    if failure_count:
        raise StateConflict("passed raw audit anchor has failures")
    zero_delta_required = evidence.get("zero_delta_required")
    if not isinstance(zero_delta_required, bool):
        raise StateConflict("raw audit zero_delta_required must be boolean")
    successful_attempt_count = _non_negative(
        evidence.get("successful_attempt_count"),
        "raw audit successful_attempt_count",
    )
    audited_attempt_count = _non_negative(
        evidence.get("audited_attempt_count"),
        "raw audit audited_attempt_count",
    )
    if audited_attempt_count != successful_attempt_count:
        raise StateConflict("raw audit did not audit every successful attempt")
    return {
        "schema_version": "fbref-raw-audit-anchor-v1",
        "status": "passed",
        "run_type": run_type,
        "audited_control_run_id": _uuid(
            evidence.get("audited_control_run_id"),
            "audited_control_run_id",
        ),
        "processing_control_run_id": _uuid(
            evidence.get("processing_control_run_id"),
            "processing_control_run_id",
        ),
        "successful_attempt_count": successful_attempt_count,
        "audited_attempt_count": audited_attempt_count,
        "failure_count": 0,
        "zero_delta_required": zero_delta_required,
        "attempt_snapshot_sha256": _sha256_hex(
            evidence.get("attempt_snapshot_sha256"),
            "raw audit attempt_snapshot_sha256",
        ),
        "artifact_sha256": _sha256_hex(
            evidence.get("artifact_sha256"),
            "raw audit artifact_sha256",
        ),
        "artifact": _text(evidence.get("artifact"), "raw audit artifact"),
    }


def _ordered_texts(value: object, name: str) -> list[str]:
    if isinstance(value, (str, bytes)) or not isinstance(value, Sequence):
        raise ValueError(f"{name} must be a sequence")
    rendered = [_text(item, name) for item in value]
    if len(rendered) != len(set(rendered)):
        raise ValueError(f"{name} contains duplicates")
    return rendered


def _acceptance_cohort_evidence(value: Mapping[str, Any]) -> dict[str, Any]:
    evidence = dict(value)
    if evidence.get("schema_version") != "fbref-acceptance-cohort-v1":
        raise StateConflict("acceptance cohort schema is unsupported")
    if str(evidence.get("status") or "").casefold() != "frozen":
        raise StateConflict("acceptance cohort must have frozen status")
    scope = str(evidence.get("scope") or "").strip().casefold()
    if scope not in {"current", "history"}:
        raise ValueError("acceptance cohort scope must be current or history")
    target_ids = _ordered_texts(evidence.get("target_ids"), "target_ids")
    if not 1 <= len(target_ids) <= 25:
        raise ValueError("acceptance cohort must contain between 1 and 25 targets")
    cohort_size = _non_negative(evidence.get("cohort_size"), "cohort_size")
    if cohort_size != len(target_ids):
        raise StateConflict("acceptance cohort size does not match target_ids")
    encoded = json.dumps(
        target_ids, ensure_ascii=True, separators=(",", ":")
    ).encode("ascii")
    cohort_sha256 = hashlib.sha256(encoded).hexdigest()
    supplied_hash = _sha256_hex(
        evidence.get("cohort_sha256"), "cohort_sha256"
    )
    if supplied_hash != cohort_sha256:
        raise StateConflict("acceptance cohort hash does not match target_ids")
    required_page_kinds = _ordered_texts(
        evidence.get("required_page_kinds"), "required_page_kinds"
    )
    if not required_page_kinds:
        raise ValueError("required_page_kinds must not be empty")
    required_routes = _ordered_texts(
        evidence.get("required_routes", ()), "required_routes"
    )
    slots = evidence.get("coverage_slots")
    if not isinstance(slots, Mapping) or not slots:
        raise ValueError("coverage_slots must be a non-empty mapping")
    coverage_slots = {
        _text(slot, "coverage slot"): _text(target, "coverage target")
        for slot, target in sorted(slots.items(), key=lambda item: str(item[0]))
    }
    if len(set(coverage_slots.values())) != len(coverage_slots):
        raise ValueError("coverage_slots must select distinct targets")
    if set(coverage_slots.values()) != set(target_ids):
        raise StateConflict("coverage_slots must cover the exact cohort")
    return {
        "schema_version": "fbref-acceptance-cohort-v1",
        "status": "frozen",
        "scope": scope,
        "cohort_size": cohort_size,
        "cohort_sha256": cohort_sha256,
        "target_ids": target_ids,
        "required_page_kinds": required_page_kinds,
        "required_routes": required_routes,
        "coverage_slots": coverage_slots,
    }


def _count_mapping(value: object, name: str) -> dict[str, int]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{name} must be a mapping")
    return {
        _text(key, name): _non_negative(count, name)
        for key, count in sorted(value.items(), key=lambda item: str(item[0]))
    }


def _bronze_acceptance_evidence(
    value: Mapping[str, Any], *, replay: bool
) -> dict[str, Any]:
    evidence = dict(value)
    schema = (
        "fbref-bronze-acceptance-replay-v1"
        if replay
        else "fbref-bronze-acceptance-v1"
    )
    if evidence.get("schema_version") != schema:
        raise StateConflict("bronze acceptance schema is unsupported")
    if str(evidence.get("status") or "").casefold() != "passed":
        raise StateConflict("bronze acceptance evidence must have passed status")
    strict_gates = evidence.get("strict_gates")
    if not isinstance(strict_gates, Mapping) or not strict_gates:
        raise ValueError("strict_gates must be a non-empty mapping")
    # JSON round-tripping rejects unserializable objects and detaches caller
    # owned dictionaries before they become immutable run metadata.
    normalized_gates = json.loads(_json(dict(strict_gates)))
    normalized = {
        "schema_version": schema,
        "status": "passed",
        "processing_control_run_id": _uuid(
            evidence.get("processing_control_run_id"),
            "processing_control_run_id",
        ),
        "scope": _text(evidence.get("scope"), "scope").casefold(),
        "cohort_size": _non_negative(
            evidence.get("cohort_size"), "cohort_size"
        ),
        "cohort_sha256": _sha256_hex(
            evidence.get("cohort_sha256"), "cohort_sha256"
        ),
        "page_kind_counts": _count_mapping(
            evidence.get("page_kind_counts"), "page_kind_counts"
        ),
        "route_counts": _count_mapping(
            evidence.get("route_counts"), "route_counts"
        ),
        "strict_gates": normalized_gates,
    }
    if replay:
        normalized["source_control_run_id"] = _uuid(
            evidence.get("source_control_run_id"), "source_control_run_id"
        )
    if normalized["scope"] not in {"current", "history"}:
        raise ValueError("bronze acceptance scope must be current or history")
    if normalized["cohort_size"] <= 0:
        raise ValueError("bronze acceptance cohort must not be empty")
    if sum(normalized["page_kind_counts"].values()) != normalized["cohort_size"]:
        raise StateConflict("page_kind_counts do not match acceptance cohort")
    if sum(normalized["route_counts"].values()) != normalized["cohort_size"]:
        raise StateConflict("route_counts do not match acceptance cohort")
    return normalized


def _validated_replay_pipeline_metrics(
    value: Mapping[str, Any],
) -> dict[str, Any]:
    evidence = dict(value)
    required = {
        "schema_version",
        "control_run_id",
        "schema",
        "mode",
        "elapsed_seconds",
        "match_count",
        "match_keys_sha256",
        "statement_counts",
        "artifact_sha256",
    }
    if set(evidence) != required:
        raise ValueError("replay pipeline metrics fields are invalid")
    if evidence.get("schema_version") != "fbref-pipeline-run-metrics-v1":
        raise StateConflict("replay pipeline metrics schema is unsupported")
    elapsed = evidence.get("elapsed_seconds")
    if (
        isinstance(elapsed, bool)
        or not isinstance(elapsed, (int, float))
        or not math.isfinite(float(elapsed))
        or float(elapsed) <= 0
    ):
        raise ValueError("elapsed_seconds must be a positive finite number")
    match_count = evidence.get("match_count")
    if (
        isinstance(match_count, bool)
        or not isinstance(match_count, int)
        or match_count < 1
    ):
        raise ValueError("match_count must be a positive integer")
    counts = evidence.get("statement_counts")
    if not isinstance(counts, Mapping) or set(counts) != {
        "execute",
        "execute_committing",
    }:
        raise ValueError("statement_counts are invalid")
    normalized_counts = {}
    for key in ("execute", "execute_committing"):
        count = counts.get(key)
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise ValueError("statement_counts are invalid")
        normalized_counts[key] = count
    if sum(normalized_counts.values()) <= 0:
        raise ValueError("statement_counts must prove at least one statement")
    mode = str(evidence.get("mode") or "").strip().casefold()
    if mode not in {"sequential", "batch"}:
        raise ValueError("replay pipeline metrics mode is invalid")
    core = {
        "schema_version": "fbref-pipeline-run-metrics-v1",
        "control_run_id": _uuid(
            evidence.get("control_run_id"), "control_run_id"
        ),
        "schema": validate_identifier(
            _text(evidence.get("schema"), "schema"), "schema"
        ),
        "mode": mode,
        "elapsed_seconds": float(elapsed),
        "match_count": match_count,
        "match_keys_sha256": _sha256_hex(
            evidence.get("match_keys_sha256"), "match_keys_sha256"
        ),
        "statement_counts": normalized_counts,
    }
    artifact_sha256 = hashlib.sha256(_json(core).encode("utf-8")).hexdigest()
    supplied_sha256 = _sha256_hex(
        evidence.get("artifact_sha256"), "artifact_sha256"
    )
    if supplied_sha256 != artifact_sha256:
        raise StateConflict("replay pipeline metrics digest does not match")
    return {**core, "artifact_sha256": artifact_sha256}


def _row_dict(cursor: Any, row: Any) -> Optional[dict]:
    if row is None:
        return None
    if isinstance(row, Mapping):
        return dict(row)
    description = cursor.description or ()
    names = [getattr(item, "name", item[0]) for item in description]
    return dict(zip(names, row))


def _fetchone(cursor: Any) -> Optional[dict]:
    return _row_dict(cursor, cursor.fetchone())


def _fetchall(cursor: Any) -> list[dict]:
    return [dict(_row_dict(cursor, row) or {}) for row in cursor.fetchall()]


def _budget_from_row(row: Mapping[str, Any]) -> BudgetReservation:
    return BudgetReservation(
        reservation_id=str(row["reservation_id"]),
        run_id=str(row["run_id"]),
        logical_refresh_id=str(row["logical_refresh_id"]),
        requests_reserved=int(row["requests_reserved"]),
        bytes_reserved=int(row["bytes_reserved"]),
        status=str(row["status"]),
        requests_used=(
            None
            if row.get("requests_used") is None
            else int(row["requests_used"])
        ),
        bytes_used=(
            None if row.get("bytes_used") is None else int(row["bytes_used"])
        ),
    )


# pipeline.MAX_PARSE_DEFERRALS_PER_TARGET + 1: every transient error one raw
# can collect in a run before its deferrals run out (#1915).
_MAX_DEFERRED_PARSE_ERRORS = 3

_DEFERRED_PARSE_ATTEMPT_SQL = """EXISTS (
    SELECT 1
    FROM fbref_control.observation_processing AS carried
    WHERE carried.logical_refresh_id = attempt.logical_refresh_id
      AND carried.status = 'failed'
      AND %s::jsonb @> jsonb_build_array(jsonb_build_object(
        'run_id', attempt.run_id::text,
        'attempt_id', attempt.attempt_id::text,
        'logical_refresh_id', attempt.logical_refresh_id::text,
        'target_id', attempt.target_id,
        'content_hash', attempt.content_hash,
        'raw_manifest_key', attempt.raw_manifest_key,
        'parser_version', carried.parser_version,
        'typed_parser_version', carried.typed_parser_version,
        'stateful_parser_version', carried.stateful_parser_version,
        'failed_updated_at', extract(epoch from carried.updated_at)::text
      ))
)"""


# Raw already parsed successfully by an older parser generation (#2050). The
# callers exclude exact current-version successes first, so any remaining full
# success is a prior version.  A failure recorded after it (a current parser
# refusing the same bytes) is a real error, not version lag.
_PARSER_VERSION_LAG_SQL = """EXISTS (
    SELECT 1
    FROM fbref_control.observation_processing AS prior
    WHERE prior.logical_refresh_id = attempt.logical_refresh_id
      AND prior.status = 'succeeded'
      AND prior.generic_status = 'succeeded'
      AND prior.typed_status IN ('succeeded', 'skipped')
      AND prior.stateful_status IN ('succeeded', 'skipped')
      AND prior.validation_status = 'succeeded'
      AND NOT EXISTS (
        SELECT 1
        FROM fbref_control.observation_processing AS later_failed
        WHERE later_failed.logical_refresh_id = attempt.logical_refresh_id
          AND later_failed.status = 'failed'
          AND later_failed.updated_at > prior.updated_at
      )
)"""

# The newest successful raw of its target (#1332).  Older raw of the same
# target is superseded content: re-parsing it is wasted work at best.
_LATEST_RAW_ATTEMPT_SQL = """NOT EXISTS (
    SELECT 1
    FROM fbref_control.fetch_attempt AS newer_raw
    WHERE newer_raw.target_id = attempt.target_id
      AND newer_raw.status = 'succeeded'
      AND newer_raw.raw_manifest_key IS NOT NULL
      AND newer_raw.content_hash IS NOT NULL
      AND (newer_raw.lease_epoch > attempt.lease_epoch
           OR (newer_raw.lease_epoch = attempt.lease_epoch
               AND newer_raw.attempt_number > attempt.attempt_number))
)"""

# A scored match shell on the current parsers whose recovery a fresh request
# owns (#2051): a refetch is scheduled/in flight, or a newer fetch landed.
# A shell whose refetch was lost stays visible.  Params: three parser versions.
_OWNED_MATCH_SHELL_SQL = """EXISTS (
    SELECT 1
    FROM fbref_control.observation_processing AS shell
    WHERE shell.logical_refresh_id = attempt.logical_refresh_id
      AND shell.parser_version = %s
      AND shell.typed_parser_version = %s
      AND shell.stateful_parser_version = %s
      AND shell.status = 'failed'
      AND shell.error_class = 'IncompleteMatchPageError'
      AND (
        EXISTS (
          SELECT 1
          FROM fbref_control.fetch_attempt AS refetched
          WHERE refetched.target_id = attempt.target_id
            AND refetched.lease_epoch > attempt.lease_epoch
            AND refetched.status = 'succeeded'
        )
        OR EXISTS (
          SELECT 1
          FROM fbref_control.incomplete_match_refetch AS refetch
          JOIN fbref_control.page_frontier AS refetch_owner
            ON refetch_owner.target_id = refetch.target_id
          WHERE refetch.target_id = attempt.target_id
            AND (refetch_owner.state IN ('queued', 'retry', 'leased')
                 OR (refetch.exhausted_at IS NOT NULL
                     AND refetch_owner.last_error_class = 'IncompleteMatchExhausted'))
        )
      )
)"""

# Reason prefix of a shell parked after its refetch window (#2051).
INCOMPLETE_MATCH_EXHAUSTED_REASON = "incomplete_match_exhausted"
# FBref fills a shell within hours to a day; growing intervals (1 h, 3 h,
# 9 h, then daily) keep about ten requests per match inside the window, and
# the window caps competitions that never publish lineups (#2057).
INCOMPLETE_MATCH_REFETCH_WINDOW_DAYS = 7
INCOMPLETE_MATCH_MAX_REFETCH_INTERVAL_HOURS = 24

# A new window starts when the previous one was parked or a full page landed
# after the raw that opened it.  References the upsert target ``retry``.
_INCOMPLETE_MATCH_WINDOW_RESET_SQL = """(
    retry.exhausted_at IS NOT NULL
    OR EXISTS (
      SELECT 1
      FROM fbref_control.fetch_attempt AS full_page
      JOIN fbref_control.observation_processing AS full_observed
        ON full_observed.logical_refresh_id = full_page.logical_refresh_id
      WHERE full_page.target_id = retry.target_id
        AND full_observed.status = 'succeeded'
        AND full_page.lease_epoch > (
          SELECT max(shell_raw.lease_epoch)
          FROM fbref_control.fetch_attempt AS shell_raw
          WHERE shell_raw.target_id = retry.target_id
            AND shell_raw.logical_refresh_id = retry.logical_refresh_id
        )
    )
)"""


# One definition of a historically eligible competition (#1949): current
# male rows plus source-proven discontinued ones. Callers alias the registry
# as ``competition``.
_HISTORICAL_COMPETITION_SQL = """(
    competition.gender = 'male'
    AND competition.present
    AND competition.lifecycle_state IN ('present', 'missing_once')
    AND (competition.crawl_state = 'active' OR (
      competition.crawl_state = 'skipped'
      AND competition.metadata ->> 'current_scope_lifecycle' = 'discontinued'
      AND competition.metadata ->> 'current_scope_reason' IS NOT NULL
    ))
)"""

# A permanent redirect parks a target until the redirect registry (#1933).
_REDIRECT_HTTP_STATUS_SQL = "last_http_status IN (301, 308)"
_REDIRECT_PARK_MESSAGE_SQL = "'HTTP ' || last_http_status || '; awaiting #1933'"
# Quarantine verdicts that only an out-of-band decision may lift; a reconcile
# that skipped such a target keeps the class, so reopen restores the verdict.
_TERMINAL_QUARANTINE_CLASSES_SQL = "('ParseContractQuarantined')"
_PENDING_INCOMPLETE_MATCH_REFETCH_SQL = """EXISTS (
    SELECT 1 FROM fbref_control.incomplete_match_refetch AS refetch
    WHERE refetch.target_id = frontier.target_id
      AND refetch.exhausted_at IS NULL
)"""


class ControlStore:
    """Transactional API over the dedicated ``fbref_control`` schema."""

    def __init__(
        self,
        db_uri: str,
        *,
        connection_factory: Optional[ConnectionFactory] = None,
    ) -> None:
        self.db_uri = _postgres_dsn(db_uri)
        self._connection_factory = connection_factory
        self._thread_local = threading.local()

    def close(self) -> None:
        """Close any thread-local reused PostgreSQL connection."""
        conn = getattr(self._thread_local, "reused_conn", None)
        self._thread_local.reused_conn = None
        self._thread_local.reuse_depth = 0
        self._thread_local.in_tx = False
        if conn is not None and not getattr(conn, "closed", 0):
            try:
                conn.close()
            except Exception:  # noqa: BLE001 - best-effort teardown
                pass

    @contextmanager
    def reuse_connection(self):
        """Reuse one committed PostgreSQL connection across sequential txs."""
        if self._connection_factory is not None:
            yield
            return
        depth = getattr(self._thread_local, "reuse_depth", 0)
        self._thread_local.reuse_depth = depth + 1
        try:
            yield
        finally:
            new_depth = max(0, getattr(self._thread_local, "reuse_depth", 1) - 1)
            self._thread_local.reuse_depth = new_depth
            if new_depth == 0:
                conn = getattr(self._thread_local, "reused_conn", None)
                self._thread_local.reused_conn = None
                self._thread_local.in_tx = False
                if conn is not None and not getattr(conn, "closed", 0):
                    try:
                        conn.close()
                    except Exception:  # noqa: BLE001 - best-effort teardown
                        pass

    @classmethod
    def from_env(
        cls,
        *,
        environ: Optional[Mapping[str, str]] = None,
        connection_factory: Optional[ConnectionFactory] = None,
    ) -> "ControlStore":
        return cls(
            resolve_control_db_uri(environ),
            connection_factory=connection_factory,
        )

    def _connect(self):
        if self._connection_factory is not None:
            return self._connection_factory(self.db_uri)
        try:
            import psycopg2
        except ImportError as exc:  # pragma: no cover - production dependency
            raise ControlStoreConfigError(
                "psycopg2 is required to use the FBref control store"
            ) from exc
        connect_kwargs: dict[str, Any] = {}
        if "connect_timeout" not in self.db_uri:
            try:
                params = inspect.signature(psycopg2.connect).parameters
                accepts_timeout = "connect_timeout" in params or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD
                    for p in params.values()
                )
            except (TypeError, ValueError):
                accepts_timeout = True
            if accepts_timeout:
                connect_kwargs["connect_timeout"] = 10
        return psycopg2.connect(self.db_uri, **connect_kwargs)

    @staticmethod
    def _cursor(connection: Any):
        try:
            from psycopg2.extras import RealDictCursor
        except ImportError:
            return connection.cursor()
        try:
            return connection.cursor(cursor_factory=RealDictCursor)
        except TypeError:
            return connection.cursor()

    @contextmanager
    def _transaction(self, existing_cursor: Any = None):
        if existing_cursor is not None:
            yield existing_cursor
            return
        can_reuse = (
            self._connection_factory is None
            and getattr(self._thread_local, "reuse_depth", 0) > 0
            and not getattr(self._thread_local, "in_tx", False)
        )
        if not can_reuse:
            connection = self._connect()
            cursor = self._cursor(connection)
            try:
                yield cursor
                connection.commit()
            except BaseException:
                connection.rollback()
                raise
            finally:
                cursor.close()
                connection.close()
            return
        connection = getattr(self._thread_local, "reused_conn", None)
        if connection is None or getattr(connection, "closed", 1):
            connection = self._connect()
            self._thread_local.reused_conn = connection
        self._thread_local.in_tx = True
        cursor = self._cursor(connection)
        try:
            yield cursor
            connection.commit()
        except BaseException:
            discard = False
            try:
                connection.rollback()
            except Exception:  # noqa: BLE001 - drop broken connection
                discard = True
            if discard or getattr(connection, "closed", 1):
                self._thread_local.reused_conn = None
                try:
                    connection.close()
                except Exception:  # noqa: BLE001 - best-effort teardown
                    pass
            raise
        finally:
            try:
                cursor.close()
            except Exception:  # noqa: BLE001 - best-effort teardown
                pass
            self._thread_local.in_tx = False

    @staticmethod
    def _lock_scope_targets(cursor: Any, target_ids: Sequence[str],
                            canonical_urls: Sequence[str] = ()) -> None:
        # Match frontier writer order before taking summary locks. No provenance
        # scan and no change to lease fields or append-only evidence.
        cursor.execute(
            "SELECT target_id FROM fbref_control.page_frontier "
            "WHERE target_id = ANY(%s::text[]) OR canonical_url = ANY(%s::text[]) "
            "ORDER BY target_id FOR NO KEY UPDATE",
            (list(target_ids), list(canonical_urls)),
        )
        cursor.fetchall()

    @staticmethod
    def _refresh_scope_summaries(cursor: Any, target_ids: Sequence[str]) -> None:
        if target_ids:
            cursor.execute("SELECT pg_advisory_xact_lock_shared(%s)", (SCOPE_SUMMARY_LOCK_KEY,))
            # Lock before the computation's command snapshot: a waiter must see
            # both a preceding writer's scopes and its committed registry edits.
            cursor.execute("SELECT target_id FROM fbref_control.page_scope_summary "
                           "WHERE target_id = ANY(%s::text[]) ORDER BY target_id FOR UPDATE",
                           (list(target_ids),))
            cursor.fetchall()
            cursor.execute("SELECT fbref_control.refresh_page_scope_summary(%s::text[])",
                           (list(target_ids),))

    @contextmanager
    def _registry_scope_transaction(self):
        with self._transaction() as cursor:
            yield cursor
            self._refresh_registry_scopes(cursor)

    def _refresh_registry_scopes(self, cursor: Any) -> int:
        # Lock the captured invalidations until commit. An edit of the same
        # competition waits, then enqueues a fresh invalidation after our DELETE;
        # skip rows held by other registry edits to avoid a queue-lock deadlock.
        # Only captured rows are acknowledged; skipped invalidations stay queued.
        cursor.execute("""SELECT source, competition_id
            FROM fbref_control.page_scope_registry_dirty
            ORDER BY source, competition_id FOR UPDATE SKIP LOCKED""")
        dirty = _fetchall(cursor)
        if not dirty:
            return 0
        # All registry/frontier mutations are finished before this exclusive
        # gate. A writer takes its shared gate after locking its full frontier
        # set, before changing summary rows. Thus enumeration cannot miss a
        # committed new scope, nor publish flags from an old registry snapshot.
        cursor.execute("SELECT pg_advisory_xact_lock(%s)", (SCOPE_SUMMARY_LOCK_KEY,))
        affected = json.dumps(dirty, sort_keys=True, separators=(",", ":"))
        after = ""
        refreshed = 0
        while True:
            cursor.execute("""
                SELECT summary.target_id
                FROM fbref_control.page_scope_summary summary
                JOIN fbref_control.page_frontier frontier USING (target_id)
                WHERE summary.target_id > %s AND EXISTS (
                    SELECT 1 FROM jsonb_to_recordset(%s::jsonb)
                        AS dirty(source text, competition_id text)
                    WHERE dirty.source = frontier.source AND (
                        dirty.competition_id = frontier.source_ids->>'competition_id'
                        OR summary.provenance_scopes @> jsonb_build_array(
                            jsonb_build_object('competition_id', dirty.competition_id))))
                ORDER BY summary.target_id LIMIT 250
            """, (after, affected))
            target_ids = [row["target_id"] for row in _fetchall(cursor)]
            if not target_ids:
                break
            self._refresh_scope_summaries(cursor, target_ids)
            after = target_ids[-1]
            refreshed += len(target_ids)
        cursor.execute("""DELETE FROM fbref_control.page_scope_registry_dirty queued
            USING jsonb_to_recordset(%s::jsonb) AS dirty(source text, competition_id text)
            WHERE queued.source = dirty.source AND queued.competition_id = dirty.competition_id""",
            (affected,))
        return refreshed

    def refresh_page_scopes(self) -> int:
        """Repair registry invalidations from direct SQL, without provenance."""
        with self._transaction() as cursor:
            return self._refresh_registry_scopes(cursor)

    def backfill_page_scopes(self, *, batch_size: int = 100) -> dict:
        """Commit one resumable, bounded primary-key batch of old targets."""
        size = int(batch_size)
        if not 1 <= size <= 1000:
            raise ValueError("batch_size must be between 1 and 1000")
        with self._transaction() as raw_cursor:
            cursor = _ScopeBackfillCursor(raw_cursor)
            cursor.execute("SET LOCAL lock_timeout = '2s'")
            # Bounded per-target sorts, never a sort of all provenance edges.
            cursor.execute("SET LOCAL work_mem = '4MB'")
            cursor.execute("SET LOCAL enable_seqscan = off")
            cursor.execute("""SELECT after_target_id FROM fbref_control.page_scope_backfill
                              WHERE singleton FOR UPDATE""")
            after = _fetchone(cursor)["after_target_id"]
            cursor.execute("""SELECT target_id FROM fbref_control.page_frontier
                WHERE target_id > %s ORDER BY target_id LIMIT %s FOR NO KEY UPDATE""",
                (after, size))
            target_ids = [row["target_id"] for row in _fetchall(cursor)]
            cursor.execute("SELECT pg_advisory_xact_lock_shared(%s)", (SCOPE_SUMMARY_LOCK_KEY,))
            for target_id in target_ids:
                cursor.execute("""INSERT INTO fbref_control.page_scope_summary(target_id)
                    VALUES (%s) ON CONFLICT DO NOTHING""", (target_id,))
                cursor.execute("""SELECT target_id FROM fbref_control.page_scope_summary
                    WHERE target_id = %s FOR UPDATE""", (target_id,))
                # A separate command after the row lock sees committed edges
                # from any preceding writer. Later writers merge incrementally.
                update_sql = """UPDATE fbref_control.page_scope_summary SET
                    provenance_scopes = coalesce((SELECT jsonb_agg(scope) FROM (
                        SELECT DISTINCT jsonb_build_object(
                            'competition_id', carried_competition_id,
                            'season_id', carried_season_id) AS scope
                        FROM fbref_control.frontier_provenance
                        WHERE child_target_id = %s AND carried_competition_id IS NOT NULL
                    ) scopes), '[]'::jsonb), is_complete = true, pending = true
                    WHERE target_id = %s"""
                cursor.execute("EXPLAIN (FORMAT JSON) " + update_sql, (target_id, target_id))
                plan = _fetchone(cursor)["QUERY PLAN"]
                if '"Node Type": "Seq Scan"' in json.dumps(plan):
                    raise ControlStoreError("page scope backfill requires indexed provenance lookup")
                cursor.execute(update_sql, (target_id, target_id))
            self._refresh_scope_summaries(cursor, target_ids)
            if target_ids:
                after = target_ids[-1]
                cursor.execute("""UPDATE fbref_control.page_scope_backfill
                    SET after_target_id = %s WHERE singleton""", (after,))
            return {"processed": len(target_ids), "after_target_id": after,
                    "done": len(target_ids) < size}

    def backfill_page_gender_classes(self, *, batch_size: int = 100) -> dict:
        """Commit one resumable classification batch after ownership backfill."""
        size = int(batch_size)
        if not 1 <= size <= 1000:
            raise ValueError("batch_size must be between 1 and 1000")
        with self._transaction() as raw_cursor:
            cursor = _ScopeBackfillCursor(raw_cursor)
            cursor.execute("SET LOCAL lock_timeout = '2s'")
            cursor.execute("SET LOCAL work_mem = '4MB'")
            cursor.execute("""SELECT after_target_id FROM fbref_control.page_gender_backfill
                WHERE singleton FOR UPDATE""")
            after = _fetchone(cursor)["after_target_id"]
            cursor.execute("""SELECT target_id FROM fbref_control.page_frontier
                WHERE target_id > %s ORDER BY target_id LIMIT %s FOR NO KEY UPDATE""",
                (after, size))
            targets = [row["target_id"] for row in _fetchall(cursor)]
            cursor.execute("""SELECT frontier.target_id FROM fbref_control.page_frontier frontier
                LEFT JOIN fbref_control.page_scope_summary scope USING (target_id)
                WHERE frontier.target_id = ANY(%s::text[]) AND NOT coalesce(scope.is_complete, false)""", (targets,))
            if _fetchall(cursor):
                raise ControlStoreError("ownership backfill must finish before gender backfill")
            self._refresh_scope_summaries(cursor, targets)
            if targets:
                after = targets[-1]
                cursor.execute("""UPDATE fbref_control.page_gender_backfill
                    SET after_target_id = %s WHERE singleton""", (after,))
            return {"processed": len(targets), "after_target_id": after,
                    "done": len(targets) < size}

    def migrate(self) -> tuple[int, ...]:
        """Apply all pending migrations under one transaction advisory lock."""
        applied_now = []
        with self._transaction() as cursor:
            for statement in bootstrap_statements():
                cursor.execute(statement)
            cursor.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_KEY,))
            cursor.execute(
                """
                SELECT version, name, checksum
                FROM fbref_control.schema_migration
                ORDER BY version
                """
            )
            installed = {int(row["version"]): row for row in _fetchall(cursor)}
            known_versions = {migration.version for migration in MIGRATIONS}
            unexpected = sorted(set(installed) - known_versions)
            if unexpected:
                raise MigrationError(
                    f"Database has unknown FBref migrations: {unexpected}"
                )
            for migration in MIGRATIONS:
                existing = installed.get(migration.version)
                if existing is not None:
                    if (
                        existing["name"] != migration.name
                        or existing["checksum"] != migration.checksum
                    ):
                        raise MigrationError(
                            "FBref migration history checksum mismatch at "
                            f"version {migration.version}"
                        )
                    continue
                for statement in migration.statements:
                    cursor.execute(statement)
                cursor.execute(
                    """
                    INSERT INTO fbref_control.schema_migration (
                        version, name, checksum
                    ) VALUES (%s, %s, %s)
                    """,
                    (migration.version, migration.name, migration.checksum),
                )
                applied_now.append(migration.version)
        return tuple(applied_now)

    def validate_migrations(self) -> dict[str, Any]:
        """Verify the complete installed migration history without mutating it.

        Runtime workers must never silently bootstrap or upgrade the control
        schema.  Deployment owns ``migrate()``; this read-only preflight proves
        that the database has exactly the versions, names, and checksums known
        to the running code before an Airflow control run is created.
        """

        with self._transaction() as cursor:
            cursor.execute("SET TRANSACTION READ ONLY")
            cursor.execute(
                """
                SELECT version, name, checksum
                FROM fbref_control.schema_migration
                ORDER BY version
                """
            )
            installed = {
                int(row["version"]): row for row in _fetchall(cursor)
            }

        expected = {migration.version: migration for migration in MIGRATIONS}
        missing = sorted(set(expected) - set(installed))
        unexpected = sorted(set(installed) - set(expected))
        if missing or unexpected:
            raise MigrationError(
                "FBref control migration history is incomplete: "
                f"missing={missing}, unexpected={unexpected}"
            )
        for version, migration in expected.items():
            row = installed[version]
            if (
                row.get("name") != migration.name
                or row.get("checksum") != migration.checksum
            ):
                raise MigrationError(
                    "FBref migration history checksum mismatch at "
                    f"version {version}"
                )
        return {
            "status": "passed",
            "versions": sorted(expected),
            "checksum_verified": True,
            "read_only": True,
        }

    def create_run(
        self,
        run_type: str,
        *,
        request_limit: int,
        byte_limit: int,
        run_id: Optional[object] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> str:
        normalized_run_id = _uuid(run_id or uuid.uuid4(), "run_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                INSERT INTO fbref_control.crawl_run (
                    run_id, run_type, request_limit, byte_limit, metadata
                ) VALUES (%s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (run_id) DO NOTHING
                """,
                (
                    normalized_run_id,
                    _text(run_type, "run_type"),
                    _non_negative(request_limit, "request_limit"),
                    _non_negative(byte_limit, "byte_limit"),
                    _json(metadata),
                ),
            )
            cursor.execute(
                """
                SELECT run_type, request_limit, byte_limit, metadata
                FROM fbref_control.crawl_run WHERE run_id = %s
                """,
                (normalized_run_id,),
            )
            existing = _fetchone(cursor)
            if existing is None:
                raise ControlStoreError("Run insert returned no row")
            expected = (
                _text(run_type, "run_type"),
                _non_negative(request_limit, "request_limit"),
                _non_negative(byte_limit, "byte_limit"),
            )
            actual = (
                existing["run_type"],
                int(existing["request_limit"]),
                int(existing["byte_limit"]),
            )
            if actual != expected:
                raise StateConflict(
                    f"run_id {normalized_run_id} already has different limits"
                )
        return normalized_run_id

    def start_run(
        self, run_id: object, *, reopen_targets: bool = True
    ) -> None:
        normalized = _uuid(run_id, "run_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status, run_type, metadata
                FROM fbref_control.crawl_run
                WHERE run_id = %s
                FOR UPDATE
                """,
                (normalized,),
            )
            row = _fetchone(cursor)
            if row is None:
                raise StateConflict(f"Run {normalized} cannot be started")
            status = str(row["status"] or "")
            if status in {"pending", "running"}:
                cursor.execute(
                    """
                    UPDATE fbref_control.crawl_run
                    SET status = 'running',
                        started_at = COALESCE(started_at, clock_timestamp()),
                        updated_at = clock_timestamp()
                    WHERE run_id = %s AND status IN ('pending', 'running')
                    """,
                    (normalized,),
                )
                if cursor.rowcount != 1:
                    raise StateConflict(f"Run {normalized} cannot be started")
                return
            metadata = _json_mapping(row["metadata"], "crawl run metadata")
            if (
                status != "failed"
                or str(row["run_type"] or "") == "publication"
                or "raw_fetch_attempt_snapshot" in metadata
            ):
                raise StateConflict(f"Run {normalized} cannot be started")
            # A rerun after ``airflow tasks clear`` hits the same
            # deterministic run_id that abort_run left 'failed' (#1102).
            # Reanimation flips only status/finished_at: the monotonic ledger
            # columns (requests_used/bytes_used/budget_exceeded) and metadata
            # carry the previous attempts' spend that the retry subprocess
            # subtracts from its budget (#1107).  'succeeded' stays terminal,
            # publication generations keep their own terminal 'failed', and a
            # sealed run must not re-open — its raw-audit snapshot is
            # create-once and fresh fetches would break the seal.
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET status = 'running',
                    started_at = COALESCE(started_at, clock_timestamp()),
                    finished_at = NULL,
                    updated_at = clock_timestamp()
                WHERE run_id = %s AND status = 'failed'
                """,
                (normalized,),
            )
            if cursor.rowcount != 1:
                raise StateConflict(f"Run {normalized} cannot be started")
            if not reopen_targets:
                return
            # Give the reanimated run its interrupted work back.  The abort
            # marked open targets 'failed' (and a budget stop marked handed-
            # back ones 'skipped') while returning the pages themselves to the
            # frontier.  Only pages that are claimable RIGHT NOW come back as
            # 'retry': the page must be due (no future backoff — a backed-off
            # page would re-wedge the wave gate as unfinished-but-unclaimable)
            # and must not be open in any other live run (the cohort admission
            # guard below is mirrored so one page is never open in two runs).
            # Dead-lettered pages ('dead') and pages other runs already
            # handled stay behind — the wave/validation gates exclude them
            # instead of deadlocking on them.
            cursor.execute(
                """
                UPDATE fbref_control.run_target AS target
                SET status = 'retry', updated_at = clock_timestamp()
                FROM fbref_control.page_frontier AS frontier
                WHERE target.run_id = %s
                  AND target.status IN ('failed', 'skipped')
                  AND frontier.target_id = target.target_id
                  AND frontier.state IN ('queued', 'retry')
                  AND (
                    frontier.retry_after IS NULL
                    OR frontier.retry_after <= clock_timestamp()
                  )
                  AND (
                    frontier.next_fetch_at IS NULL
                    OR frontier.next_fetch_at <= clock_timestamp()
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM fbref_control.run_target AS outstanding
                      JOIN fbref_control.crawl_run AS outstanding_run
                        ON outstanding_run.run_id = outstanding.run_id
                      WHERE outstanding.target_id = target.target_id
                        AND outstanding.run_id <> target.run_id
                        AND outstanding.status IN (
                            'pending', 'leased', 'retry'
                        )
                        AND outstanding_run.status IN ('pending', 'running')
                  )
                """,
                (normalized,),
            )

    @staticmethod
    def _publication_generation_result(
        run: Mapping[str, Any],
        publication: Mapping[str, Any],
        lock: Optional[Mapping[str, Any]],
    ) -> dict[str, Any]:
        generation_id = str(run["run_id"])
        exact_lock = (
            lock is not None
            and str(lock.get("owner_run_id")) == generation_id
        )
        active = bool(exact_lock and lock.get("active"))
        result = {
            "generation_id": generation_id,
            "source": publication["source"],
            "status": str(run["status"]),
            "phase": str(publication["phase"]),
            "binding": dict(publication["binding"]),
            "candidate": publication.get("candidate"),
            "consumer": publication.get("consumer"),
            "lock_active": active,
            "active": active,
        }
        if exact_lock:
            result.update(
                {
                    "owner_dag_id": lock.get("owner_dag_id"),
                    "acquired_at": lock.get("acquired_at"),
                    "expires_at": lock.get("expires_at"),
                    "released_at": lock.get("released_at"),
                }
            )
        return result

    @staticmethod
    def _select_publication_run_for_update(
        cursor: Any,
        generation_id: str,
    ) -> dict[str, Any]:
        cursor.execute(
            """
            SELECT run_id, run_type, status, request_limit, byte_limit,
                   metadata, created_at, started_at, finished_at, updated_at
            FROM fbref_control.crawl_run
            WHERE run_id = %s
            FOR UPDATE
            """,
            (generation_id,),
        )
        run = _fetchone(cursor)
        if run is None:
            raise StateConflict("Publication generation does not exist")
        return run

    @staticmethod
    def _select_publication_lock_for_update(
        cursor: Any,
        source: str,
    ) -> Optional[dict[str, Any]]:
        cursor.execute(
            """
            SELECT source, owner_run_id, owner_dag_id, acquired_at,
                   expires_at, released_at,
                   (released_at IS NULL
                    AND expires_at > clock_timestamp()) AS active
            FROM fbref_control.publication_lock
            WHERE source = %s
            FOR UPDATE
            """,
            (source,),
        )
        return _fetchone(cursor)

    @classmethod
    def _lock_active_publication_generation(
        cls,
        cursor: Any,
        generation_id: str,
        source: str,
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]:
        run = cls._select_publication_run_for_update(cursor, generation_id)
        run_metadata, publication = _publication_metadata(
            run["metadata"], source=source
        )
        lock = cls._select_publication_lock_for_update(cursor, source)
        if (
            lock is None
            or str(lock["owner_run_id"]) != generation_id
            or lock["released_at"] is not None
            or not bool(lock["active"])
        ):
            raise StateConflict(
                "Active publication lock is not owned by this generation"
            )
        return run, run_metadata, publication, lock

    def initialize_publication_generation(
        self,
        run_id: object,
        *,
        dag_id: object,
        binding: Mapping[str, Any],
        source: str = "fbref",
        ttl_seconds: int = 8 * 24 * 60 * 60,
    ) -> dict[str, Any]:
        """Create and acquire one immutable, retry-safe source generation."""

        generation_id = _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        normalized_dag_id = _text(dag_id, "dag_id")
        normalized_binding = _detached_json_mapping(binding, "binding")
        if not normalized_binding:
            raise ValueError("binding must not be empty")
        normalized_ttl = _publication_ttl(ttl_seconds)
        initial_metadata = {
            "publication": {
                "schema_version": _PUBLICATION_SCHEMA_VERSION,
                "source": normalized_source,
                "phase": "writing",
                "binding": normalized_binding,
            }
        }

        with self._transaction() as cursor:
            cursor.execute(
                """
                INSERT INTO fbref_control.crawl_run (
                    run_id, run_type, request_limit, byte_limit, metadata
                ) VALUES (%s, 'publication', 0, 0, %s::jsonb)
                ON CONFLICT (run_id) DO NOTHING
                """,
                (generation_id, _json(initial_metadata)),
            )
            inserted_run = cursor.rowcount == 1
            run = self._select_publication_run_for_update(cursor, generation_id)
            run_metadata, publication = _publication_metadata(
                run["metadata"], source=normalized_source
            )
            if (
                str(run["run_type"]) != "publication"
                or int(run["request_limit"]) != 0
                or int(run["byte_limit"]) != 0
                or publication["binding"] != normalized_binding
            ):
                raise StateConflict(
                    "Publication generation id has different immutable data"
                )
            if publication["phase"] != "writing" or run["status"] not in {
                "pending",
                "running",
            }:
                raise StateConflict(
                    "Terminal publication generation cannot be initialized"
                )
            if run["status"] == "pending":
                cursor.execute(
                    """
                    UPDATE fbref_control.crawl_run
                    SET status = 'running',
                        started_at = COALESCE(started_at, clock_timestamp()),
                        updated_at = clock_timestamp()
                    WHERE run_id = %s AND status = 'pending'
                    """,
                    (generation_id,),
                )
                if cursor.rowcount != 1:  # pragma: no cover - row is locked
                    raise StateConflict(
                        "Publication generation could not be started"
                    )
                run["status"] = "running"

            cursor.execute(
                """
                INSERT INTO fbref_control.publication_lock (
                    source, owner_run_id, owner_dag_id, expires_at
                ) VALUES (
                    %s, %s, %s,
                    clock_timestamp() + (%s * interval '1 second')
                )
                ON CONFLICT (source) DO NOTHING
                """,
                (
                    normalized_source,
                    generation_id,
                    normalized_dag_id,
                    normalized_ttl,
                ),
            )
            inserted_lock = cursor.rowcount == 1
            lock = self._select_publication_lock_for_update(
                cursor, normalized_source
            )
            if lock is None:  # pragma: no cover - guarded by INSERT/PK
                raise ControlStoreError("Publication lock row disappeared")
            if str(lock["owner_run_id"]) == generation_id:
                if str(lock["owner_dag_id"]) != normalized_dag_id:
                    raise StateConflict(
                        "Publication generation has a different owner DAG"
                    )
                if lock["released_at"] is not None or not bool(lock["active"]):
                    raise StateConflict(
                        "Released or expired publication generation cannot "
                        "be reacquired by the same run"
                    )
                result = self._publication_generation_result(
                    run, publication, lock
                )
                result.update(
                    {
                        "acquired": inserted_lock,
                        "idempotent": not inserted_run and not inserted_lock,
                    }
                )
                return result
            if bool(lock["active"]):
                raise StateConflict(
                    f"{normalized_source} publication is locked by another "
                    "generation"
                )
            cursor.execute(
                """
                UPDATE fbref_control.publication_lock
                SET owner_run_id = %s,
                    owner_dag_id = %s,
                    acquired_at = clock_timestamp(),
                    expires_at = clock_timestamp()
                        + (%s * interval '1 second'),
                    released_at = NULL,
                    metadata = '{}'::jsonb
                WHERE source = %s
                RETURNING source, owner_run_id, owner_dag_id, acquired_at,
                          expires_at, released_at, true AS active
                """,
                (
                    generation_id,
                    normalized_dag_id,
                    normalized_ttl,
                    normalized_source,
                ),
            )
            replaced = _fetchone(cursor)
            if replaced is None:  # pragma: no cover - source row is locked
                raise ControlStoreError("Publication lock takeover lost its row")
            result = self._publication_generation_result(
                run, publication, replaced
            )
            result.update({"acquired": True, "idempotent": False})
            return result

    @contextmanager
    def guard_publication_writer(
        self,
        run_id: object,
        *,
        source: str = "fbref",
    ):
        """Fence an external writer and require the exact writing phase.

        Both the run and singleton lock rows remain locked throughout the
        caller's external write.  A generation that has been sealed ``ready``
        is therefore unable to write again even when its lock is still active.
        """

        generation_id = _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        with self._transaction() as cursor:
            run, _metadata, publication, lock = (
                self._lock_active_publication_generation(
                    cursor, generation_id, normalized_source
                )
            )
            if run["status"] != "running" or publication["phase"] != "writing":
                raise StateConflict(
                    "Publication writers require a running writing generation"
                )
            yield self._publication_generation_result(run, publication, lock)

    def record_publication_candidate(
        self,
        run_id: object,
        candidate: Mapping[str, Any],
        *,
        source: str = "fbref",
    ) -> dict[str, Any]:
        """Attach immutable post-transform and DQ evidence to a writer."""

        generation_id = _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        normalized_candidate = _detached_json_mapping(candidate, "candidate")
        if not normalized_candidate:
            raise ValueError("candidate must not be empty")
        with self._transaction() as cursor:
            run, run_metadata, publication, lock = (
                self._lock_active_publication_generation(
                    cursor, generation_id, normalized_source
                )
            )
            if run["status"] != "running" or publication["phase"] != "writing":
                raise StateConflict(
                    "Candidate requires a running writing generation"
                )
            if "candidate" in publication:
                existing = _json_mapping(
                    publication["candidate"], "publication candidate"
                )
                if existing != normalized_candidate:
                    raise StateConflict(
                        "Publication candidate is already recorded differently"
                    )
                result = self._publication_generation_result(
                    run, publication, lock
                )
                result["idempotent"] = True
                return result

            publication["candidate"] = normalized_candidate
            run_metadata["publication"] = publication
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET metadata = %s::jsonb,
                    updated_at = clock_timestamp()
                WHERE run_id = %s AND status = 'running'
                """,
                (_json(run_metadata), generation_id),
            )
            if cursor.rowcount != 1:  # pragma: no cover - run row is locked
                raise StateConflict("Publication candidate lost its generation")
            run["metadata"] = run_metadata
            result = self._publication_generation_result(run, publication, lock)
            result["idempotent"] = False
            return result

    def seal_publication_generation(
        self,
        run_id: object,
        *,
        source: str = "fbref",
        ttl_seconds: int = 8 * 24 * 60 * 60,
    ) -> dict[str, Any]:
        """Seal a candidate as ready while retaining the source lock."""

        generation_id = _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        normalized_ttl = _publication_ttl(ttl_seconds)
        with self._transaction() as cursor:
            run, run_metadata, publication, lock = (
                self._lock_active_publication_generation(
                    cursor, generation_id, normalized_source
                )
            )
            if run["status"] == "succeeded" and publication["phase"] == "ready":
                result = self._publication_generation_result(
                    run, publication, lock
                )
                result["idempotent"] = True
                return result
            if run["status"] != "running" or publication["phase"] != "writing":
                raise StateConflict(
                    "Only a running writing generation can be sealed ready"
                )
            candidate = publication.get("candidate")
            if not isinstance(candidate, Mapping) or not candidate:
                raise StateConflict(
                    "Publication generation cannot be ready without a candidate"
                )

            publication["phase"] = "ready"
            run_metadata["publication"] = publication
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET status = 'succeeded',
                    metadata = %s::jsonb,
                    finished_at = clock_timestamp(),
                    updated_at = clock_timestamp()
                WHERE run_id = %s AND status = 'running'
                """,
                (_json(run_metadata), generation_id),
            )
            if cursor.rowcount != 1:  # pragma: no cover - run row is locked
                raise StateConflict("Publication generation could not be sealed")
            cursor.execute(
                """
                UPDATE fbref_control.publication_lock
                SET expires_at = clock_timestamp()
                    + (%s * interval '1 second')
                WHERE source = %s AND owner_run_id = %s
                RETURNING source, owner_run_id, owner_dag_id, acquired_at,
                          expires_at, released_at, true AS active
                """,
                (normalized_ttl, normalized_source, generation_id),
            )
            renewed = _fetchone(cursor)
            if renewed is None:  # pragma: no cover - lock row is held
                raise ControlStoreError("Ready generation lost its lock")
            run["status"] = "succeeded"
            run["metadata"] = run_metadata
            result = self._publication_generation_result(
                run, publication, renewed
            )
            result["idempotent"] = False
            return result

    def get_publication_generation(
        self,
        run_id: object,
        *,
        source: str = "fbref",
    ) -> Optional[dict[str, Any]]:
        """Read one exact generation, even after its singleton lock moved."""

        generation_id = _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT run.run_id, run.run_type, run.status,
                       run.request_limit, run.byte_limit, run.metadata,
                       run.created_at, run.started_at, run.finished_at,
                       run.updated_at,
                       publication.owner_run_id, publication.owner_dag_id,
                       publication.acquired_at, publication.expires_at,
                       publication.released_at,
                       (publication.released_at IS NULL
                        AND publication.expires_at > clock_timestamp()) AS active
                FROM fbref_control.crawl_run AS run
                LEFT JOIN fbref_control.publication_lock AS publication
                  ON publication.source = %s
                 AND publication.owner_run_id = run.run_id
                WHERE run.run_id = %s
                """,
                (normalized_source, generation_id),
            )
            run = _fetchone(cursor)
        if run is None:
            return None
        _run_metadata, publication = _publication_metadata(
            run["metadata"], source=normalized_source
        )
        lock = None
        if run.get("owner_run_id") is not None:
            lock = {
                "owner_run_id": run["owner_run_id"],
                "owner_dag_id": run.get("owner_dag_id"),
                "acquired_at": run.get("acquired_at"),
                "expires_at": run.get("expires_at"),
                "released_at": run.get("released_at"),
                "active": bool(run.get("active")),
            }
        return self._publication_generation_result(run, publication, lock)

    def claim_publication_generation(
        self,
        run_id: object,
        *,
        consumer: Mapping[str, Any],
        binding: Optional[Mapping[str, Any]] = None,
        source: str = "fbref",
        ttl_seconds: int = 8 * 24 * 60 * 60,
    ) -> dict[str, Any]:
        """Atomically claim an exact ready generation for one consumer."""

        generation_id = _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        normalized_consumer = _detached_json_mapping(consumer, "consumer")
        if not normalized_consumer:
            raise ValueError("consumer must not be empty")
        normalized_binding = (
            None
            if binding is None
            else _detached_json_mapping(binding, "binding")
        )
        normalized_ttl = _publication_ttl(ttl_seconds)
        with self._transaction() as cursor:
            run, run_metadata, publication, lock = (
                self._lock_active_publication_generation(
                    cursor, generation_id, normalized_source
                )
            )
            if (
                normalized_binding is not None
                and publication["binding"] != normalized_binding
            ):
                raise StateConflict(
                    "Publication generation has a different exact binding"
                )
            if run["status"] != "succeeded":
                raise StateConflict("Only a succeeded generation can be claimed")
            if publication["phase"] == "consuming":
                existing = _json_mapping(
                    publication.get("consumer"), "publication consumer"
                )
                if existing != normalized_consumer:
                    raise StateConflict(
                        "Publication generation is claimed by another consumer"
                    )
                result = self._publication_generation_result(
                    run, publication, lock
                )
                result["idempotent"] = True
                return result
            if publication["phase"] != "ready":
                raise StateConflict("Only a ready generation can be claimed")

            publication["phase"] = "consuming"
            publication["consumer"] = normalized_consumer
            run_metadata["publication"] = publication
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET metadata = %s::jsonb,
                    updated_at = clock_timestamp()
                WHERE run_id = %s AND status = 'succeeded'
                """,
                (_json(run_metadata), generation_id),
            )
            if cursor.rowcount != 1:  # pragma: no cover - run row is locked
                raise StateConflict("Publication generation claim was lost")
            cursor.execute(
                """
                UPDATE fbref_control.publication_lock
                SET expires_at = clock_timestamp()
                    + (%s * interval '1 second')
                WHERE source = %s AND owner_run_id = %s
                RETURNING source, owner_run_id, owner_dag_id, acquired_at,
                          expires_at, released_at, true AS active
                """,
                (normalized_ttl, normalized_source, generation_id),
            )
            renewed = _fetchone(cursor)
            if renewed is None:  # pragma: no cover - lock row is held
                raise ControlStoreError("Claimed generation lost its lock")
            run["metadata"] = run_metadata
            result = self._publication_generation_result(
                run, publication, renewed
            )
            result["idempotent"] = False
            return result

    def complete_publication_generation(
        self,
        run_id: object,
        *,
        consumer: Optional[Mapping[str, Any]] = None,
        published: bool = True,
        source: str = "fbref",
    ) -> dict[str, Any]:
        """Publish a claimed generation, or abandon an unclaimed ready one."""

        generation_id = _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        normalized_consumer = (
            None
            if consumer is None
            else _detached_json_mapping(consumer, "consumer")
        )
        if not isinstance(published, bool):
            raise ValueError("published must be a boolean")
        target_phase = "published" if published else "abandoned"
        with self._transaction() as cursor:
            run = self._select_publication_run_for_update(cursor, generation_id)
            run_metadata, publication = _publication_metadata(
                run["metadata"], source=normalized_source
            )
            if publication["phase"] == target_phase:
                if published:
                    existing = _json_mapping(
                        publication.get("consumer"), "publication consumer"
                    )
                    if normalized_consumer is None or existing != normalized_consumer:
                        raise StateConflict(
                            "Published generation belongs to another consumer"
                        )
                result = self._publication_generation_result(
                    run, publication, None
                )
                result.update(
                    {"released": True, "published": published, "idempotent": True}
                )
                return result
            if run["status"] != "succeeded":
                raise StateConflict(
                    "Only a succeeded publication generation can complete"
                )
            if published:
                if publication["phase"] != "consuming":
                    raise StateConflict(
                        "Only a claimed generation can be published"
                    )
                existing = _json_mapping(
                    publication.get("consumer"), "publication consumer"
                )
                if normalized_consumer is None or existing != normalized_consumer:
                    raise StateConflict(
                        "Publication generation is claimed by another consumer"
                    )
            elif publication["phase"] != "ready" or "consumer" in publication:
                raise StateConflict(
                    "Only an unclaimed ready generation can be abandoned"
                )

            lock = self._select_publication_lock_for_update(
                cursor, normalized_source
            )
            if (
                lock is None
                or str(lock["owner_run_id"]) != generation_id
                or lock["released_at"] is not None
                or not bool(lock["active"])
            ):
                raise StateConflict(
                    "Active publication lock is not owned by this generation"
                )
            publication["phase"] = target_phase
            run_metadata["publication"] = publication
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET metadata = %s::jsonb,
                    updated_at = clock_timestamp()
                WHERE run_id = %s AND status = 'succeeded'
                """,
                (_json(run_metadata), generation_id),
            )
            if cursor.rowcount != 1:  # pragma: no cover - run row is locked
                raise StateConflict("Publication completion lost its generation")
            cursor.execute(
                """
                UPDATE fbref_control.publication_lock
                SET released_at = clock_timestamp()
                WHERE source = %s AND owner_run_id = %s
                  AND released_at IS NULL
                RETURNING released_at
                """,
                (normalized_source, generation_id),
            )
            released = _fetchone(cursor)
            if released is None:  # pragma: no cover - lock row is held
                raise ControlStoreError("Publication completion lost its lock")
            run["metadata"] = run_metadata
            result = self._publication_generation_result(run, publication, None)
            result.update(
                {
                    "released": True,
                    "released_at": released["released_at"],
                    "published": published,
                    "idempotent": False,
                }
            )
            return result

    def fail_publication_generation(
        self,
        run_id: object,
        *,
        safe_to_release: bool,
        source: str = "fbref",
    ) -> dict[str, Any]:
        """Fail a writer; release its lock only after writers are terminal."""

        generation_id = _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        if not isinstance(safe_to_release, bool):
            raise ValueError("safe_to_release must be a boolean")
        release = safe_to_release
        with self._transaction() as cursor:
            run = self._select_publication_run_for_update(cursor, generation_id)
            run_metadata, publication = _publication_metadata(
                run["metadata"], source=normalized_source
            )
            terminal_retry = (
                run["status"] == "failed" and publication["phase"] == "failed"
            )
            if not terminal_retry and (
                run["status"] != "running"
                or publication["phase"] != "writing"
            ):
                raise StateConflict(
                    "Only a running writing generation can be failed"
                )

            lock = self._select_publication_lock_for_update(
                cursor, normalized_source
            )
            exact_lock = (
                lock is not None
                and str(lock["owner_run_id"]) == generation_id
            )
            if not terminal_retry:
                publication["phase"] = "failed"
                run_metadata["publication"] = publication
                cursor.execute(
                    """
                    UPDATE fbref_control.crawl_run
                    SET status = 'failed',
                        metadata = %s::jsonb,
                        finished_at = clock_timestamp(),
                        updated_at = clock_timestamp()
                    WHERE run_id = %s AND status = 'running'
                    """,
                    (_json(run_metadata), generation_id),
                )
                if cursor.rowcount != 1:  # pragma: no cover - run row is locked
                    raise StateConflict("Publication failure lost its generation")
                run["status"] = "failed"
                run["metadata"] = run_metadata

            released = bool(exact_lock and lock["released_at"] is not None)
            released_at = lock["released_at"] if released else None
            if release and exact_lock and lock["released_at"] is None:
                cursor.execute(
                    """
                    UPDATE fbref_control.publication_lock
                    SET released_at = clock_timestamp()
                    WHERE source = %s AND owner_run_id = %s
                      AND released_at IS NULL
                    RETURNING released_at
                    """,
                    (normalized_source, generation_id),
                )
                released_row = _fetchone(cursor)
                if released_row is None:  # pragma: no cover - lock row is held
                    raise ControlStoreError("Failed generation lost its lock")
                released = True
                released_at = released_row["released_at"]
            result = self._publication_generation_result(
                run, publication, lock if exact_lock and not released else None
            )
            result.update(
                {
                    "released": released,
                    "released_at": released_at,
                    "safe_to_release": release,
                    "idempotent": terminal_retry,
                }
            )
            return result

    @staticmethod
    def _lock_publication_writer_fence(cursor: Any, source: str) -> None:
        cursor.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (f"{_PUBLICATION_WRITER_FENCE}:{source}",),
        )

    @staticmethod
    def _validated_current_season_index(
        cursor: Any,
        competition_id: str,
        *,
        expected: Optional[Mapping[str, Any]] = None,
        lock: bool,
    ) -> dict[str, Any]:
        cursor.execute(
            f"""
            SELECT competition_id, last_snapshot_id, metadata
            FROM fbref_control.competition_registry
            WHERE source = 'fbref' AND competition_id = %s
              AND gender = 'male' AND crawl_state = 'active'
              AND lifecycle_state IN ('present', 'missing_once')
              AND present
            {"FOR UPDATE" if lock else "FOR SHARE"}
            """,
            (competition_id,),
        )
        competition = _fetchone(cursor)
        if competition is None or competition.get("last_snapshot_id") is None:
            raise StateConflict(
                f"Competition {competition_id} has no current index snapshot"
            )
        metadata = _json_mapping(
            competition.get("metadata") or {}, "competition metadata"
        )
        index = _json_mapping(
            metadata.get("current_season_index"),
            "current_season_index",
        )
        advertised = _json_mapping(
            index.get("advertised"), "advertised current season"
        )
        raw = _json_mapping(index.get("raw"), "index raw evidence")
        if (
            index.get("schema_version")
            != "fbref-current-season-index-evidence-v1"
            or str(competition["last_snapshot_id"])
            != _uuid(index.get("snapshot_id"), "index snapshot_id")
            or advertised.get("label") != metadata.get("last_season")
            or advertised.get("href") != metadata.get("last_season_url")
            or advertised.get("season_id")
            != metadata.get("advertised_current_season_id")
            or raw.get("content_hash") != index.get("content_hash")
            or not advertised.get("label")
            or not advertised.get("href")
            or not advertised.get("season_id")
        ):
            raise StateConflict(
                f"Competition {competition_id} index evidence is inconsistent"
            )
        normalized = {
            "schema_version": str(index["schema_version"]),
            "snapshot_id": _uuid(index["snapshot_id"], "index snapshot_id"),
            "run_id": _uuid(index.get("run_id"), "index run_id"),
            "content_hash": _text(
                index.get("content_hash"), "index content_hash"
            ),
            "raw": {
                "attempt_id": _uuid(
                    raw.get("attempt_id"), "index attempt_id"
                ),
                "content_hash": _text(
                    raw.get("content_hash"), "index raw content_hash"
                ),
                "logical_refresh_id": _uuid(
                    raw.get("logical_refresh_id"),
                    "index logical_refresh_id",
                ),
                "manifest_key": _text(
                    raw.get("manifest_key"), "index manifest_key"
                ),
                "target_id": _text(raw.get("target_id"), "index target_id"),
            },
            "advertised": {
                "label": _text(advertised["label"], "advertised label"),
                "href": _text(advertised["href"], "advertised href"),
                "season_id": _text(
                    advertised["season_id"], "advertised season_id"
                ),
            },
        }
        if expected is not None and normalized != dict(expected):
            raise StateConflict(
                f"Competition {competition_id} index evidence changed"
            )
        cursor.execute(
            """
            SELECT run_id, content_hash, successful, metadata
            FROM fbref_control.registry_snapshot
            WHERE snapshot_id = %s
            FOR SHARE
            """,
            (normalized["snapshot_id"],),
        )
        snapshot = _fetchone(cursor)
        snapshot_metadata = (
            {}
            if snapshot is None
            else _json_mapping(
                snapshot.get("metadata") or {}, "index snapshot metadata"
            )
        )
        if (
            snapshot is None
            or not bool(snapshot["successful"])
            or str(snapshot.get("run_id")) != normalized["run_id"]
            or str(snapshot.get("content_hash") or "")
            != normalized["content_hash"]
            or snapshot_metadata.get("page_kind") != "competition_index"
            or _json_mapping(
                snapshot_metadata.get("raw"), "index snapshot raw"
            )
            != normalized["raw"]
        ):
            raise StateConflict(
                f"Competition {competition_id} index snapshot is not exact"
            )
        cursor.execute(
            """
            SELECT attempt_id, raw_manifest_key
            FROM fbref_control.fetch_attempt
            WHERE run_id = %s AND target_id = %s
              AND logical_refresh_id = %s AND status = 'succeeded'
              AND content_hash = %s
            FOR SHARE
            """,
            (
                normalized["run_id"],
                normalized["raw"]["target_id"],
                normalized["raw"]["logical_refresh_id"],
                normalized["content_hash"],
            ),
        )
        attempts = _fetchall(cursor)
        if len(attempts) != 1 or (
            str(attempts[0]["attempt_id"])
            != normalized["raw"]["attempt_id"]
            or str(attempts[0].get("raw_manifest_key") or "")
            != normalized["raw"]["manifest_key"]
        ):
            raise StateConflict(
                f"Competition {competition_id} index raw lineage is not exact"
            )
        return normalized

    def get_current_season_index_evidence(
        self,
        competition_id: object,
    ) -> dict[str, Any]:
        """Return validated successful index/raw evidence for one competition."""

        competition = _text(competition_id, "competition_id")
        with self._transaction() as cursor:
            return self._validated_current_season_index(
                cursor,
                competition,
                lock=False,
            )

    @contextmanager
    def current_season_remediation_transaction(
        self,
        *,
        evidence: Sequence[CurrentSeasonRemediationEvidence],
    ):
        """Fence writers and atomically apply one exact two-raw repair batch."""

        normalized = _normalized_current_season_remediation_evidence(evidence)
        with self._transaction() as cursor:
            self._lock_publication_writer_fence(cursor, "fbref")
            cursor.execute(
                """
                SELECT owner_run_id, released_at,
                       expires_at > clock_timestamp() AS active
                FROM fbref_control.publication_lock
                WHERE source = 'fbref'
                FOR UPDATE
                """
            )
            publication = _fetchone(cursor)
            if (
                publication is not None
                and publication["released_at"] is None
                and bool(publication["active"])
            ):
                raise StateConflict(
                    "Active publication generation makes remediation unsafe"
                )
            for item in normalized:
                expected_index = _current_season_index_mapping(item)
                self._validated_current_season_index(
                    cursor,
                    item.competition_id,
                    expected=expected_index,
                    lock=True,
                )
                cursor.execute(
                    """
                    SELECT source, page_kind, state,
                           last_content_hash, source_ids
                    FROM fbref_control.page_frontier
                    WHERE target_id = %s
                    FOR NO KEY UPDATE
                    """,
                    (item.history_target_id,),
                )
                frontier = _fetchone(cursor)
                source_ids = (
                    {}
                    if frontier is None
                    else _json_mapping(
                        frontier.get("source_ids") or {},
                        "history frontier source_ids",
                    )
                )
                if (
                    frontier is None
                    or frontier["source"] != "fbref"
                    or frontier["page_kind"] != "competition"
                    or frontier["state"] == "leased"
                    or str(frontier.get("last_content_hash") or "")
                    != item.history_content_hash
                    or str(source_ids.get("competition_id") or "")
                    != item.competition_id
                ):
                    raise StateConflict(
                        f"Competition {item.competition_id} history frontier changed"
                    )
                cursor.execute(
                    """
                    SELECT attempt_id, run_id, logical_refresh_id,
                           content_hash, raw_manifest_key
                    FROM fbref_control.fetch_attempt
                    WHERE target_id = %s AND status = 'succeeded'
                    ORDER BY lease_epoch DESC, attempt_number DESC, attempt_id DESC
                    LIMIT 1
                    FOR SHARE
                    """,
                    (item.history_target_id,),
                )
                attempt = _fetchone(cursor)
                if (
                    attempt is None
                    or str(attempt["attempt_id"]) != item.history_attempt_id
                    or str(attempt["run_id"]) != item.history_run_id
                    or str(attempt["logical_refresh_id"])
                    != item.history_logical_refresh_id
                    or str(attempt.get("content_hash") or "")
                    != item.history_content_hash
                    or str(attempt.get("raw_manifest_key") or "")
                    != item.history_raw_manifest_key
                ):
                    raise StateConflict(
                        f"Competition {item.competition_id} history raw changed"
                    )
            yield _CursorBoundControlStore(base=self, cursor=cursor)
            self._refresh_registry_scopes(cursor)

    def assert_no_active_publication_generation(
        self,
        *,
        source: str = "fbref",
    ) -> dict[str, Any]:
        """Fail while any active generation can race an ops mutation."""

        normalized_source = _text(source, "source")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT run.run_id, run.run_type, run.status,
                       run.request_limit, run.byte_limit, run.metadata,
                       publication.owner_run_id, publication.owner_dag_id,
                       publication.acquired_at, publication.expires_at,
                       publication.released_at,
                       (publication.released_at IS NULL
                        AND publication.expires_at > clock_timestamp()) AS active
                FROM fbref_control.publication_lock AS publication
                JOIN fbref_control.crawl_run AS run
                  ON run.run_id = publication.owner_run_id
                WHERE publication.source = %s
                """,
                (normalized_source,),
            )
            run = _fetchone(cursor)
        if run is None:
            return {
                "source": normalized_source,
                "safe": True,
                "active": False,
                "phase": None,
            }
        _run_metadata, publication = _publication_metadata(
            run["metadata"], source=normalized_source
        )
        lock = {
            "owner_run_id": run["owner_run_id"],
            "owner_dag_id": run.get("owner_dag_id"),
            "acquired_at": run.get("acquired_at"),
            "expires_at": run.get("expires_at"),
            "released_at": run.get("released_at"),
            "active": bool(run.get("active")),
        }
        result = self._publication_generation_result(run, publication, lock)
        if result["active"]:
            raise StateConflict(
                "Active publication generation makes this operation unsafe: "
                f"source={normalized_source}, phase={result['phase']}"
            )
        result["safe"] = True
        return result

    @staticmethod
    def _terminal_airflow_owner_evidence(
        cursor: Any,
        *,
        owner_run_id: str,
        owner_dag_id: Any,
    ) -> Optional[dict[str, str]]:
        """Prove a lock owner's Airflow DagRun is terminal, or return None.

        #2022: an Airflow DagRun marked ``success`` or ``failed`` can never
        release its publication lock, which previously stayed active until the
        TTL.  The takeover is allowed only on exact evidence: the owner
        crawl_run metadata carries ``airflow_run_id``, ``public.dag_run``
        shows that run terminal for the lock row's ``owner_dag_id``, and no
        ``public.task_instance`` of the DagRun is active: ``running``,
        ``queued``, ``restarting``, ``scheduled``, ``up_for_retry``,
        ``up_for_reschedule`` or ``deferred``. Anything missing or
        nonterminal returns ``None`` so callers keep the TTL-only behaviour;
        a takeover is never guessed.
        Plain reads only, issued while the caller already holds the
        publication row lock, so no crawl_run/Airflow FOR UPDATE lock-order
        inversion can arise.
        """
        dag_id = None if owner_dag_id is None else str(owner_dag_id).strip()
        if not dag_id:
            return None
        cursor.execute(
            """
            SELECT metadata ->> 'airflow_run_id' AS airflow_run_id
            FROM fbref_control.crawl_run
            WHERE run_id = %s
            """,
            (owner_run_id,),
        )
        row = _fetchone(cursor)
        airflow_run_id = (
            str(row.get("airflow_run_id") or "").strip() if row else ""
        )
        if not airflow_run_id:
            return None
        cursor.execute(
            """
            SELECT state
            FROM public.dag_run
            WHERE dag_id = %s AND run_id = %s
            """,
            (dag_id, airflow_run_id),
        )
        dag_run = _fetchone(cursor)
        if dag_run is None:
            return None
        dag_state = str(dag_run.get("state") or "").strip().casefold()
        if dag_state not in {"success", "failed"}:
            return None
        cursor.execute(
            """
            SELECT 1
            FROM public.task_instance
            WHERE dag_id = %s AND run_id = %s
              AND state IN (
                  'running', 'queued', 'restarting', 'scheduled',
                  'up_for_retry', 'up_for_reschedule', 'deferred'
              )
            LIMIT 1
            """,
            (dag_id, airflow_run_id),
        )
        if _fetchone(cursor) is not None:
            return None
        return {
            "reason": "airflow_owner_terminal",
            "previous_owner_run_id": str(owner_run_id),
            "previous_owner_dag_id": dag_id,
            "previous_airflow_run_id": airflow_run_id,
            "previous_airflow_state": dag_state,
        }

    def acquire_publication_lock(
        self,
        run_id: object,
        *,
        dag_id: object,
        source: str = "fbref",
        ttl_seconds: int = 18 * 60 * 60,
        queue: bool = False,
    ) -> dict:
        """Acquire the source lock spanning Bronze through master Gold.

        An active different-owner lock is taken over immediately, without
        waiting for its TTL, when ``_terminal_airflow_owner_evidence`` proves
        the owner's Airflow DagRun terminal with no active task; the
        new lock row's metadata then records the takeover.  Ordinary expired
        takeovers keep ``metadata='{}'``.  Priority, queue ordering, exact-
        owner idempotency, and release/expiry semantics are unchanged.
        """

        normalized_run_id = _uuid(run_id, "run_id")
        normalized_dag_id = _text(dag_id, "dag_id")
        normalized_source = _text(source, "source")
        normalized_ttl = int(ttl_seconds)
        if not 60 <= normalized_ttl <= 14 * 24 * 60 * 60:
            raise ValueError("publication lock ttl_seconds must be 60..1209600")
        with self._transaction() as cursor:
            self._lock_publication_writer_fence(
                cursor, normalized_source
            )
            cursor.execute(
                ("SELECT status, run_type FROM fbref_control.crawl_run WHERE run_id = %s"
                 if queue else "SELECT status FROM fbref_control.crawl_run WHERE run_id = %s"),
                (normalized_run_id,),
            )
            run = _fetchone(cursor)
            if run is None or str(run["status"]) != "running":
                raise StateConflict(
                    "Publication lock owner must be an existing running run"
                )
            if not queue:
                # Atomic current priority also applies to sealed legacy callers
                # such as the janitor, whose acquire signature stays unchanged.
                cursor.execute("""
                    SELECT waiter.run_id AS priority_owner
                    FROM fbref_control.publication_waiter waiter
                    JOIN fbref_control.crawl_run queued_run ON queued_run.run_id=waiter.run_id
                    JOIN fbref_control.crawl_run requester ON requester.run_id=%s
                    WHERE waiter.source=%s AND queued_run.status='running'
                      AND queued_run.run_type='current' AND requester.run_type<>'current'
                      AND waiter.run_id<>requester.run_id
                      AND NOT EXISTS (SELECT 1 FROM fbref_control.publication_lock owned
                        WHERE owned.source=waiter.source AND owned.owner_run_id=requester.run_id
                          AND owned.released_at IS NULL AND owned.expires_at>clock_timestamp())
                    LIMIT 1
                """, (normalized_run_id, normalized_source))
                if _fetchone(cursor) is not None:
                    raise StateConflict("FBref publication is locked by another control run")
            if queue:
                owned = self._select_publication_lock_for_update(cursor, normalized_source)
                if owned and str(owned["owner_run_id"]) == normalized_run_id:
                    if owned["released_at"] is not None or not bool(owned["active"]):
                        raise StateConflict("Released or expired publication generation cannot be reacquired by the same run")
                    # Queue order applies to new acquisitions. A committed owner
                    # retry must finish/release, rather than wait on its own lock.
                    cursor.execute("DELETE FROM fbref_control.publication_waiter WHERE source=%s AND run_id=%s",
                                   (normalized_source, normalized_run_id))
                    return {**owned, "acquired": False, "idempotent": True}
                cursor.execute("""
                    INSERT INTO fbref_control.publication_waiter(source,run_id,priority)
                    VALUES (%s,%s,%s) ON CONFLICT(source,run_id) DO NOTHING
                """, (normalized_source, normalized_run_id,
                      100 if run["run_type"] == "current" else 10))
                cursor.execute("""
                    SELECT waiter.run_id FROM fbref_control.publication_waiter waiter
                    JOIN fbref_control.crawl_run queued_run ON queued_run.run_id=waiter.run_id
                    WHERE waiter.source=%s AND queued_run.status='running'
                    ORDER BY waiter.priority DESC,waiter.queued_at,waiter.run_id LIMIT 1
                """, (normalized_source,))
                head = _fetchone(cursor)
                if head and str(head["run_id"]) != normalized_run_id:
                    return {"acquired": False, "queued": True}
            cursor.execute(
                """
                INSERT INTO fbref_control.publication_lock (
                    source, owner_run_id, owner_dag_id, expires_at
                ) VALUES (
                    %s, %s, %s,
                    clock_timestamp() + (%s * interval '1 second')
                )
                ON CONFLICT (source) DO NOTHING
                """,
                (
                    normalized_source,
                    normalized_run_id,
                    normalized_dag_id,
                    normalized_ttl,
                ),
            )
            inserted = cursor.rowcount == 1
            cursor.execute(
                """
                SELECT source, owner_run_id, owner_dag_id, acquired_at,
                       expires_at, released_at,
                       (released_at IS NULL
                        AND expires_at > clock_timestamp()) AS active
                FROM fbref_control.publication_lock
                WHERE source = %s
                FOR UPDATE
                """,
                (normalized_source,),
            )
            lock = _fetchone(cursor)
            if lock is None:  # pragma: no cover - guarded by INSERT/PK
                raise ControlStoreError("Publication lock row disappeared")
            current_owner = str(lock["owner_run_id"])
            if current_owner == normalized_run_id:
                if lock["released_at"] is not None or not bool(lock["active"]):
                    raise StateConflict(
                        "Released or expired publication generation cannot "
                        "be reacquired by the same run"
                    )
                if queue:
                    cursor.execute("DELETE FROM fbref_control.publication_waiter WHERE source=%s AND run_id=%s",
                                   (normalized_source, normalized_run_id))
                return {
                    **lock,
                    "acquired": inserted,
                    "idempotent": not inserted,
                }
            stale_takeover = None
            if bool(lock["active"]):
                stale_takeover = self._terminal_airflow_owner_evidence(
                    cursor,
                    owner_run_id=current_owner,
                    owner_dag_id=lock.get("owner_dag_id"),
                )
                if stale_takeover is None:
                    if queue:
                        return {"acquired": False, "queued": True, "owner_run_id": current_owner}
                    raise StateConflict(
                        "FBref publication is locked by another control run"
                    )
            cursor.execute(
                """
                UPDATE fbref_control.publication_lock
                SET owner_run_id = %s,
                    owner_dag_id = %s,
                    acquired_at = clock_timestamp(),
                    expires_at = clock_timestamp()
                        + (%s * interval '1 second'),
                    released_at = NULL,
                    metadata = %s::jsonb
                WHERE source = %s
                RETURNING source, owner_run_id, owner_dag_id, acquired_at,
                          expires_at, released_at
                """,
                (
                    normalized_run_id,
                    normalized_dag_id,
                    normalized_ttl,
                    "{}"
                    if stale_takeover is None
                    else _json({"takeover": stale_takeover}),
                    normalized_source,
                ),
            )
            replaced = _fetchone(cursor)
            if queue:
                cursor.execute("DELETE FROM fbref_control.publication_waiter WHERE source=%s AND run_id=%s",
                               (normalized_source, normalized_run_id))
            return {**replaced, "acquired": True, "idempotent": False}

    def current_publication_waiter_pending(self, source: str = "fbref") -> bool:
        """True while a running current run waits in the lock queue (#1332)."""

        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT 1
                FROM fbref_control.publication_waiter AS waiter
                JOIN fbref_control.crawl_run AS queued_run
                  ON queued_run.run_id = waiter.run_id
                WHERE waiter.source = %s
                  AND queued_run.status = 'running'
                  AND queued_run.run_type = 'current'
                LIMIT 1
                """,
                (_text(source, "source"),),
            )
            return _fetchone(cursor) is not None

    def release_publication_lock(
        self,
        run_id: object,
        *,
        source: str = "fbref",
    ) -> dict:
        """Release only the publication generation owned by ``run_id``."""

        normalized_run_id = _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT owner_run_id, released_at
                FROM fbref_control.publication_lock
                WHERE source = %s
                FOR UPDATE
                """,
                (normalized_source,),
            )
            lock = _fetchone(cursor)
            if lock is None:
                return {"source": normalized_source, "released": False}
            if str(lock["owner_run_id"]) != normalized_run_id:
                raise StateConflict(
                    "Cannot release another control run's publication lock"
                )
            if lock["released_at"] is not None:
                return {
                    "source": normalized_source,
                    "owner_run_id": normalized_run_id,
                    "released": True,
                    "idempotent": True,
                }
            cursor.execute(
                """
                UPDATE fbref_control.publication_lock
                SET released_at = clock_timestamp()
                WHERE source = %s AND owner_run_id = %s
                RETURNING released_at
                """,
                (normalized_source, normalized_run_id),
            )
            released = _fetchone(cursor)
            if released is None:  # pragma: no cover - row lock guards this
                raise ControlStoreError("Publication lock release lost its row")
            return {
                "source": normalized_source,
                "owner_run_id": normalized_run_id,
                "released": True,
                "idempotent": False,
                "released_at": released["released_at"],
            }

    def renew_publication_lock(
        self,
        run_id: object,
        *,
        source: str = "fbref",
        ttl_seconds: int = 8 * 24 * 60 * 60,
    ) -> dict:
        """Extend only an active exact-owner lock from the database clock."""

        normalized_run_id = _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        normalized_ttl = int(ttl_seconds)
        if not 60 <= normalized_ttl <= 14 * 24 * 60 * 60:
            raise ValueError("publication lock ttl_seconds must be 60..1209600")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT owner_run_id, released_at,
                       expires_at > clock_timestamp() AS active
                FROM fbref_control.publication_lock
                WHERE source = %s
                FOR UPDATE
                """,
                (normalized_source,),
            )
            lock = _fetchone(cursor)
            if (
                lock is None
                or str(lock["owner_run_id"]) != normalized_run_id
                or lock["released_at"] is not None
                or not bool(lock["active"])
            ):
                raise StateConflict(
                    "Only the active publication owner can renew the lock"
                )
            cursor.execute(
                """
                UPDATE fbref_control.publication_lock
                SET expires_at = clock_timestamp()
                    + (%s * interval '1 second')
                WHERE source = %s AND owner_run_id = %s
                RETURNING source, owner_run_id, owner_dag_id, acquired_at,
                          expires_at, released_at
                """,
                (normalized_ttl, normalized_source, normalized_run_id),
            )
            renewed = _fetchone(cursor)
            if renewed is None:  # pragma: no cover - row lock guards this
                raise ControlStoreError("Publication lock renewal lost its row")
            return renewed

    def get_publication_lock(
        self, *, source: str = "fbref"
    ) -> Optional[dict]:
        """Return current lock evidence with a database-clock active flag."""

        normalized_source = _text(source, "source")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT source, owner_run_id, owner_dag_id, acquired_at,
                       expires_at, released_at,
                       (released_at IS NULL
                        AND expires_at > clock_timestamp()) AS active
                FROM fbref_control.publication_lock
                WHERE source = %s
                """,
                (normalized_source,),
            )
            return _fetchone(cursor)

    def assert_publication_lock_owner(
        self,
        run_id: object,
        *,
        source: str = "fbref",
    ) -> dict:
        """Fail unless ``run_id`` owns the active publication generation."""
        normalized_run_id = _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT source, owner_run_id, owner_dag_id, acquired_at,
                       expires_at, released_at,
                       (released_at IS NULL
                        AND expires_at > clock_timestamp()) AS active
                FROM fbref_control.publication_lock
                WHERE source = %s
                """,
                (normalized_source,),
            )
            lock = _fetchone(cursor)
        if (
            lock is None
            or str(lock["owner_run_id"]) != normalized_run_id
            or lock["released_at"] is not None
            or not bool(lock["active"])
        ):
            raise StateConflict(
                "Active publication lock is not owned by this control run"
            )
        lock["owner_run_id"] = str(lock["owner_run_id"])
        lock["active"] = True
        return lock

    @contextmanager
    def guard_publication_lock(
        self,
        run_id: object,
        *,
        source: str = "fbref",
    ):
        """Fence one external publication while its owner is still active.

        The row lock is deliberately held across the caller's Trino/Iceberg
        writes.  A release, expiry takeover, or reassignment therefore cannot
        commit between the ownership check and the external publication.

        #2022: the owner is also rejected once its Airflow DagRun is exactly
        provable terminal, so stale fences cannot block the next acquire; the
        transaction rolls back and the lock row stays in place for takeover.
        """

        normalized_run_id = _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT source, owner_run_id, owner_dag_id, acquired_at,
                       expires_at, released_at,
                       (released_at IS NULL
                        AND expires_at > clock_timestamp()) AS active
                FROM fbref_control.publication_lock
                WHERE source = %s
                FOR UPDATE
                """,
                (normalized_source,),
            )
            lock = _fetchone(cursor)
            if (
                lock is None
                or str(lock["owner_run_id"]) != normalized_run_id
                or lock["released_at"] is not None
                or not bool(lock["active"])
            ):
                raise StateConflict(
                    "Active publication lock is not owned by this control run"
                )
            stale_takeover = self._terminal_airflow_owner_evidence(
                cursor,
                owner_run_id=str(lock["owner_run_id"]),
                owner_dag_id=lock.get("owner_dag_id"),
            )
            if stale_takeover is not None:
                raise StateConflict(
                    "Publication lock owner has a terminal "
                    f"{stale_takeover['previous_airflow_state']} Airflow "
                    f"DagRun {stale_takeover['previous_airflow_run_id']}"
                )
            lock["owner_run_id"] = str(lock["owner_run_id"])
            lock["active"] = True
            yield lock

    def finish_run(self, run_id: object, *, succeeded: bool) -> None:
        normalized = _uuid(run_id, "run_id")
        status = "succeeded" if succeeded else "failed"
        with self._transaction() as cursor:
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET status = %s, finished_at = clock_timestamp(),
                    updated_at = clock_timestamp()
                WHERE run_id = %s AND status = 'running'
                """,
                (status, normalized),
            )
            if cursor.rowcount != 1:
                cursor.execute(
                    "SELECT status FROM fbref_control.crawl_run WHERE run_id = %s",
                    (normalized,),
                )
                existing = _fetchone(cursor)
                if existing is None or existing["status"] != status:
                    raise StateConflict(f"Run {normalized} cannot finish as {status}")

    def get_run(self, run_id: object) -> Optional[dict]:
        with self._transaction() as cursor:
            cursor.execute(
                "SELECT * FROM fbref_control.crawl_run WHERE run_id = %s",
                (_uuid(run_id, "run_id"),),
            )
            return _fetchone(cursor)

    def record_raw_baseline(
        self,
        run_id: object,
        evidence: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Anchor one create-once raw inventory digest in control state."""

        run = _uuid(run_id, "run_id")
        normalized = _raw_baseline_evidence(evidence)
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status, metadata
                FROM fbref_control.crawl_run
                WHERE run_id = %s
                FOR UPDATE
                """,
                (run,),
            )
            row = _fetchone(cursor)
            if row is None:
                raise StateConflict(f"Raw baseline run {run} does not exist")
            metadata = _json_mapping(
                row.get("metadata") or {}, "crawl run metadata"
            )
            installed_value = metadata.get("raw_baseline")
            if installed_value is not None:
                installed = _raw_baseline_evidence(
                    _json_mapping(installed_value, "raw_baseline")
                )
                if installed != normalized:
                    raise StateConflict(
                        f"Run {run} already has a different raw baseline"
                    )
                return {**normalized, "idempotent": True}
            if row["status"] != "running":
                raise StateConflict(
                    f"Run {run} cannot anchor its first raw baseline after "
                    f"leaving running state ({row['status']})"
                )
            cursor.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM fbref_control.fetch_attempt
                    WHERE run_id = %s
                ) AS source_started
                """,
                (run,),
            )
            progress = _fetchone(cursor) or {}
            if bool(progress.get("source_started")):
                raise StateConflict(
                    f"Run {run} cannot anchor its first raw baseline after "
                    "fetch processing started"
                )
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET metadata = metadata || %s::jsonb,
                    updated_at = clock_timestamp()
                WHERE run_id = %s
                """,
                (_json({"raw_baseline": normalized}), run),
            )
            if cursor.rowcount != 1:
                raise StateConflict(f"Raw baseline run {run} disappeared")
        return {**normalized, "idempotent": False}

    def get_raw_baseline(self, run_id: object) -> Optional[dict[str, Any]]:
        """Read the immutable control-plane baseline anchor for one run."""

        run = _uuid(run_id, "run_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT metadata -> 'raw_baseline' AS raw_baseline
                FROM fbref_control.crawl_run
                WHERE run_id = %s
                """,
                (run,),
            )
            row = _fetchone(cursor)
        if row is None:
            raise StateConflict(f"Raw baseline run {run} does not exist")
        value = row.get("raw_baseline")
        if value is None:
            return None
        return _raw_baseline_evidence(
            _json_mapping(value, "raw_baseline")
        )

    def record_raw_audit(
        self,
        run_id: object,
        evidence: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Anchor one passed final raw audit before run validation."""

        run = _uuid(run_id, "run_id")
        normalized = _raw_audit_evidence(evidence)
        if normalized["processing_control_run_id"] != run:
            raise StateConflict(
                "Raw audit processing_control_run_id does not match its run"
            )
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status, metadata
                FROM fbref_control.crawl_run
                WHERE run_id = %s
                FOR UPDATE
                """,
                (run,),
            )
            row = _fetchone(cursor)
            if row is None:
                raise StateConflict(f"Raw audit run {run} does not exist")
            metadata = _json_mapping(
                row.get("metadata") or {}, "crawl run metadata"
            )
            installed_value = metadata.get("raw_audit")
            if installed_value is not None:
                installed = _raw_audit_evidence(
                    _json_mapping(installed_value, "raw_audit")
                )
                if installed != normalized:
                    raise StateConflict(
                        f"Run {run} already has a different raw audit anchor"
                    )
                return {**normalized, "idempotent": True}
            if row["status"] != "running":
                raise StateConflict(
                    f"Run {run} cannot anchor its first raw audit after "
                    f"leaving running state ({row['status']})"
                )
            if metadata.get("raw_baseline") is None:
                raise StateConflict(
                    f"Run {run} cannot anchor raw audit without a baseline"
                )
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET metadata = metadata || %s::jsonb,
                    updated_at = clock_timestamp()
                WHERE run_id = %s
                """,
                (_json({"raw_audit": normalized}), run),
            )
            if cursor.rowcount != 1:
                raise StateConflict(f"Raw audit run {run} disappeared")
        return {**normalized, "idempotent": False}

    def get_raw_audit(self, run_id: object) -> Optional[dict[str, Any]]:
        """Read one create-once passed final raw-audit anchor."""

        run = _uuid(run_id, "run_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT metadata -> 'raw_audit' AS raw_audit
                FROM fbref_control.crawl_run
                WHERE run_id = %s
                """,
                (run,),
            )
            row = _fetchone(cursor)
        if row is None:
            raise StateConflict(f"Raw audit run {run} does not exist")
        value = row.get("raw_audit")
        if value is None:
            return None
        return _raw_audit_evidence(_json_mapping(value, "raw_audit"))

    def record_acceptance_cohort(
        self,
        run_id: object,
        evidence: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Create-once anchor for the exact ordered acceptance cohort."""

        run = _uuid(run_id, "run_id")
        normalized = _acceptance_cohort_evidence(evidence)
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status, run_type, request_limit, byte_limit, metadata
                FROM fbref_control.crawl_run
                WHERE run_id = %s
                FOR UPDATE
                """,
                (run,),
            )
            row = _fetchone(cursor)
            if row is None or row["status"] != "running":
                raise StateConflict(
                    f"Run {run} cannot anchor an acceptance cohort"
                )
            expected_scope = (
                "current" if row["run_type"] == "current" else "history"
                if row["run_type"] == "backfill"
                else None
            )
            metadata = _json_mapping(
                row.get("metadata") or {}, "crawl run metadata"
            )
            if (
                expected_scope != normalized["scope"]
                or int(row["request_limit"]) != 100
                or int(row["byte_limit"]) != 50 * 1024 * 1024
                or metadata.get("acceptance_profile") is not True
                or metadata.get("publication_eligible") is not False
                or int(metadata.get("shard_size") or 0) != 25
            ):
                raise StateConflict(
                    f"Run {run} is not the bounded nonpublishing acceptance profile"
                )
            cursor.execute(
                """
                SELECT target_id
                FROM fbref_control.run_target
                WHERE run_id = %s
                ORDER BY ordinal
                """,
                (run,),
            )
            installed_targets = [
                str(item["target_id"]) for item in _fetchall(cursor)
            ]
            if installed_targets != normalized["target_ids"]:
                raise StateConflict(
                    "acceptance cohort anchor differs from immutable run targets"
                )
            installed_value = metadata.get("acceptance_cohort")
            if installed_value is not None:
                installed = _acceptance_cohort_evidence(
                    _json_mapping(installed_value, "acceptance_cohort")
                )
                if installed != normalized:
                    raise StateConflict(
                        f"Run {run} already has different acceptance cohort evidence"
                    )
                return {**normalized, "idempotent": True}
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET metadata = metadata || %s::jsonb,
                    updated_at = clock_timestamp()
                WHERE run_id = %s
                """,
                (_json({"acceptance_cohort": normalized}), run),
            )
            if cursor.rowcount != 1:
                raise StateConflict(f"Acceptance run {run} disappeared")
        return {**normalized, "idempotent": False}

    def record_bronze_acceptance(
        self,
        run_id: object,
        evidence: Mapping[str, Any],
        *,
        replay: bool = False,
    ) -> dict[str, Any]:
        """Create-once passed strict-gate evidence before terminal success."""

        run = _uuid(run_id, "run_id")
        normalized = _bronze_acceptance_evidence(evidence, replay=replay)
        if normalized["processing_control_run_id"] != run:
            raise StateConflict(
                "bronze acceptance processing_control_run_id does not match run"
            )
        key = "bronze_acceptance_replay" if replay else "bronze_acceptance"
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status, metadata
                FROM fbref_control.crawl_run
                WHERE run_id = %s
                FOR UPDATE
                """,
                (run,),
            )
            row = _fetchone(cursor)
            if row is None or row["status"] != "running":
                raise StateConflict(
                    f"Run {run} cannot record first bronze acceptance evidence"
                )
            metadata = _json_mapping(
                row.get("metadata") or {}, "crawl run metadata"
            )
            if replay:
                raw_audit = metadata.get("raw_audit")
                pipeline_metrics_value = metadata.get("pipeline_run_metrics")
                pipeline_metrics = (
                    _validated_replay_pipeline_metrics(
                        _json_mapping(
                            pipeline_metrics_value, "pipeline_run_metrics"
                        )
                    )
                    if pipeline_metrics_value is not None
                    else None
                )
                if (
                    metadata.get("acceptance_replay") is not True
                    or metadata.get("publication_eligible") is not False
                    or str(
                        metadata.get("acceptance_replay_source_run_id") or ""
                    )
                    != normalized["source_control_run_id"]
                    or not isinstance(raw_audit, Mapping)
                    or str(raw_audit.get("status") or "").casefold()
                    != "passed"
                    or raw_audit.get("zero_delta_required") is not True
                    or pipeline_metrics is None
                    or pipeline_metrics["control_run_id"] != run
                    or pipeline_metrics["schema"]
                    != str(metadata.get("acceptance_trino_schema") or "")
                    or pipeline_metrics["mode"]
                    != str(
                        metadata.get("acceptance_persistence_mode") or ""
                    ).casefold()
                    or normalized["strict_gates"].get(
                        "pipeline_metrics_artifact_sha256"
                    )
                    != pipeline_metrics["artifact_sha256"]
                ):
                    raise StateConflict(
                        f"Run {run} lacks strict acceptance replay prerequisites"
                    )
            else:
                cohort_value = metadata.get("acceptance_cohort")
                if not isinstance(cohort_value, Mapping):
                    raise StateConflict(
                        f"Run {run} has no frozen acceptance cohort"
                    )
                cohort = _acceptance_cohort_evidence(cohort_value)
                if (
                    cohort["scope"] != normalized["scope"]
                    or cohort["cohort_size"] != normalized["cohort_size"]
                    or cohort["cohort_sha256"] != normalized["cohort_sha256"]
                ):
                    raise StateConflict(
                        "bronze acceptance marker differs from frozen cohort"
                    )
            installed_value = metadata.get(key)
            if installed_value is not None:
                installed = _bronze_acceptance_evidence(
                    _json_mapping(installed_value, key), replay=replay
                )
                if installed != normalized:
                    raise StateConflict(
                        f"Run {run} already has different {key} evidence"
                    )
                return {**normalized, "idempotent": True}
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET metadata = metadata || %s::jsonb,
                    updated_at = clock_timestamp()
                WHERE run_id = %s
                """,
                (_json({key: normalized}), run),
            )
            if cursor.rowcount != 1:
                raise StateConflict(f"Acceptance run {run} disappeared")
        return {**normalized, "idempotent": False}

    def record_replay_control_effects(
        self,
        run_id: object,
        evidence: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Anchor actual rollback-only replay control effects create-once."""

        run = _uuid(run_id, "run_id")
        normalized = normalize_replay_control_effects(evidence)
        if normalized["control_run_id"] != run:
            raise StateConflict(
                "replay control effects do not belong to their control run"
            )
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status, run_type, metadata
                FROM fbref_control.crawl_run
                WHERE run_id = %s
                FOR UPDATE
                """,
                (run,),
            )
            row = _fetchone(cursor)
            if (
                row is None
                or row["status"] != "running"
                or row["run_type"] != "replay"
            ):
                raise StateConflict(
                    f"Run {run} cannot anchor replay control effects"
                )
            metadata = _json_mapping(
                row.get("metadata") or {}, "crawl run metadata"
            )
            if (
                metadata.get("acceptance_replay") is not True
                or _uuid(
                    metadata.get("acceptance_replay_source_run_id"),
                    "acceptance_replay_source_run_id",
                )
                != normalized["source_run_id"]
                or str(
                    metadata.get("acceptance_persistence_mode") or ""
                ).casefold()
                != normalized["mode"]
            ):
                raise StateConflict(
                    f"Run {run} control effects differ from its replay profile"
                )
            installed_value = metadata.get(
                "acceptance_replay_control_effects"
            )
            if installed_value is not None:
                installed = normalize_replay_control_effects(
                    _json_mapping(
                        installed_value,
                        "acceptance_replay_control_effects",
                    )
                )
                if installed != normalized:
                    raise StateConflict(
                        f"Run {run} already has different replay control effects"
                    )
                return installed
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET metadata = metadata || %s::jsonb,
                    updated_at = clock_timestamp()
                WHERE run_id = %s
                """,
                (
                    _json(
                        {
                            "acceptance_replay_control_effects": normalized
                        }
                    ),
                    run,
                ),
            )
            if cursor.rowcount != 1:
                raise StateConflict(f"Acceptance run {run} disappeared")
        return normalized

    def get_replay_control_effects(
        self, run_id: object
    ) -> Optional[dict[str, Any]]:
        """Read one validated run-bound actual control-effects artifact."""

        run = _uuid(run_id, "run_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT metadata -> 'acceptance_replay_control_effects'
                           AS effects
                FROM fbref_control.crawl_run
                WHERE run_id = %s
                """,
                (run,),
            )
            row = _fetchone(cursor)
        if row is None:
            raise StateConflict(f"Acceptance run {run} does not exist")
        value = row.get("effects")
        if value is None:
            return None
        return normalize_replay_control_effects(
            _json_mapping(value, "acceptance_replay_control_effects")
        )

    @contextmanager
    def replay_control_transaction(
        self,
        *,
        replay_run_id: object,
        source_run_id: object,
        mode: object,
        targets: Sequence[Mapping[str, Any]],
    ):
        """Run real ControlStore methods on clones, then always roll them back."""

        replay_run = _uuid(replay_run_id, "replay_run_id")
        source_run = _uuid(source_run_id, "source_run_id")
        if replay_run == source_run:
            raise ValueError("replay and source control runs must be distinct")
        normalized_mode = _text(mode, "mode").casefold()
        if normalized_mode not in {"sequential", "batch"}:
            raise ValueError("replay control mode is invalid")
        normalized_targets = _replay_control_targets(targets)
        connection = self._connect()
        cursor = self._cursor(connection)
        replay_control = None
        effects = None
        try:
            cursor.execute(
                """
                SELECT run_id, status, run_type, metadata
                FROM fbref_control.crawl_run
                WHERE run_id IN (%s, %s)
                ORDER BY run_id
                FOR SHARE
                """,
                (source_run, replay_run),
            )
            runs = {
                str(row["run_id"]): row for row in _fetchall(cursor)
            }
            replay_row = runs.get(replay_run)
            source_row = runs.get(source_run)
            replay_metadata = (
                {}
                if replay_row is None
                else _json_mapping(
                    replay_row.get("metadata") or {},
                    "replay crawl run metadata",
                )
            )
            if (
                source_row is None
                or source_row["status"] != "succeeded"
                or replay_row is None
                or replay_row["status"] != "running"
                or replay_row["run_type"] != "replay"
                or replay_metadata.get("acceptance_replay") is not True
                or _uuid(
                    replay_metadata.get("acceptance_replay_source_run_id"),
                    "acceptance_replay_source_run_id",
                )
                != source_run
                or str(
                    replay_metadata.get("acceptance_persistence_mode") or ""
                ).casefold()
                != normalized_mode
            ):
                raise StateConflict("replay control transaction profile is invalid")
            cursor.execute(
                """
                WITH ranked_attempt AS (
                    SELECT attempt.run_id, attempt.target_id,
                           attempt.logical_refresh_id, attempt.content_hash,
                           row_number() OVER (
                               PARTITION BY attempt.target_id,
                                            attempt.logical_refresh_id
                               ORDER BY attempt.lease_epoch DESC,
                                        attempt.attempt_number DESC,
                                        attempt.attempt_id DESC
                           ) AS attempt_rank
                    FROM fbref_control.fetch_attempt AS attempt
                    WHERE attempt.run_id = %s
                      AND attempt.status = 'succeeded'
                )
                SELECT target.target_id, target.logical_refresh_id,
                       frontier.page_kind, frontier.source_ids,
                       frontier.canonical_url, attempt.content_hash
                FROM fbref_control.run_target AS target
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = target.target_id
                JOIN ranked_attempt AS attempt
                  ON attempt.run_id = target.run_id
                 AND attempt.target_id = target.target_id
                 AND attempt.logical_refresh_id = target.logical_refresh_id
                 AND attempt.attempt_rank = 1
                WHERE target.run_id = %s
                  AND frontier.page_kind = 'match'
                ORDER BY target.ordinal, target.target_id
                """,
                (source_run, source_run),
            )
            source_targets = _fetchall(cursor)
            if len(source_targets) != len(normalized_targets):
                raise StateConflict(
                    "replay control targets differ from the source match cohort"
                )
            for expected, actual in zip(normalized_targets, source_targets):
                actual_source_ids = _json_mapping(
                    actual.get("source_ids") or {}, "source target source_ids"
                )
                if (
                    str(actual.get("target_id") or "")
                    != expected["target_id"]
                    or str(actual.get("logical_refresh_id") or "")
                    != expected["logical_refresh_id"]
                    or str(actual.get("page_kind") or "").casefold()
                    != expected["page_kind"]
                    or actual_source_ids != expected["source_ids"]
                    or str(actual.get("canonical_url") or "")
                    != expected["canonical_url"]
                    or str(actual.get("content_hash") or "")
                    != expected["content_hash"]
                ):
                    raise StateConflict(
                        "replay control target differs from immutable source"
                    )

            replay_uuid = uuid.UUID(replay_run)
            for target in normalized_targets:
                replay_target = make_replay_control_target_id(
                    replay_run, target["target_id"]
                )
                replay_refresh = make_replay_control_refresh_id(
                    replay_run, target["logical_refresh_id"]
                )
                attempt_id = str(
                    uuid.uuid5(
                        replay_uuid,
                        "fbref-acceptance-control-attempt:"
                        + target["logical_refresh_id"],
                    )
                )
                claim_token = str(
                    uuid.uuid5(
                        replay_uuid,
                        "fbref-acceptance-control-fetch-token:"
                        + target["logical_refresh_id"],
                    )
                )
                cursor.execute(
                    """
                    INSERT INTO fbref_control.page_frontier (
                        target_id, source, page_kind, canonical_url,
                        source_ids, refresh_policy, state, priority,
                        lease_epoch, last_fetched_at, last_http_status,
                        last_content_hash
                    ) VALUES (
                        %s, 'fbref', 'match', %s, %s::jsonb,
                        'historical_once', 'fetched', 0, 1,
                        clock_timestamp(), 200, %s
                    )
                    """,
                    (
                        replay_target,
                        "https://acceptance.invalid/fbref-control/"
                        f"{replay_run}/{target['ordinal']}",
                        _json(target["source_ids"]),
                        target["content_hash"],
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO fbref_control.run_target (
                        run_id, target_id, logical_refresh_id, ordinal, status
                    ) VALUES (%s, %s, %s, %s, 'succeeded')
                    """,
                    (
                        replay_run,
                        replay_target,
                        replay_refresh,
                        target["ordinal"],
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO fbref_control.fetch_attempt (
                        attempt_id, run_id, target_id, logical_refresh_id,
                        attempt_number, claim_token, lease_epoch, status,
                        http_status, content_hash, raw_manifest_key,
                        finished_at
                    ) VALUES (
                        %s, %s, %s, %s, 1, %s, 1, 'succeeded', 200, %s,
                        %s, clock_timestamp()
                    )
                    """,
                    (
                        attempt_id,
                        replay_run,
                        replay_target,
                        replay_refresh,
                        claim_token,
                        target["content_hash"],
                        f"acceptance-replay-control://{replay_refresh}",
                    ),
                )
            self._refresh_scope_summaries(cursor, [
                make_replay_control_target_id(replay_run, target["target_id"])
                for target in normalized_targets
            ])
            replay_control = _CursorBoundReplayControlStore(
                base=self,
                cursor=cursor,
                replay_run_id=replay_run,
                source_run_id=source_run,
                mode=normalized_mode,
                targets=normalized_targets,
            )
            replay_control._claim_all()
            yield replay_control
            effects = replay_control._capture_effects()
        except BaseException:
            connection.rollback()
            raise
        else:
            connection.rollback()
        finally:
            cursor.close()
            connection.close()
        if replay_control is None or effects is None:  # pragma: no cover
            raise ControlStoreError("replay control transaction produced no effects")
        replay_control.effects = self.record_replay_control_effects(
            replay_run, effects
        )

    def record_replay_pipeline_metrics(
        self,
        run_id: object,
        *,
        schema: object,
        mode: object,
        elapsed_seconds: object,
        statement_counts: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Atomically anchor metrics produced by the actual replay parser."""

        run = _uuid(run_id, "run_id")
        normalized_schema = validate_identifier(
            _text(schema, "schema"), "schema"
        )
        normalized_mode = str(mode or "").strip().casefold()
        if normalized_mode not in {"sequential", "batch"}:
            raise ValueError("replay pipeline metrics mode is invalid")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status, run_type, metadata
                FROM fbref_control.crawl_run
                WHERE run_id = %s
                FOR UPDATE
                """,
                (run,),
            )
            row = _fetchone(cursor)
            if row is None or row["status"] != "running" or (
                row["run_type"] != "replay"
            ):
                raise StateConflict(
                    f"Run {run} cannot anchor replay pipeline metrics"
                )
            metadata = _json_mapping(
                row.get("metadata") or {}, "crawl run metadata"
            )
            if (
                metadata.get("acceptance_replay") is not True
                or str(metadata.get("acceptance_trino_schema") or "")
                != normalized_schema
                or str(
                    metadata.get("acceptance_persistence_mode") or ""
                ).casefold()
                != normalized_mode
            ):
                raise StateConflict(
                    f"Run {run} metrics differ from its pinned replay profile"
                )
            source_run = _uuid(
                metadata.get("acceptance_replay_source_run_id"),
                "acceptance_replay_source_run_id",
            )
            installed_value = metadata.get("pipeline_run_metrics")
            if installed_value is not None:
                installed = _validated_replay_pipeline_metrics(
                    _json_mapping(
                        installed_value, "pipeline_run_metrics"
                    )
                )
                if (
                    installed["control_run_id"] != run
                    or installed["schema"] != normalized_schema
                    or installed["mode"] != normalized_mode
                ):
                    raise StateConflict(
                        f"Run {run} already has different replay metrics"
                    )
                return {**installed, "idempotent": True}
            cursor.execute(
                """
                SELECT target.target_id,
                       frontier.source_ids ->> 'match_id' AS match_id
                FROM fbref_control.run_target AS target
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = target.target_id
                WHERE target.run_id = %s
                  AND frontier.page_kind = 'match'
                ORDER BY match_id, target.target_id
                """,
                (source_run,),
            )
            match_keys = []
            for target in _fetchall(cursor):
                target_id = str(target.get("target_id") or "")
                match_id = str(target.get("match_id") or "")
                if target_id != f"fbref:match:{match_id}" or not match_id:
                    raise StateConflict(
                        f"Run {run} has an invalid match target key"
                    )
                match_keys.append(match_id)
            if not match_keys or len(match_keys) != len(set(match_keys)):
                raise StateConflict(
                    f"Run {run} has no unique replay match cohort"
                )
            match_keys.sort()
            encoded_keys = json.dumps(
                match_keys,
                ensure_ascii=False,
                separators=(",", ":"),
                sort_keys=True,
            ).encode("utf-8")
            core = {
                "schema_version": "fbref-pipeline-run-metrics-v1",
                "control_run_id": run,
                "schema": normalized_schema,
                "mode": normalized_mode,
                "elapsed_seconds": elapsed_seconds,
                "match_count": len(match_keys),
                "match_keys_sha256": hashlib.sha256(
                    encoded_keys
                ).hexdigest(),
                "statement_counts": dict(statement_counts),
            }
            anchored = _validated_replay_pipeline_metrics(
                {
                    **core,
                    "artifact_sha256": hashlib.sha256(
                        _json(core).encode("utf-8")
                    ).hexdigest(),
                }
            )
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET metadata = metadata || %s::jsonb,
                    updated_at = clock_timestamp()
                WHERE run_id = %s
                """,
                (_json({"pipeline_run_metrics": anchored}), run),
            )
            if cursor.rowcount != 1:
                raise StateConflict(f"Acceptance run {run} disappeared")
        return {**anchored, "idempotent": False}

    def seal_raw_fetch_attempts(self, run_id: object) -> dict[str, Any]:
        """Freeze and fingerprint the successful-attempt set before audit.

        ``claim_targets`` holds the same crawl-run row lock, so no new worker
        can enter after the marker is installed.  The active-work checks make
        an in-flight completion lose this race safely: the audit retries only
        after that transaction has reached a terminal attempt state.
        """

        run = _uuid(run_id, "run_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status, metadata
                FROM fbref_control.crawl_run
                WHERE run_id = %s
                FOR UPDATE
                """,
                (run,),
            )
            row = _fetchone(cursor)
            if row is None:
                raise StateConflict(f"Raw audit run {run} does not exist")
            if row["status"] not in {
                "running",
                "succeeded",
                "failed",
                "cancelled",
            }:
                raise StateConflict(
                    f"Raw audit run {run} is not sealable ({row['status']})"
                )
            cursor.execute(
                """
                SELECT
                    (SELECT count(*)
                     FROM fbref_control.fetch_attempt
                     WHERE run_id = %s AND status = 'claimed')
                        AS claimed_attempts,
                    (SELECT count(*)
                     FROM fbref_control.page_frontier
                     WHERE lease_run_id = %s AND state = 'leased')
                        AS active_leases,
                    (SELECT count(*)
                     FROM fbref_control.budget_reservation
                     WHERE run_id = %s AND status = 'reserved')
                        AS active_reservations
                """,
                (run, run, run),
            )
            active = _fetchone(cursor) or {}
            active_counts = {
                key: int(active.get(key) or 0)
                for key in (
                    "claimed_attempts",
                    "active_leases",
                    "active_reservations",
                )
            }
            if any(active_counts.values()):
                raise StateConflict(
                    f"Raw audit run {run} still has active fetch work: "
                    f"{active_counts}"
                )
            cursor.execute(
                """
                SELECT attempt_id
                FROM fbref_control.fetch_attempt
                WHERE run_id = %s AND status = 'succeeded'
                ORDER BY attempt_id
                """,
                (run,),
            )
            snapshot = _attempt_snapshot(
                item["attempt_id"] for item in _fetchall(cursor)
            )
            metadata = _json_mapping(
                row.get("metadata") or {}, "crawl run metadata"
            )
            installed_value = metadata.get("raw_fetch_attempt_snapshot")
            if installed_value is not None:
                installed = _validated_attempt_snapshot(
                    _json_mapping(
                        installed_value, "raw_fetch_attempt_snapshot"
                    )
                )
                if installed != snapshot:
                    raise StateConflict(
                        f"Run {run} successful fetch attempts changed after seal"
                    )
                return {**snapshot, "idempotent": True}
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET metadata = metadata || %s::jsonb,
                    updated_at = clock_timestamp()
                WHERE run_id = %s
                """,
                (_json({"raw_fetch_attempt_snapshot": snapshot}), run),
            )
            if cursor.rowcount != 1:
                raise StateConflict(f"Raw audit run {run} disappeared")
        return {**snapshot, "idempotent": False}

    def reserve_budget(
        self,
        run_id: object,
        logical_refresh_id: object,
        *,
        requests: int = 1,
        bytes_: int,
        reservation_id: Optional[object] = None,
        attempt_id: Optional[object] = None,
    ) -> BudgetReservation:
        """Atomically reserve capacity before constructing a network request."""
        run = _uuid(run_id, "run_id")
        refresh = _uuid(logical_refresh_id, "logical_refresh_id")
        requested = _non_negative(requests, "requests")
        byte_count = _non_negative(bytes_, "bytes_")
        if reservation_id is None and attempt_id is None:
            raise ValueError(
                "reservation_id or attempt_id is required for idempotent budget use"
            )
        reservation = _uuid(
            reservation_id or make_budget_reservation_id(attempt_id),
            "reservation_id",
        )
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT * FROM fbref_control.crawl_run
                WHERE run_id = %s FOR UPDATE
                """,
                (run,),
            )
            crawl_run = _fetchone(cursor)
            if crawl_run is None or crawl_run["status"] != "running":
                raise StateConflict(f"Run {run} is not running")
            cursor.execute(
                """
                SELECT * FROM fbref_control.budget_reservation
                WHERE reservation_id = %s FOR UPDATE
                """,
                (reservation,),
            )
            existing = _fetchone(cursor)
            if existing is not None:
                result = _budget_from_row(existing)
                if (
                    result.run_id != run
                    or result.logical_refresh_id != refresh
                    or result.requests_reserved != requested
                    or result.bytes_reserved != byte_count
                ):
                    raise StateConflict(
                        f"Refresh {refresh} already has a different reservation"
                    )
                return result

            projected_requests = (
                int(crawl_run["requests_used"])
                + int(crawl_run["requests_reserved"])
                + requested
            )
            projected_bytes = (
                int(crawl_run["bytes_used"])
                + int(crawl_run["bytes_reserved"])
                + byte_count
            )
            if (
                projected_requests > int(crawl_run["request_limit"])
                or projected_bytes > int(crawl_run["byte_limit"])
            ):
                raise BudgetExceeded(
                    f"Run {run} budget cannot reserve "
                    f"{requested} request(s) and {byte_count} bytes"
                )
            cursor.execute(
                """
                INSERT INTO fbref_control.budget_reservation (
                    reservation_id, run_id, logical_refresh_id,
                    requests_reserved, bytes_reserved
                ) VALUES (%s, %s, %s, %s, %s)
                RETURNING *
                """,
                (reservation, run, refresh, requested, byte_count),
            )
            row = _fetchone(cursor)
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET requests_reserved = requests_reserved + %s,
                    bytes_reserved = bytes_reserved + %s,
                    updated_at = clock_timestamp()
                WHERE run_id = %s
                """,
                (requested, byte_count, run),
            )
            if row is None:
                raise ControlStoreError("Budget reservation insert returned no row")
            return _budget_from_row(row)

    def settle_budget(
        self,
        reservation_id: object,
        *,
        requests_used: int,
        bytes_used: int,
    ) -> BudgetReservation:
        """Settle once; repeated settlement with identical usage is harmless."""
        reservation = _uuid(reservation_id, "reservation_id")
        used_requests = _non_negative(requests_used, "requests_used")
        used_bytes = _non_negative(bytes_used, "bytes_used")
        with self._transaction() as cursor:
            # Discover the owning run without taking a row lock. Every
            # mutating budget path then locks crawl_run before reservations,
            # which prevents reserve/settle/reap/abort lock inversions.
            cursor.execute(
                """
                SELECT * FROM fbref_control.budget_reservation
                WHERE reservation_id = %s
                """,
                (reservation,),
            )
            row = _fetchone(cursor)
            if row is None:
                raise StateConflict(f"Unknown budget reservation {reservation}")
            discovered = _budget_from_row(row)

            cursor.execute(
                """
                SELECT * FROM fbref_control.crawl_run
                WHERE run_id = %s FOR UPDATE
                """,
                (discovered.run_id,),
            )
            crawl_run = _fetchone(cursor)
            if crawl_run is None:
                raise StateConflict(f"Unknown run {discovered.run_id}")
            cursor.execute(
                """
                SELECT * FROM fbref_control.budget_reservation
                WHERE reservation_id = %s FOR UPDATE
                """,
                (reservation,),
            )
            row = _fetchone(cursor)
            if row is None:
                raise StateConflict(f"Unknown budget reservation {reservation}")
            current = _budget_from_row(row)
            if current.run_id != discovered.run_id:
                raise StateConflict(
                    f"Reservation {reservation} changed owning run"
                )
            if current.status == "settled":
                if (
                    current.requests_used != used_requests
                    or current.bytes_used != used_bytes
                ):
                    raise StateConflict(
                        f"Reservation {reservation} was already settled differently"
                    )
                return current
            cursor.execute(
                """
                UPDATE fbref_control.budget_reservation
                SET status = 'settled', requests_used = %s, bytes_used = %s,
                    settled_at = clock_timestamp()
                WHERE reservation_id = %s AND status = 'reserved'
                RETURNING *
                """,
                (used_requests, used_bytes, reservation),
            )
            settled = _fetchone(cursor)
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET requests_reserved = requests_reserved - %s,
                    bytes_reserved = bytes_reserved - %s,
                    requests_used = requests_used + %s,
                    bytes_used = bytes_used + %s,
                    budget_exceeded = budget_exceeded
                        OR requests_used + %s > request_limit
                        OR bytes_used + %s > byte_limit,
                    updated_at = clock_timestamp()
                WHERE run_id = %s
                """,
                (
                    current.requests_reserved,
                    current.bytes_reserved,
                    used_requests,
                    used_bytes,
                    used_requests,
                    used_bytes,
                    current.run_id,
                ),
            )
            if settled is None:
                raise StateConflict(f"Reservation {reservation} lost settlement race")
            return _budget_from_row(settled)

    def reserve_clearance_session_tail(
        self,
        run_id: object,
        session_id: object,
        *,
        bytes_reserved: int,
        baseline_provider_bytes: int,
    ) -> dict:
        """Reserve a retry-stable zero-request allowance for one session tail.

        The run row serializes orphan detection with all later persistent
        settlement paths.  A process may never open a second paid session
        while another tail is still unresolved.
        """

        run = _uuid(run_id, "run_id")
        session = _uuid(session_id, "session_id")
        byte_count = _non_negative(bytes_reserved, "bytes_reserved")
        if byte_count == 0:
            raise ValueError("bytes_reserved must be positive")
        baseline = _non_negative(
            baseline_provider_bytes, "baseline_provider_bytes"
        )
        reservation = make_clearance_tail_reservation_id(session)
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT * FROM fbref_control.crawl_run
                WHERE run_id = %s FOR UPDATE
                """,
                (run,),
            )
            crawl_run = _fetchone(cursor)
            if crawl_run is None or crawl_run["status"] != "running":
                raise StateConflict(f"Run {run} is not running")

            cursor.execute(
                """
                SELECT session_id
                FROM fbref_control.clearance_session
                WHERE run_id = %s AND status = 'active'
                  AND session_id <> %s
                ORDER BY session_id
                LIMIT 1
                """,
                (run, session),
            )
            active_predecessor = _fetchone(cursor)
            if active_predecessor is not None:
                raise StateConflict(
                    "Another persistent clearance session is still active "
                    f"for run {run}"
                )

            # Discovery is safe under the already-held run lock: every writer
            # of a tail for this run takes that same lock first.
            cursor.execute(
                """
                SELECT session_id
                FROM fbref_control.clearance_session_tail_reservation
                WHERE run_id = %s AND status = 'reserved'
                  AND session_id <> %s
                ORDER BY session_id
                LIMIT 1
                """,
                (run, session),
            )
            orphan = _fetchone(cursor)
            if orphan is not None:
                raise StateConflict(
                    "Another persistent clearance tail is unresolved for run "
                    f"{run}"
                )

            cursor.execute(
                """
                SELECT * FROM fbref_control.budget_reservation
                WHERE reservation_id = %s FOR UPDATE
                """,
                (reservation,),
            )
            budget_row = _fetchone(cursor)
            cursor.execute(
                """
                SELECT run_id, status
                FROM fbref_control.clearance_session
                WHERE session_id = %s FOR UPDATE
                """,
                (session,),
            )
            clearance = _fetchone(cursor)
            cursor.execute(
                """
                SELECT *
                FROM fbref_control.clearance_session_tail_reservation
                WHERE session_id = %s FOR UPDATE
                """,
                (session,),
            )
            tail = _fetchone(cursor)
            clearance_run = (
                None
                if clearance is None or clearance["run_id"] is None
                else str(clearance["run_id"])
            )
            exact_terminal_retry = bool(
                clearance is not None
                and tail is not None
                and budget_row is not None
                and tail["status"] == "settled"
                and budget_row["status"] == "settled"
            )
            if (
                clearance is None
                or clearance_run != run
                or (
                    clearance["status"] != "active"
                    and not exact_terminal_retry
                )
            ):
                raise StateConflict(
                    f"Clearance session {session} is not active for run {run}"
                )

            if budget_row is None:
                projected_bytes = (
                    int(crawl_run["bytes_used"])
                    + int(crawl_run["bytes_reserved"])
                    + byte_count
                )
                if projected_bytes > int(crawl_run["byte_limit"]):
                    raise BudgetExceeded(
                        f"Run {run} budget cannot reserve {byte_count} tail bytes"
                    )
                cursor.execute(
                    """
                    INSERT INTO fbref_control.budget_reservation (
                        reservation_id, run_id, logical_refresh_id,
                        requests_reserved, bytes_reserved
                    ) VALUES (%s, %s, %s, 0, %s)
                    RETURNING *
                    """,
                    (reservation, run, session, byte_count),
                )
                budget_row = _fetchone(cursor)
                if budget_row is None:
                    raise ControlStoreError(
                        "Tail budget reservation insert returned no row"
                    )
                cursor.execute(
                    """
                    UPDATE fbref_control.crawl_run
                    SET bytes_reserved = bytes_reserved + %s,
                        updated_at = clock_timestamp()
                    WHERE run_id = %s
                    """,
                    (byte_count, run),
                )
                if cursor.rowcount != 1:
                    raise StateConflict(
                        f"Run {run} lost tail reservation update"
                    )
            else:
                installed = _budget_from_row(budget_row)
                if (
                    installed.run_id != run
                    or installed.logical_refresh_id != session
                    or installed.requests_reserved != 0
                    or installed.bytes_reserved != byte_count
                ):
                    raise StateConflict(
                        f"Session {session} has a different tail reservation"
                    )

            if tail is None:
                cursor.execute(
                    """
                    INSERT INTO
                        fbref_control.clearance_session_tail_reservation (
                        session_id, run_id, reservation_id,
                        baseline_provider_bytes, bytes_reserved
                    ) VALUES (%s, %s, %s, %s, %s)
                    RETURNING *
                    """,
                    (session, run, reservation, baseline, byte_count),
                )
                tail = _fetchone(cursor)
                if tail is None:
                    raise ControlStoreError(
                        "Tail reservation evidence insert returned no row"
                    )
            elif (
                str(tail["run_id"]) != run
                or str(tail["reservation_id"]) != reservation
                or int(tail["baseline_provider_bytes"]) != baseline
                or int(tail["bytes_reserved"]) != byte_count
            ):
                raise StateConflict(
                    f"Session {session} has different tail evidence"
                )
            return dict(tail)

    def create_registry_snapshot(
        self,
        *,
        fetched_at: datetime,
        successful: bool,
        run_id: Optional[object] = None,
        content_hash: Optional[str] = None,
        source: str = "fbref",
        metadata: Optional[Mapping[str, Any]] = None,
        snapshot_id: Optional[object] = None,
    ) -> str:
        """Record the immutable source response used for reconciliation."""
        snapshot = _uuid(snapshot_id or uuid.uuid4(), "snapshot_id")
        normalized_run = None if run_id is None else _uuid(run_id, "run_id")
        normalized_source = _text(source, "source")
        with self._transaction() as cursor:
            cursor.execute(
                """
                INSERT INTO fbref_control.registry_snapshot (
                    snapshot_id, run_id, source, content_hash, successful,
                    fetched_at, metadata
                ) VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (snapshot_id) DO NOTHING
                """,
                (
                    snapshot,
                    normalized_run,
                    normalized_source,
                    content_hash,
                    bool(successful),
                    fetched_at,
                    _json(metadata),
                ),
            )
            cursor.execute(
                """
                SELECT run_id, source, content_hash, successful, fetched_at,
                       metadata
                FROM fbref_control.registry_snapshot
                WHERE snapshot_id = %s
                """,
                (snapshot,),
            )
            row = _fetchone(cursor)
            if row is None:
                raise ControlStoreError("Registry snapshot insert returned no row")
            actual_run = None if row["run_id"] is None else str(row["run_id"])
            actual_metadata = row.get("metadata") or {}
            if isinstance(actual_metadata, str):
                actual_metadata = json.loads(actual_metadata)
            if (
                actual_run != normalized_run
                or row["source"] != normalized_source
                or row["content_hash"] != content_hash
                or bool(row["successful"]) != bool(successful)
                or row["fetched_at"] != fetched_at
                or dict(actual_metadata) != dict(metadata or {})
            ):
                if bool(row["successful"]):
                    raise StateConflict(
                        f"snapshot_id {snapshot} already has different evidence"
                    )
                # A failed snapshot is evidence about our parse, not about the
                # source. Freezing it would poison this (parser, page) pair
                # forever: the retry that fixes the parser could never record
                # its result, and the target would be stuck until the parser
                # version changed. Successful snapshots stay immutable.
                cursor.execute(
                    """
                    UPDATE fbref_control.registry_snapshot
                    SET run_id = %s, source = %s, content_hash = %s,
                        successful = %s, fetched_at = %s, metadata = %s::jsonb
                    WHERE snapshot_id = %s
                    """,
                    (
                        normalized_run,
                        normalized_source,
                        content_hash,
                        bool(successful),
                        fetched_at,
                        _json(metadata),
                        snapshot,
                    ),
                )
        return snapshot

    @staticmethod
    def _validated_competitions(
        entries: Iterable[CompetitionRegistryEntry],
    ) -> list[CompetitionRegistryEntry]:
        result = []
        ids = set()
        urls = set()
        for entry in entries:
            competition_id = _text(entry.competition_id, "competition_id")
            canonical_url = _text(entry.canonical_url, "canonical_url")
            gender = _text(entry.gender, "gender").lower()
            if gender not in {"male", "female", "unknown"}:
                raise ValueError(
                    f"Unsupported gender {entry.gender!r} for {competition_id}"
                )
            crawl_state = (
                None
                if entry.crawl_state is None
                else _text(entry.crawl_state, "crawl_state").lower()
            )
            if crawl_state not in {None, "active", "skipped", "quarantined"}:
                raise ValueError(
                    f"Unsupported crawl state {entry.crawl_state!r} "
                    f"for {competition_id}"
                )
            if competition_id in ids or canonical_url in urls:
                raise ValueError("Competition snapshot contains duplicate IDs or URLs")
            ids.add(competition_id)
            urls.add(canonical_url)
            result.append(
                CompetitionRegistryEntry(
                    competition_id=competition_id,
                    canonical_url=canonical_url,
                    name=_text(entry.name, "name"),
                    gender=gender,
                    classification=_text(entry.classification, "classification"),
                    calendar_type=(
                        None
                        if entry.calendar_type is None
                        else _text(entry.calendar_type, "calendar_type")
                    ),
                    crawl_state=crawl_state,
                    metadata=dict(entry.metadata),
                )
            )
        return result

    def reconcile_competitions(
        self,
        snapshot_id: object,
        entries: Iterable[CompetitionRegistryEntry],
        *,
        shrink_override_reason: Optional[object] = None,
    ) -> dict[str, int]:
        """Reconcile an accepted index snapshot without deleting history.

        Unknown-gender rows are durably stored as quarantined and then fail the
        caller, so operators can see and classify them without any downstream
        crawl. A drop of more than ten percent from the live registry fails
        closed unless an explicit, durable operator reason accompanies it.
        """
        snapshot = _uuid(snapshot_id, "snapshot_id")
        competitions = self._validated_competitions(entries)
        unknown_ids = sorted(
            entry.competition_id
            for entry in competitions
            if entry.gender == "unknown"
        )
        override_reason = (
            None
            if shrink_override_reason is None
            else _text(shrink_override_reason, "shrink_override_reason")
        )
        with self._registry_scope_transaction() as cursor:
            cursor.execute(
                """
                SELECT * FROM fbref_control.registry_snapshot
                WHERE snapshot_id = %s FOR UPDATE
                """,
                (snapshot,),
            )
            evidence = _fetchone(cursor)
            if evidence is None or not evidence["successful"]:
                raise StateConflict(
                    "Only a successful registry snapshot may be reconciled"
                )
            source = str(evidence["source"])
            fetched_at = evidence["fetched_at"]
            cursor.execute(
                """
                SELECT max(last_seen_at) AS latest
                FROM fbref_control.competition_registry
                WHERE source = %s
                """,
                (source,),
            )
            latest = _fetchone(cursor)
            if latest and latest["latest"] and latest["latest"] > fetched_at:
                raise StateConflict("Registry snapshots must reconcile chronologically")

            cursor.execute(
                """
                SELECT count(*) AS count
                FROM fbref_control.competition_registry
                WHERE source = %s AND lifecycle_state <> 'disappeared'
                """,
                (source,),
            )
            baseline_row = _fetchone(cursor) or {}
            baseline_count = int(baseline_row.get("count") or 0)
            severe_shrink = (
                baseline_count > 0
                and len(competitions) * 10 < baseline_count * 9
            )
            if severe_shrink and override_reason is None:
                raise StateConflict(
                    "Competition snapshot shrank by more than 10%: "
                    f"{baseline_count} -> {len(competitions)}"
                )
            if severe_shrink:
                cursor.execute(
                    """
                    INSERT INTO
                        fbref_control.registry_reconciliation_override (
                            snapshot_id, override_type, reason
                        ) VALUES (
                            %s, 'competition_snapshot_shrink', %s
                        )
                    ON CONFLICT (snapshot_id, override_type) DO NOTHING
                    """,
                    (snapshot, override_reason),
                )

            counts = {"active": 0, "skipped": 0, "quarantined": 0}
            seen_ids = []
            for entry in competitions:
                crawl_state = entry.crawl_state or {
                    "male": "active",
                    "female": "skipped",
                    "unknown": "quarantined",
                }[entry.gender]
                counts[crawl_state] += 1
                seen_ids.append(entry.competition_id)
                cursor.execute(
                    """
                    INSERT INTO fbref_control.competition_registry (
                        source, competition_id, canonical_url, name, gender,
                        classification, calendar_type, lifecycle_state,
                        crawl_state, present, consecutive_misses,
                        first_seen_at, last_seen_at, first_snapshot_id,
                        last_snapshot_id, metadata
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, 'present', %s,
                        true, 0, %s, %s, %s, %s, %s::jsonb
                    )
                    ON CONFLICT (source, competition_id) DO UPDATE SET
                        canonical_url = EXCLUDED.canonical_url,
                        name = EXCLUDED.name,
                        gender = EXCLUDED.gender,
                        classification = EXCLUDED.classification,
                        calendar_type = EXCLUDED.calendar_type,
                        lifecycle_state = 'present',
                        crawl_state = EXCLUDED.crawl_state,
                        present = true,
                        consecutive_misses = 0,
                        last_seen_at = EXCLUDED.last_seen_at,
                        last_snapshot_id = EXCLUDED.last_snapshot_id,
                        metadata = EXCLUDED.metadata
                    """,
                    (
                        source,
                        entry.competition_id,
                        entry.canonical_url,
                        entry.name,
                        entry.gender,
                        entry.classification,
                        entry.calendar_type,
                        crawl_state,
                        fetched_at,
                        fetched_at,
                        snapshot,
                        snapshot,
                        _json(entry.metadata),
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO fbref_control.snapshot_competition (
                        snapshot_id, source, competition_id
                    ) VALUES (%s, %s, %s)
                    ON CONFLICT DO NOTHING
                    """,
                    (snapshot, source, entry.competition_id),
                )

            cursor.execute(
                """
                UPDATE fbref_control.competition_registry
                SET consecutive_misses = consecutive_misses + 1,
                    lifecycle_state = CASE
                        WHEN consecutive_misses + 1 >= 2 THEN 'disappeared'
                        ELSE 'missing_once'
                    END,
                    present = consecutive_misses + 1 < 2,
                    last_snapshot_id = %s
                WHERE source = %s
                  AND last_snapshot_id <> %s
                  AND NOT (competition_id = ANY(%s::text[]))
                """,
                (snapshot, source, snapshot, seen_ids),
            )
            counts["missing"] = cursor.rowcount
            counts["snapshot_baseline"] = baseline_count
            counts["snapshot_shrink_overridden"] = int(severe_shrink)
            cursor.execute(
                f"""
                UPDATE fbref_control.page_frontier AS frontier
                SET state = CASE
                        WHEN competition.crawl_state <> 'active'
                         AND {_REDIRECT_HTTP_STATUS_SQL}
                        THEN 'quarantined'
                        WHEN competition.crawl_state <> 'active'
                         AND frontier.last_error_class IN
                             {_TERMINAL_QUARANTINE_CLASSES_SQL}
                        THEN 'quarantined'
                        WHEN competition.crawl_state <> 'active'
                         AND {_PENDING_INCOMPLETE_MATCH_REFETCH_SQL}
                        THEN 'retry'
                        WHEN competition.crawl_state <> 'active'
                         AND frontier.last_content_hash IS NOT NULL
                         AND frontier.last_fetched_at IS NOT NULL
                        THEN 'fetched'
                        ELSE 'queued'
                    END,
                    next_fetch_at = CASE
                        WHEN competition.crawl_state <> 'active'
                         AND ({_REDIRECT_HTTP_STATUS_SQL}
                         OR frontier.last_error_class IN
                             {_TERMINAL_QUARANTINE_CLASSES_SQL})
                        THEN NULL
                        WHEN competition.crawl_state <> 'active'
                         AND {_PENDING_INCOMPLETE_MATCH_REFETCH_SQL}
                        THEN frontier.next_fetch_at
                        WHEN competition.crawl_state <> 'active'
                         AND frontier.last_content_hash IS NOT NULL
                         AND frontier.last_fetched_at IS NOT NULL
                        THEN NULL
                        ELSE clock_timestamp()
                    END,
                    last_error_class = CASE
                        WHEN competition.crawl_state <> 'active'
                         AND {_REDIRECT_HTTP_STATUS_SQL}
                        THEN 'RedirectUnresolved'
                        WHEN frontier.state = 'quarantined' THEN NULL
                        ELSE frontier.last_error_class
                    END,
                    last_error_message = CASE
                        WHEN competition.crawl_state <> 'active'
                         AND {_REDIRECT_HTTP_STATUS_SQL}
                        THEN {_REDIRECT_PARK_MESSAGE_SQL}
                        WHEN frontier.state = 'quarantined' THEN NULL
                        ELSE frontier.last_error_message
                    END,
                    updated_at = clock_timestamp()
                FROM fbref_control.competition_registry AS competition
                WHERE competition.source = frontier.source
                  AND competition.competition_id =
                      frontier.source_ids ->> 'competition_id'
                  AND {_HISTORICAL_COMPETITION_SQL}
                  AND (
                    (
                      competition.crawl_state = 'active'
                      AND (
                        frontier.state = 'skipped'
                        OR (
                          frontier.state = 'quarantined'
                          AND frontier.last_error_class = 'ScopeQuarantined'
                        )
                      )
                    )
                    OR (
                      frontier.refresh_policy = 'historical_once'
                      AND frontier.state = 'skipped'
                    )
                  )
                """
            )
            counts["frontier_scope_reopened"] = cursor.rowcount
            cursor.execute(
                f"""
                UPDATE fbref_control.page_frontier AS frontier
                SET state = CASE
                        WHEN competition.gender IN ('female', 'unknown')
                        THEN 'quarantined'
                        ELSE 'skipped'
                    END,
                    next_fetch_at = CASE
                        WHEN competition.gender = 'male'
                         AND frontier.refresh_policy = 'historical_once'
                         AND frontier.state = 'retry'
                         AND frontier.last_error_class = 'IncompleteMatchPageError'
                         AND (frontier.last_http_status IS NULL
                              OR NOT {_REDIRECT_HTTP_STATUS_SQL})
                         AND {_PENDING_INCOMPLETE_MATCH_REFETCH_SQL}
                        THEN frontier.next_fetch_at
                        ELSE NULL
                    END,
                    retry_after = CASE
                        WHEN competition.gender = 'male'
                         AND frontier.refresh_policy = 'historical_once'
                         AND frontier.state = 'retry'
                         AND frontier.last_error_class = 'IncompleteMatchPageError'
                         AND (frontier.last_http_status IS NULL
                              OR NOT {_REDIRECT_HTTP_STATUS_SQL})
                         AND {_PENDING_INCOMPLETE_MATCH_REFETCH_SQL}
                        THEN frontier.retry_after
                        ELSE NULL
                    END,
                    last_error_class = CASE
                        WHEN competition.gender IN ('female', 'unknown')
                        THEN 'ScopeQuarantined'
                        ELSE frontier.last_error_class
                    END,
                    last_error_message = CASE
                        WHEN competition.gender = 'female'
                        THEN 'female_gender'
                        WHEN competition.gender = 'unknown'
                        THEN 'unknown_gender'
                        ELSE frontier.last_error_message
                    END,
                    updated_at = clock_timestamp()
                FROM fbref_control.competition_registry AS competition
                WHERE competition.source = frontier.source
                  AND competition.competition_id =
                      frontier.source_ids ->> 'competition_id'
                  AND (
                    competition.gender <> 'male'
                    OR competition.crawl_state <> 'active'
                    OR competition.lifecycle_state NOT IN (
                        'present', 'missing_once'
                    )
                    OR NOT competition.present
                  )
                  AND NOT (
                    frontier.refresh_policy = 'historical_once'
                    AND {_HISTORICAL_COMPETITION_SQL}
                  )
                  AND frontier.state <> 'leased'
                """
            )
            counts["frontier_scope_closed"] = cursor.rowcount
        if unknown_ids:
            raise StateConflict(
                "Competition snapshot durably quarantined unknown gender: "
                + ", ".join(unknown_ids)
            )
        return counts

    def eligible_competitions(self, *, source: str = "fbref") -> list[dict]:
        """Return only current male rows eligible to create downstream targets."""
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT * FROM fbref_control.competition_registry
                WHERE source = %s AND gender = 'male'
                  AND crawl_state = 'active'
                  AND lifecycle_state IN ('present', 'missing_once')
                  AND present
                ORDER BY competition_id
                """,
                (_text(source, "source"),),
            )
            return _fetchall(cursor)

    def eligible_historical_competitions(self, *, source: str = "fbref") -> list[dict]:
        """Allow source-proven discontinued adult competitions in historical discovery."""
        with self._transaction() as cursor:
            cursor.execute(
                f"""
                SELECT * FROM fbref_control.competition_registry AS competition
                WHERE source = %s AND {_HISTORICAL_COMPETITION_SQL}
                ORDER BY competition_id
                """,
                (_text(source, "source"),),
            )
            return _fetchall(cursor)

    def list_publication_scope(
        self, *, source: str = "fbref"
    ) -> list[dict]:
        """Export canonical and aliased season scope for Bronze/Silver gates."""

        with self._transaction() as cursor:
            cursor.execute(
                """
                WITH scope_token AS (
                    SELECT season.source, season.competition_id,
                           season.season_id AS canonical_season_id,
                           season.season_id AS source_season_id,
                           'canonical'::text AS scope_kind
                    FROM fbref_control.season_registry AS season
                    UNION ALL
                    SELECT alias.source, alias.competition_id,
                           alias.season_id AS canonical_season_id,
                           alias.alias AS source_season_id,
                           'alias'::text AS scope_kind
                    FROM fbref_control.season_alias AS alias
                    WHERE alias.alias <> alias.season_id
                )
                SELECT token.source,
                       token.competition_id AS source_competition_id,
                       token.source_season_id,
                       token.canonical_season_id,
                       token.scope_kind,
                       competition.name AS competition_name,
                       competition.gender,
                       competition.crawl_state AS competition_crawl_state,
                       competition.lifecycle_state
                           AS competition_lifecycle_state,
                       competition.present AS competition_present,
                       season.label AS season_label,
                       season.is_current AS season_is_current,
                       season.lifecycle_state AS season_lifecycle_state,
                       season.present AS season_present,
                       COALESCE(
                           season.metadata ->> 'direct_match_only' = 'true',
                           false
                       ) AS direct_match_only,
                       (
                           competition.gender = 'male'
                           AND competition.crawl_state = 'active'
                           AND competition.lifecycle_state IN (
                               'present', 'missing_once'
                           )
                           AND competition.present
                           AND season.lifecycle_state = 'present'
                           AND season.present
                       ) AS eligible_male
                FROM scope_token AS token
                JOIN fbref_control.competition_registry AS competition
                  ON competition.source = token.source
                 AND competition.competition_id = token.competition_id
                JOIN fbref_control.season_registry AS season
                  ON season.source = token.source
                 AND season.competition_id = token.competition_id
                 AND season.season_id = token.canonical_season_id
                WHERE token.source = %s
                ORDER BY token.competition_id, token.source_season_id,
                         token.scope_kind
                """,
                (_text(source, "source"),),
            )
            return _fetchall(cursor)

    @staticmethod
    def _validated_seasons(
        competition_id: str,
        entries: Iterable[SeasonRegistryEntry],
    ) -> list[SeasonRegistryEntry]:
        result = []
        ids = set()
        urls = set()
        for entry in entries:
            entry_competition = _text(entry.competition_id, "competition_id")
            if entry_competition != competition_id:
                raise ValueError("Season belongs to a different competition")
            season_id = _text(entry.season_id, "season_id")
            canonical_url = _text(entry.canonical_url, "canonical_url")
            if season_id in ids or canonical_url in urls:
                raise ValueError("Season snapshot contains duplicate IDs or URLs")
            ids.add(season_id)
            urls.add(canonical_url)
            result.append(
                SeasonRegistryEntry(
                    competition_id=competition_id,
                    season_id=season_id,
                    canonical_url=canonical_url,
                    label=(
                        None if entry.label is None else _text(entry.label, "label")
                    ),
                    is_current=bool(entry.is_current),
                    metadata=dict(entry.metadata),
                )
            )
        current_ids = [entry.season_id for entry in result if entry.is_current]
        if len(current_ids) > 1:
            raise ValueError(
                "Season snapshot contains more than one current season: "
                + ", ".join(sorted(current_ids))
            )
        return result

    def reconcile_seasons(
        self,
        snapshot_id: object,
        competition_id: object,
        entries: Iterable[SeasonRegistryEntry],
    ) -> dict[str, int]:
        """Reconcile source-native seasons for one eligible male competition."""
        snapshot = _uuid(snapshot_id, "snapshot_id")
        competition = _text(competition_id, "competition_id")
        seasons = self._validated_seasons(competition, entries)
        with self._registry_scope_transaction() as cursor:
            cursor.execute(
                """
                SELECT * FROM fbref_control.registry_snapshot
                WHERE snapshot_id = %s FOR UPDATE
                """,
                (snapshot,),
            )
            evidence = _fetchone(cursor)
            if evidence is None or not evidence["successful"]:
                raise StateConflict(
                    "Only a successful registry snapshot may be reconciled"
                )
            source = str(evidence["source"])
            fetched_at = evidence["fetched_at"]
            cursor.execute(
                """
                SELECT crawl_state, lifecycle_state, present
                FROM fbref_control.competition_registry
                WHERE source = %s AND competition_id = %s
                FOR UPDATE
                """,
                (source, competition),
            )
            parent = _fetchone(cursor)
            if (
                parent is None
                or parent["crawl_state"] != "active"
                or parent["lifecycle_state"] not in {
                    "present",
                    "missing_once",
                }
                or not parent["present"]
            ):
                raise StateConflict(
                    f"Competition {competition} is not eligible for season targets"
                )
            cursor.execute(
                """
                SELECT max(last_seen_at) AS latest
                FROM fbref_control.season_registry
                WHERE source = %s AND competition_id = %s
                """,
                (source, competition),
            )
            latest = _fetchone(cursor)
            if latest and latest["latest"] and latest["latest"] > fetched_at:
                raise StateConflict("Season snapshots must reconcile chronologically")

            seen_ids = []
            current_count = 0
            incoming_current = next(
                (entry.season_id for entry in seasons if entry.is_current),
                None,
            )
            if incoming_current is not None:
                # Avoid a transient violation of the v8 partial unique index
                # while the newly published current season is upserted.
                cursor.execute(
                    """
                    UPDATE fbref_control.season_registry
                    SET is_current = false
                    WHERE source = %s AND competition_id = %s
                      AND is_current AND season_id <> %s
                    """,
                    (source, competition, incoming_current),
                )
            if seasons:
                # A season rollover hands one URL to another edition: FBref
                # publishes the running season on the bare competition URL and
                # moves the outgoing season onto its dated URL.  UNIQUE
                # (source, canonical_url) is not an upsert arbiter here, so
                # release every incoming URL still held by a different season
                # of this competition before the loop below claims it.  The
                # release deliberately stops at the competition even though the
                # constraint is global: only the sweep below can retire a parked
                # row, it is scoped to this competition too, and a parked URL is
                # not inert -- canonicalisation drops the fragment, so a row
                # left published on a sentinel would be seeded straight back
                # onto the live URL.  A cross-competition handover therefore
                # still fails loudly instead of corrupting another registry.  The
                # outgoing season is normally republished in the same snapshot
                # with its dated URL; anything left on the sentinel is swept to
                # not-present below and is therefore never seeded again.  The
                # sentinel carries the parked season's own id, so it stays
                # unique no matter how often one URL changes hands: two seasons
                # of one competition can never share a base URL to begin with.
                cursor.execute(
                    """
                    UPDATE fbref_control.season_registry AS season
                    SET canonical_url = season.canonical_url || '#superseded:'
                        || season.competition_id || ':' || season.season_id
                    FROM unnest(%s::text[], %s::text[])
                        AS incoming(season_id, canonical_url)
                    WHERE season.source = %s AND season.competition_id = %s
                      AND season.canonical_url = incoming.canonical_url
                      AND season.season_id <> incoming.season_id
                    """,
                    (
                        [entry.season_id for entry in seasons],
                        [entry.canonical_url for entry in seasons],
                        source,
                        competition,
                    ),
                )
            for entry in seasons:
                seen_ids.append(entry.season_id)
                current_count += int(entry.is_current)
                cursor.execute(
                    """
                    INSERT INTO fbref_control.season_registry (
                        source, competition_id, season_id, canonical_url,
                        label, is_current, lifecycle_state, present,
                        consecutive_misses, first_seen_at, last_seen_at,
                        first_snapshot_id, last_snapshot_id, metadata
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, 'present', true, 0,
                        %s, %s, %s, %s, %s::jsonb
                    )
                    ON CONFLICT (source, competition_id, season_id)
                    DO UPDATE SET
                        canonical_url = EXCLUDED.canonical_url,
                        label = EXCLUDED.label,
                        is_current = EXCLUDED.is_current,
                        lifecycle_state = 'present',
                        present = true,
                        consecutive_misses = 0,
                        last_seen_at = EXCLUDED.last_seen_at,
                        last_snapshot_id = EXCLUDED.last_snapshot_id,
                        metadata = EXCLUDED.metadata
                    """,
                    (
                        source,
                        competition,
                        entry.season_id,
                        entry.canonical_url,
                        entry.label,
                        entry.is_current,
                        fetched_at,
                        fetched_at,
                        snapshot,
                        snapshot,
                        _json(entry.metadata),
                    ),
                )
                cursor.execute(
                    """
                    INSERT INTO fbref_control.snapshot_season (
                        snapshot_id, source, competition_id, season_id
                    ) VALUES (%s, %s, %s, %s)
                    ON CONFLICT DO NOTHING
                    """,
                    (snapshot, source, competition, entry.season_id),
                )

            cursor.execute(
                """
                UPDATE fbref_control.season_registry
                SET consecutive_misses = consecutive_misses + 1,
                    lifecycle_state = CASE
                        WHEN consecutive_misses + 1 >= 2 THEN 'disappeared'
                        ELSE 'missing_once'
                    END,
                    present = false,
                    is_current = false,
                    last_snapshot_id = %s
                WHERE source = %s AND competition_id = %s
                  AND last_snapshot_id <> %s
                  AND NOT (season_id = ANY(%s::text[]))
                """,
                (snapshot, source, competition, snapshot, seen_ids),
            )
            missing_count = cursor.rowcount
            cursor.execute(
                """
                UPDATE fbref_control.page_frontier AS frontier
                SET state = 'queued', next_fetch_at = clock_timestamp(),
                    updated_at = clock_timestamp()
                FROM fbref_control.season_registry AS season
                WHERE season.source = frontier.source
                  AND season.competition_id =
                      frontier.source_ids ->> 'competition_id'
                  AND season.season_id =
                      frontier.source_ids ->> 'season_id'
                  AND season.lifecycle_state = 'present'
                  AND season.present AND season.is_current
                  AND frontier.state = 'skipped'
                  AND frontier.refresh_policy <> 'historical_once'
                """
            )
            reopened_count = cursor.rowcount
            cursor.execute(
                """
                UPDATE fbref_control.page_frontier AS frontier
                SET state = 'skipped', next_fetch_at = NULL,
                    retry_after = NULL, updated_at = clock_timestamp()
                FROM fbref_control.season_registry AS season
                WHERE season.source = frontier.source
                  AND season.competition_id =
                      frontier.source_ids ->> 'competition_id'
                  AND season.season_id =
                      frontier.source_ids ->> 'season_id'
                  AND (
                    season.lifecycle_state <> 'present'
                    OR NOT season.present
                    OR (
                      NOT season.is_current
                      AND frontier.refresh_policy <> 'historical_once'
                    )
                  )
                  AND frontier.state <> 'leased'
                """
            )
            return {
                "present": len(seasons),
                "current": current_count,
                "missing": missing_count,
                "frontier_scope_reopened": reopened_count,
                "frontier_scope_closed": cursor.rowcount,
            }

    def upsert_season_alias(
        self,
        alias: SeasonAlias,
        *,
        snapshot_id: Optional[object] = None,
    ) -> None:
        """Map one durable source/legacy token to a canonical season."""
        source = _text(alias.source, "source")
        competition = _text(alias.competition_id, "competition_id")
        alias_value = _text(alias.alias, "alias")
        season = _text(alias.season_id, "season_id")
        alias_kind = _text(alias.alias_kind, "alias_kind").lower()
        if alias_kind not in _SEASON_ALIAS_KINDS:
            raise ValueError(f"Unsupported season alias kind: {alias_kind}")
        snapshot = (
            None
            if snapshot_id is None
            else _uuid(snapshot_id, "snapshot_id")
        )
        with self._registry_scope_transaction() as cursor:
            cursor.execute(
                """
                INSERT INTO fbref_control.season_alias (
                    source, competition_id, alias, season_id, alias_kind,
                    first_snapshot_id, last_snapshot_id, metadata
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s::jsonb
                )
                ON CONFLICT (source, competition_id, alias) DO UPDATE SET
                    season_id = EXCLUDED.season_id,
                    alias_kind = EXCLUDED.alias_kind,
                    last_snapshot_id = COALESCE(
                        EXCLUDED.last_snapshot_id,
                        fbref_control.season_alias.last_snapshot_id
                    ),
                    metadata = EXCLUDED.metadata,
                    last_seen_at = clock_timestamp()
                -- A display label is a shop window, not an identity: FBref
                -- reuses one label across editions, so a season rollover
                -- legitimately hands it to the incoming season.  Rebinding a
                -- label is therefore allowed -- refusing it would abort the
                -- parse of the whole competition.  Every other kind stays
                -- fail-closed: a 'source' token is the season's own id, and
                -- letting a label steal it would silently re-scope the targets
                -- of the season that owns it.
                WHERE fbref_control.season_alias.season_id = EXCLUDED.season_id
                   OR fbref_control.season_alias.alias_kind = 'label'
                RETURNING season_id
                """,
                (
                    source,
                    competition,
                    alias_value,
                    season,
                    alias_kind,
                    snapshot,
                    snapshot,
                    _json(alias.metadata),
                ),
            )
            row = _fetchone(cursor)
            if row is None or str(row["season_id"]) != season:
                raise StateConflict(
                    f"Season alias {competition}/{alias_value} is already "
                    "mapped to a different season"
                )

    def resolve_season_alias(
        self,
        competition_id: object,
        alias: object,
        *,
        source: str = "fbref",
    ) -> Optional[dict]:
        """Resolve an alias only through a currently published male registry."""
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT mapped.source, mapped.competition_id, mapped.alias,
                       mapped.alias_kind, mapped.season_id,
                       season.canonical_url, season.label, season.is_current,
                       mapped.metadata
                FROM fbref_control.season_alias AS mapped
                JOIN fbref_control.season_registry AS season
                  ON season.source = mapped.source
                 AND season.competition_id = mapped.competition_id
                 AND season.season_id = mapped.season_id
                JOIN fbref_control.competition_registry AS competition
                  ON competition.source = season.source
                 AND competition.competition_id = season.competition_id
                WHERE mapped.source = %s AND mapped.competition_id = %s
                  AND mapped.alias = %s
                  AND season.present
                  AND season.lifecycle_state = 'present'
                  AND competition.gender = 'male'
                  AND competition.crawl_state = 'active'
                  AND competition.present
                  AND competition.lifecycle_state IN (
                      'present', 'missing_once'
                  )
                """,
                (
                    _text(source, "source"),
                    _text(competition_id, "competition_id"),
                    _text(alias, "alias"),
                ),
            )
            return _fetchone(cursor)

    def list_seasons(
        self,
        *,
        current: Optional[bool] = None,
        source: str = "fbref",
        limit: int = 25,
        after: Optional[tuple[str, str]] = None,
    ) -> list[dict]:
        """Page source-native seasons for eligible, currently published males."""
        normalized_limit = int(limit)
        if not 1 <= normalized_limit <= 25:
            raise ValueError("limit must be between 1 and 25")
        if after is None:
            after_competition = None
            after_season = None
        else:
            if len(after) != 2:
                raise ValueError("after must be (competition_id, season_id)")
            after_competition = _text(after[0], "after competition_id")
            after_season = _text(after[1], "after season_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT season.source, season.competition_id, season.season_id,
                       season.canonical_url, season.label, season.is_current,
                       season.metadata, competition.name AS competition_name,
                       competition.classification,
                       competition.calendar_type,
                       competition.canonical_url AS competition_url
                FROM fbref_control.season_registry AS season
                JOIN fbref_control.competition_registry AS competition
                  ON competition.source = season.source
                 AND competition.competition_id = season.competition_id
                WHERE season.source = %s
                  AND season.lifecycle_state = 'present' AND season.present
                  AND competition.gender = 'male'
                  AND competition.crawl_state = 'active'
                  AND competition.lifecycle_state IN (
                      'present', 'missing_once'
                  )
                  AND competition.present
                  AND (%s::boolean IS NULL OR season.is_current = %s)
                  AND (
                      %s::text IS NULL
                      OR (season.competition_id, season.season_id)
                         > (%s, %s)
                  )
                ORDER BY season.competition_id, season.season_id
                LIMIT %s
                """,
                (
                    _text(source, "source"),
                    current,
                    current,
                    after_competition,
                    after_competition,
                    after_season,
                    normalized_limit,
                ),
            )
            return _fetchall(cursor)

    def latest_schedule_recovery_index(self) -> Optional[dict]:
        """Latest successful index fetch, including not-yet-parsed raw."""
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT attempt.logical_refresh_id, attempt.content_hash
                FROM fbref_control.fetch_attempt attempt
                JOIN fbref_control.page_frontier frontier USING (target_id)
                WHERE frontier.source = 'fbref'
                  AND frontier.page_kind = 'competition_index'
                  AND attempt.status = 'succeeded'
                  AND attempt.raw_manifest_key IS NOT NULL
                  AND attempt.content_hash IS NOT NULL
                ORDER BY attempt.finished_at DESC, attempt.attempt_id DESC
                LIMIT 1
                """
            )
            return _fetchone(cursor)

    def list_schedule_recovery_quarantine(
        self, *, after_target_id: Optional[str] = None, limit: int = 25,
    ) -> list[dict]:
        """Inventory each parked discovery target; retain unresolved reasons."""
        if not 1 <= int(limit) <= 25:
            raise ValueError("limit must be between 1 and 25")
        from scrapers.fbref.daily_report import EXCLUDED_IDS, NON_ADULT

        adult_pattern = NON_ADULT.pattern.replace(r"\b", r"\y")
        with self._transaction() as cursor:
            cursor.execute(
                f"""
                SELECT frontier.*, EXISTS (
                    SELECT 1 FROM fbref_control.season_registry season
                    JOIN fbref_control.competition_registry competition
                      ON competition.source = season.source
                     AND competition.competition_id = season.competition_id
                    WHERE season.source = frontier.source
                      AND season.competition_id = frontier.source_ids ->> 'competition_id'
                      AND season.season_id = frontier.source_ids ->> 'season_id'
                      AND season.present AND season.lifecycle_state = 'present'
                      AND NOT season.is_current
                      AND strpos(season.canonical_url, '#superseded:') = 0
                      AND competition.competition_id <> ALL(%s)
                      AND concat_ws(' ', competition.name, competition.classification,
                          competition.metadata ->> 'source_section') !~* %s
                      AND {_HISTORICAL_COMPETITION_SQL}
                ) AS historical_eligible
                FROM fbref_control.page_frontier frontier
                WHERE frontier.source = 'fbref' AND frontier.state = 'quarantined'
                  AND frontier.page_kind IN ('season', 'season_stats', 'schedule')
                  AND (%s::text IS NULL OR frontier.target_id > %s)
                ORDER BY frontier.target_id LIMIT %s
                """,
                (sorted(EXCLUDED_IDS), adult_pattern, after_target_id, after_target_id, int(limit)),
            )
            return _fetchall(cursor)

    def list_schedule_recovery_seasons(
        self, *, limit: int = 25,
        after: Optional[tuple[int, str, str]] = None,
    ) -> list[dict]:
        """Page the adult male denominator newest first, regardless of root completion.

        Negative edition year makes the cursor ascend while recent seasons
        (including the last ten) precede older ones. Unknown IDs follow dates.
        This read-only inventory never requeues a root or clears quarantine.
        """
        normalized_limit = int(limit)
        if not 1 <= normalized_limit <= 25:
            raise ValueError("limit must be between 1 and 25")
        if after is not None and len(after) != 3:
            raise ValueError("after must be (sort_year, competition_id, season_id)")
        year, competition, season = (None, None, None) if after is None else (
            int(after[0]), _text(after[1], "competition_id"),
            _text(after[2], "season_id"),
        )
        from scrapers.fbref.daily_report import EXCLUDED_IDS, NON_ADULT

        adult_pattern = NON_ADULT.pattern.replace(r"\b", r"\y")
        with self._transaction() as cursor:
            cursor.execute(
                f"""
                SELECT season.*, edition.sort_year,
                       root.target_id AS root_target_id,
                       root.state AS root_state,
                       root.last_error_class AS root_error_class,
                       root.last_error_message AS root_error_message,
                       root.last_http_status AS root_http_status,
                       raw.logical_refresh_id, raw.content_hash,
                       schedule.target_id AS schedule_target_id,
                       schedule.canonical_url AS schedule_canonical_url,
                       schedule.state AS schedule_state,
                       schedule.last_error_class AS schedule_error_class,
                       schedule.last_error_message AS schedule_error_message,
                       schedule.last_http_status AS schedule_http_status,
                       EXISTS (
                         SELECT 1 FROM fbref_control.observation_processing observed
                         WHERE observed.logical_refresh_id =
                               schedule_raw.logical_refresh_id
                           AND observed.status = 'succeeded'
                           AND observed.generic_status = 'succeeded'
                           AND observed.typed_status IN ('succeeded', 'skipped')
                           AND observed.stateful_status = 'succeeded'
                           AND observed.validation_status = 'succeeded'
                       ) AS schedule_processed
                FROM fbref_control.season_registry season
                JOIN fbref_control.competition_registry competition
                  ON competition.source = season.source
                 AND competition.competition_id = season.competition_id
                CROSS JOIN LATERAL (
                  SELECT -COALESCE(substring(season.season_id FROM
                    '([0-9]{{4}})$')::integer, 0) AS sort_year
                ) edition
                LEFT JOIN fbref_control.page_frontier root
                  ON root.source = season.source AND root.page_kind = 'season'
                 AND root.source_ids ->> 'competition_id' = season.competition_id
                 AND root.source_ids ->> 'season_id' = season.season_id
                LEFT JOIN LATERAL (
                  SELECT attempt.logical_refresh_id, attempt.content_hash
                  FROM fbref_control.fetch_attempt attempt
                  WHERE attempt.target_id = root.target_id
                    AND attempt.status = 'succeeded'
                    AND attempt.raw_manifest_key IS NOT NULL
                    AND attempt.content_hash IS NOT NULL
                  ORDER BY attempt.finished_at DESC, attempt.attempt_id DESC
                  LIMIT 1
                ) raw ON true
                LEFT JOIN fbref_control.page_frontier schedule
                  ON schedule.source = season.source AND schedule.page_kind = 'schedule'
                 AND schedule.source_ids ->> 'competition_id' = season.competition_id
                 AND schedule.source_ids ->> 'season_id' = season.season_id
                LEFT JOIN LATERAL (
                  SELECT attempt.logical_refresh_id
                  FROM fbref_control.fetch_attempt attempt
                  WHERE attempt.target_id = schedule.target_id
                    AND attempt.status = 'succeeded'
                    AND attempt.content_hash = schedule.last_content_hash
                  ORDER BY attempt.finished_at DESC, attempt.attempt_id DESC
                  LIMIT 1
                ) schedule_raw ON true
                WHERE season.source = 'fbref'
                  AND season.lifecycle_state = 'present' AND season.present
                  AND strpos(season.canonical_url, '#superseded:') = 0
                  AND competition.competition_id <> ALL(%s)
                  AND concat_ws(' ', competition.name, competition.classification,
                      competition.metadata ->> 'source_section') !~* %s
                  AND {_HISTORICAL_COMPETITION_SQL}
                  AND (competition.crawl_state = 'active' OR NOT season.is_current)
                  AND (%s::integer IS NULL OR
                    (edition.sort_year, season.competition_id, season.season_id)
                      > (%s, %s, %s))
                ORDER BY edition.sort_year, season.competition_id, season.season_id
                LIMIT %s
                """,
                (sorted(EXCLUDED_IDS), adult_pattern, year, year, competition, season, normalized_limit),
            )
            return _fetchall(cursor)

    def park_redirected_targets(self, target_ids: Sequence[object]) -> int:
        """Park targets whose last answer was a permanent redirect.

        Requeueing the same URL would pay for the same 301/308 again.  The
        dedicated class keeps the target out of backfill selection, claims, and
        scope reconciliation, which reopens only ``ScopeQuarantined``.  The
        update is fenced to the current HTTP status; parser and contract
        quarantines stay untouched.  Reopening is the redirect registry's job
        (#1933), not this method's.
        """
        targets = sorted({_text(item, "target_id") for item in target_ids})
        if not targets:
            return 0
        with self._transaction() as cursor:
            cursor.execute(
                f"""
                UPDATE fbref_control.page_frontier
                SET state = 'quarantined', next_fetch_at = NULL,
                    retry_after = NULL,
                    last_error_class = 'RedirectUnresolved',
                    last_error_message = {_REDIRECT_PARK_MESSAGE_SQL},
                    updated_at = clock_timestamp()
                WHERE target_id = ANY(%s)
                  AND {_REDIRECT_HTTP_STATUS_SQL}
                  AND (
                    -- A fetched target cannot carry a 301/308 of its own
                    -- fetch: only a restored state can (#1949).
                    state IN ('queued', 'retry', 'fetched')
                    OR (state = 'quarantined'
                        AND last_error_class = 'ScopeQuarantined')
                  )
                RETURNING target_id
                """,
                (targets,),
            )
            return len(_fetchall(cursor))

    def list_backfill_seasons(
        self,
        *,
        source: str = "fbref",
        limit: int = 25,
    ) -> list[dict]:
        """Return a bounded auto-resume cohort of non-current seasons.

        A completed ``historical_once`` target is deliberately absent from
        subsequent runs, while missing, queued, due-retry, and formerly
        current season targets remain eligible.  Scope quarantines created
        only because a season was non-current are recoverable by backfill;
        parser and contract quarantines remain terminal.  Newer editions sort
        ahead of older ones across competitions.  This keeps the selection
        bounded in PostgreSQL and removes the operator-managed registry cursor
        which previously requeued the first page on every DAG run.
        """

        normalized_limit = int(limit)
        if not 1 <= normalized_limit <= 25:
            raise ValueError("limit must be between 1 and 25")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT season.source, season.competition_id, season.season_id,
                       season.canonical_url, season.label, season.is_current,
                       season.metadata, competition.name AS competition_name,
                       competition.classification,
                       competition.calendar_type,
                       competition.canonical_url AS competition_url
                FROM fbref_control.season_registry AS season
                JOIN fbref_control.competition_registry AS competition
                  ON competition.source = season.source
                 AND competition.competition_id = season.competition_id
                LEFT JOIN fbref_control.page_frontier AS frontier
                  ON frontier.source = season.source
                 AND frontier.page_kind = 'season'
                 AND frontier.source_ids ->> 'competition_id' =
                     season.competition_id
                 AND frontier.source_ids ->> 'season_id' = season.season_id
                WHERE season.source = %s
                  AND season.lifecycle_state = 'present' AND season.present
                  AND NOT season.is_current
                  AND season.metadata ->> 'direct_match_only'
                      IS DISTINCT FROM 'true'
                  -- A season whose URL was handed to another edition is parked
                  -- on a sentinel.  Never mint a target from one: canonical
                  -- URLs drop the fragment, so the cohort would fetch the live
                  -- page of whichever edition owns it now.
                  AND strpos(season.canonical_url, '#superseded:') = 0
                  AND competition.gender = 'male'
                  AND competition.crawl_state = 'active'
                  AND competition.lifecycle_state IN (
                      'present', 'missing_once'
                  )
                  AND competition.present
                  AND (
                      frontier.target_id IS NULL
                      OR (
                          frontier.state IN ('queued', 'retry', 'fetched')
                          AND (
                              frontier.state <> 'retry'
                              OR frontier.retry_after IS NULL
                              OR frontier.retry_after <= clock_timestamp()
                          )
                          AND NOT (
                              frontier.refresh_policy = 'historical_once'
                              AND frontier.state = 'fetched'
                              AND frontier.next_fetch_at IS NULL
                          )
                      )
                      OR (
                          frontier.state = 'quarantined'
                          AND frontier.last_error_class = 'ScopeQuarantined'
                          AND frontier.last_error_message = 'noncurrent_season'
                      )
                  )
                ORDER BY
                    substring(
                        season.season_id FROM '([0-9]{4})$'
                    )::integer DESC NULLS LAST,
                    season.season_id DESC,
                    season.competition_id
                LIMIT %s
                """,
                (_text(source, "source"), normalized_limit),
            )
            return _fetchall(cursor)

    @staticmethod
    def _dated_rollover_subpage_url(
        holder_url: str,
        outgoing_season_url: str,
        current_season_url: str,
    ) -> Optional[str]:
        """Read an outgoing subpage's dated address off two registry rows.

        ``season_registry`` addresses seasons, not the schedule/standings/stats
        subpages of a season, so a handed-over subpage has no registry row to
        copy.  Its address is not invented either: it is derived from the two
        neighbouring rows of the same competition, the way the manual rollover
        unblockers do it.  The current season sits on the bare URL and spells
        the competition slug; the outgoing season sits on the dated URL and
        spells that same slug behind the segment and slug prefix FBref stamps
        on every page of that edition (the prefix is not the season id --
        tournament editions label themselves by the year they finish).  The
        subpage keeps its own route and slug and moves under that proven
        segment and prefix.  Any shape that is not the observed one -- a holder
        that is already dated, a current season that is not on a bare URL, a
        slug pair that does not share its tail on a segment boundary, a
        different origin -- yields nothing, so the caller fails closed instead
        of pointing a target at a guessed page.
        """
        holder = urlsplit(holder_url)
        outgoing = urlsplit(outgoing_season_url)
        current = urlsplit(current_season_url)
        addresses = (holder, outgoing, current)
        if len({(item.scheme, item.netloc) for item in addresses}) != 1:
            return None
        holder_parts = [part for part in holder.path.split("/") if part]
        outgoing_parts = [part for part in outgoing.path.split("/") if part]
        current_parts = [part for part in current.path.split("/") if part]
        # /en/comps/<id>/<route>/<slug>, /en/comps/<id>/<season>/<dated slug>
        # and /en/comps/<id>/<slug> respectively.
        if (
            len(holder_parts) != 5
            or len(outgoing_parts) != 5
            or len(current_parts) != 4
        ):
            return None
        scope = holder_parts[:3]
        if (
            scope[:2] != ["en", "comps"]
            or outgoing_parts[:3] != scope
            or current_parts[:3] != scope
        ):
            return None
        season_segment = outgoing_parts[3]
        if holder_parts[3] == season_segment:
            return None
        bare_slug = current_parts[3]
        dated_slug = outgoing_parts[4]
        if not dated_slug.endswith(bare_slug):
            return None
        prefix = dated_slug[: -len(bare_slug)]
        if not prefix.endswith("-"):
            return None
        segments = [
            *scope, season_segment, holder_parts[3], prefix + holder_parts[4]
        ]
        return urlunsplit(
            (holder.scheme, holder.netloc, "/" + "/".join(segments), "", "")
        )

    @classmethod
    def _release_rolled_over_season_url(
        cls,
        cursor: Any,
        row: Mapping[str, Any],
        canonical_url: str,
    ) -> bool:
        """Move an outgoing season's page onto the address it moved to.

        A season rollover republishes the bare competition URL under the new
        edition, so the outgoing season no longer owns it -- neither for its
        overview nor for the schedule/standings/stats pages that hang off the
        same bare address.  ``reconcile_seasons`` runs before discovery seeds
        the frontier, so the registry already holds the dated URL the outgoing
        season moved to: install exactly that for the overview, and for a
        subpage the address derived from that row and the current season's row.
        Anything else -- a stale claim on a URL the registry still assigns to
        its current holder, a leased identity, a registry row that is itself
        parked or no longer published, a competition with no current season to
        prove the shape, or a destination another target already owns --
        releases nothing and leaves the caller to fail closed.  The move points
        the target at a different resource, so the conditional-request
        validators of the URL it is leaving must go with it: a stale
        ``If-None-Match`` would answer 304 for a page that was never fetched.
        ``last_content_hash`` deliberately stays: it fences the observation
        already in flight for this target.
        """
        if str(row["state"]) == "leased":
            return False
        page_kind = str(row["page_kind"])
        if page_kind not in _ROLLOVER_RELEASABLE_PAGE_KINDS:
            return False
        cursor.execute(
            """
            SELECT season.canonical_url AS outgoing_url,
                   current_season.canonical_url AS current_url
            FROM fbref_control.page_frontier AS outgoing
            JOIN fbref_control.season_registry AS season
              ON season.source = outgoing.source
             AND season.competition_id =
                 outgoing.source_ids ->> 'competition_id'
             AND season.season_id = outgoing.source_ids ->> 'season_id'
            LEFT JOIN fbref_control.season_registry AS current_season
              ON current_season.source = outgoing.source
             AND current_season.competition_id =
                 outgoing.source_ids ->> 'competition_id'
             AND current_season.is_current
             AND current_season.present
             AND strpos(current_season.canonical_url, '#superseded:') = 0
            WHERE outgoing.target_id = %s
              AND season.present AND season.lifecycle_state = 'present'
              AND season.metadata ->> 'direct_match_only'
                  IS DISTINCT FROM 'true'
              AND strpos(season.canonical_url, '#superseded:') = 0
              AND season.canonical_url <> outgoing.canonical_url
              AND season.canonical_url <> %s
            """,
            (row["target_id"], canonical_url),
        )
        registry = _fetchone(cursor)
        if registry is None:
            return False
        if page_kind == "season":
            destination = str(registry["outgoing_url"])
        elif registry["current_url"] is None:
            return False
        else:
            destination = cls._dated_rollover_subpage_url(
                str(row["canonical_url"]),
                str(registry["outgoing_url"]),
                str(registry["current_url"]),
            )
        if not destination:
            return False
        cursor.execute(
            """
            UPDATE fbref_control.page_frontier AS outgoing
            SET canonical_url = %s,
                last_etag = NULL,
                last_modified = NULL,
                updated_at = clock_timestamp()
            WHERE outgoing.target_id = %s
              AND outgoing.canonical_url = %s
              AND NOT EXISTS (
                  SELECT 1 FROM fbref_control.page_frontier AS holder
                  WHERE holder.canonical_url = %s
              )
            """,
            (destination, row["target_id"], row["canonical_url"], destination),
        )
        return cursor.rowcount == 1

    def upsert_frontier_target(
        self,
        target: FrontierTarget,
        *,
        _cursor: Any = None,
    ) -> None:
        """Create/update one canonical identity before any network request."""
        target_id = _text(target.target_id, "target_id")
        canonical_url = _text(target.canonical_url, "canonical_url")
        if urlsplit(canonical_url).scheme not in {"http", "https"}:
            raise ValueError("canonical_url must be absolute HTTP(S)")
        with self._transaction(_cursor) as cursor:
            cursor.execute(
                """
                SELECT target_id, source, page_kind, canonical_url,
                       source_ids, state
                FROM fbref_control.page_frontier
                WHERE target_id = %s OR canonical_url = %s
                ORDER BY target_id, canonical_url
                FOR UPDATE
                """,
                (target_id, canonical_url),
            )
            rows = _fetchall(cursor)
            for row in rows:
                if row["target_id"] != target_id:
                    # A rollover handover is tried first, whatever the holder's
                    # state: a season that is out of scope for the current
                    # crawl is quarantined, not deleted, and parking it on a
                    # sentinel would leave it on a fetchable address it no
                    # longer owns (canonicalisation drops the fragment).  Only
                    # an identity the registry cannot place -- the pre-#949
                    # mis-mints -- falls through to the sentinel below.
                    if self._release_rolled_over_season_url(
                        cursor, row, canonical_url
                    ):
                        continue
                    if str(row["state"]) in {"skipped", "quarantined"}:
                        # A terminal, mis-classified target still holds this
                        # canonical URL (e.g. pre-#949 discovery minted the
                        # /stats/ player-standard page as a season target with
                        # season_id='stats').  Release the URL onto a dead
                        # sentinel so the correctly classified target can claim
                        # it; the quarantined row and its append-only provenance
                        # are preserved for audit.  This self-heals the mint on
                        # the next discovery pass, in acceptance and in prod.
                        cursor.execute(
                            """
                            UPDATE fbref_control.page_frontier
                            SET canonical_url =
                                    canonical_url || '#superseded:' || %s,
                                updated_at = clock_timestamp()
                            WHERE target_id = %s
                            """,
                            (target_id, row["target_id"]),
                        )
                        continue
                    raise StateConflict(
                        f"Canonical URL already belongs to {row['target_id']}"
                    )
                if row["state"] == "leased":
                    installed_source_ids = row["source_ids"]
                    if isinstance(installed_source_ids, str):
                        installed_source_ids = json.loads(installed_source_ids)
                    if (
                        row["canonical_url"] != canonical_url
                        or row["source"] != _text(target.source, "source")
                        or row["page_kind"] != _text(target.page_kind, "page_kind")
                        or dict(installed_source_ids) != dict(target.source_ids)
                    ):
                        raise StateConflict(
                            "Cannot change target identity under an active lease"
                        )
            cursor.execute(
                """
                INSERT INTO fbref_control.page_frontier (
                    target_id, source, page_kind, canonical_url, source_ids,
                    refresh_policy, priority, next_fetch_at
                ) VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s, %s)
                ON CONFLICT (target_id) DO UPDATE SET
                    source = EXCLUDED.source,
                    page_kind = EXCLUDED.page_kind,
                    canonical_url = EXCLUDED.canonical_url,
                    source_ids = EXCLUDED.source_ids,
                    refresh_policy = CASE
                        WHEN fbref_control.page_frontier.page_kind IN (
                                 'player', 'squad'
                             )
                         AND fbref_control.page_frontier.refresh_policy NOT IN (
                                 'historical_once', 'current_completed_once'
                             )
                         AND EXCLUDED.refresh_policy = 'historical_once'
                        THEN fbref_control.page_frontier.refresh_policy
                        ELSE EXCLUDED.refresh_policy
                    END,
                    priority = CASE
                        WHEN fbref_control.page_frontier.page_kind IN (
                                 'player', 'squad'
                             )
                         AND fbref_control.page_frontier.refresh_policy NOT IN (
                                 'historical_once', 'current_completed_once'
                             )
                         AND EXCLUDED.refresh_policy = 'historical_once'
                        THEN fbref_control.page_frontier.priority
                        ELSE EXCLUDED.priority
                    END,
                    next_fetch_at = CASE
                        WHEN fbref_control.page_frontier.refresh_policy IN (
                                 'historical_once', 'current_completed_once'
                             )
                         AND EXCLUDED.refresh_policy NOT IN (
                                 'historical_once', 'current_completed_once'
                             )
                         AND fbref_control.page_frontier.next_fetch_at IS NULL
                        THEN clock_timestamp()
                        WHEN fbref_control.page_frontier.page_kind IN (
                                 'player', 'squad'
                             )
                         AND fbref_control.page_frontier.refresh_policy NOT IN (
                                 'historical_once', 'current_completed_once'
                             )
                         AND EXCLUDED.refresh_policy = 'historical_once'
                        THEN fbref_control.page_frontier.next_fetch_at
                        WHEN (
                          fbref_control.page_frontier.page_kind = 'match'
                          AND EXCLUDED.refresh_policy = 'current_completed_once'
                          AND fbref_control.page_frontier.refresh_policy NOT IN (
                              'historical_once', 'current_completed_once'
                          )
                        ) OR (
                          fbref_control.page_frontier.page_kind = 'season'
                          AND EXCLUDED.refresh_policy = 'historical_once'
                          AND fbref_control.page_frontier.refresh_policy NOT IN (
                              'historical_once', 'current_completed_once'
                          )
                        )
                        THEN clock_timestamp()
                        ELSE COALESCE(
                            EXCLUDED.next_fetch_at,
                            fbref_control.page_frontier.next_fetch_at
                        )
                    END,
                    updated_at = clock_timestamp()
                """,
                (
                    target_id,
                    _text(target.source, "source"),
                    _text(target.page_kind, "page_kind"),
                    canonical_url,
                    _json(target.source_ids),
                    _text(target.refresh_policy, "refresh_policy"),
                    int(target.priority),
                    target.next_fetch_at,
                ),
            )

            if _cursor is None:
                self._refresh_scope_summaries(cursor, [target_id])

    def record_frontier_provenance(
        self,
        provenance: FrontierProvenance,
        *,
        _cursor: Any = None,
    ) -> str:
        """Append one idempotent, content-addressed discovery edge."""
        parent = _text(provenance.parent_target_id, "parent_target_id")
        child = _text(provenance.child_target_id, "child_target_id")
        if parent == child:
            raise ValueError("A frontier provenance edge cannot point to itself")
        relation = _text(provenance.relation, "relation")
        content_hash = _text(
            provenance.parent_content_hash, "parent_content_hash"
        )
        parser_version = _text(provenance.parser_version, "parser_version")
        competition = (
            None
            if provenance.carried_competition_id is None
            else _text(
                provenance.carried_competition_id,
                "carried_competition_id",
            )
        )
        season = (
            None
            if provenance.carried_season_id is None
            else _text(provenance.carried_season_id, "carried_season_id")
        )
        if season is not None and competition is None:
            raise ValueError("A carried season requires a carried competition")
        refresh = (
            None
            if provenance.logical_refresh_id is None
            else _uuid(provenance.logical_refresh_id, "logical_refresh_id")
        )
        provenance_id = make_frontier_provenance_id(
            parent_target_id=parent,
            child_target_id=child,
            relation=relation,
            carried_competition_id=competition,
            carried_season_id=season,
            parent_content_hash=content_hash,
            parser_version=parser_version,
        )
        expected_metadata = dict(provenance.metadata)
        with self._transaction(_cursor) as cursor:
            if _cursor is None:
                self._lock_scope_targets(cursor, [child])
            cursor.execute(
                """
                INSERT INTO fbref_control.frontier_provenance (
                    provenance_id, parent_target_id, child_target_id,
                    relation, carried_competition_id, carried_season_id,
                    parent_content_hash, parser_version,
                    logical_refresh_id, metadata
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb
                )
                ON CONFLICT (
                    parent_target_id, child_target_id, relation,
                    carried_competition_id, carried_season_id,
                    parent_content_hash, parser_version
                ) DO NOTHING
                """,
                (
                    provenance_id,
                    parent,
                    child,
                    relation,
                    competition,
                    season,
                    content_hash,
                    parser_version,
                    refresh,
                    _json(expected_metadata),
                ),
            )
            cursor.execute(
                """
                SELECT provenance_id, carried_competition_id,
                       carried_season_id, logical_refresh_id, metadata
                FROM fbref_control.frontier_provenance
                WHERE parent_target_id = %s AND child_target_id = %s
                  AND relation = %s
                  AND carried_competition_id IS NOT DISTINCT FROM %s
                  AND carried_season_id IS NOT DISTINCT FROM %s
                  AND parent_content_hash = %s
                  AND parser_version = %s
                """,
                (
                    parent,
                    child,
                    relation,
                    competition,
                    season,
                    content_hash,
                    parser_version,
                ),
            )
            row = _fetchone(cursor)
            if row is None:
                raise ControlStoreError("Frontier provenance insert returned no row")
            installed_metadata = row.get("metadata") or {}
            if isinstance(installed_metadata, str):
                installed_metadata = json.loads(installed_metadata)
            if (
                row.get("carried_competition_id") != competition
                or row.get("carried_season_id") != season
                or dict(installed_metadata) != expected_metadata
            ):
                raise StateConflict(
                    f"Frontier provenance {parent} -> {child} already has "
                    "different immutable evidence"
                )
            if _cursor is None:
                self._refresh_scope_summaries(cursor, [child])
            return str(row["provenance_id"])

    def upsert_frontier_discovery_batch(
        self,
        *,
        targets: Sequence[FrontierTarget],
        provenance: Sequence[FrontierProvenance],
    ) -> dict[str, int]:
        """Atomically persist one bounded observation's discovery output."""
        raw_targets = list(targets)
        raw_provenance = list(provenance)
        if len(raw_targets) > _MAX_FRONTIER_DISCOVERY_TARGETS:
            raise ValueError(
                "frontier discovery target batch exceeds "
                f"{_MAX_FRONTIER_DISCOVERY_TARGETS}"
            )
        if len(raw_provenance) > _MAX_FRONTIER_DISCOVERY_EDGES:
            raise ValueError(
                "frontier discovery provenance batch exceeds "
                f"{_MAX_FRONTIER_DISCOVERY_EDGES}"
            )
        ordered_targets = sorted(
            raw_targets,
            key=lambda target: (
                _text(target.target_id, "target_id"),
                _text(target.canonical_url, "canonical_url"),
            ),
        )
        ordered_provenance = sorted(
            raw_provenance,
            key=lambda edge: make_frontier_provenance_id(
                parent_target_id=edge.parent_target_id,
                child_target_id=edge.child_target_id,
                relation=edge.relation,
                carried_competition_id=edge.carried_competition_id,
                carried_season_id=edge.carried_season_id,
                parent_content_hash=edge.parent_content_hash,
                parser_version=edge.parser_version,
            ),
        )
        observation_keys = {
            (
                _text(edge.parent_target_id, "parent_target_id"),
                _text(edge.parent_content_hash, "parent_content_hash"),
                _text(edge.parser_version, "parser_version"),
                None
                if edge.logical_refresh_id is None
                else _uuid(edge.logical_refresh_id, "logical_refresh_id"),
            )
            for edge in ordered_provenance
        }
        if len(observation_keys) > 1:
            raise ValueError(
                "frontier discovery batch must belong to one observation"
            )
        if not ordered_targets and not ordered_provenance:
            return {"target_count": 0, "provenance_count": 0}

        with self._transaction() as cursor:
            target_ids = sorted({target.target_id for target in ordered_targets}
                                | {edge.child_target_id for edge in ordered_provenance})
            self._lock_scope_targets(cursor, target_ids,
                                     [target.canonical_url for target in ordered_targets])
            for target in ordered_targets:
                self.upsert_frontier_target(target, _cursor=cursor)
            for edge in ordered_provenance:
                self.record_frontier_provenance(edge, _cursor=cursor)
            self._refresh_scope_summaries(cursor, target_ids)
        return {
            "target_count": len(ordered_targets),
            "provenance_count": len(ordered_provenance),
        }

    def record_match_report_observations(
        self, *, competition_id: str, season_id: str,
        fetched_at: datetime, raw_key: str, records: Sequence[Mapping[str, Any]],
    ) -> None:
        """Preserve the earliest source read, including out-of-order replay.

        This is observation evidence, not a frontier mutation or a Bronze
        completeness verdict. No wall-clock default or legacy backfill exists.
        """
        competition = _text(competition_id, "competition_id")
        season = _text(season_id, "season_id")
        raw = _text(raw_key, "raw_key")
        if fetched_at.tzinfo is None or fetched_at.utcoffset() is None:
            raise ValueError("fetched_at must have a timezone")
        values = []
        for record in records:
            kickoff = record.get("kickoff_at")
            if kickoff is not None and (not isinstance(kickoff, datetime) or kickoff.tzinfo is None):
                raise ValueError("kickoff_at must have an explicit timezone")
            values.append((
                competition, season, _text(record["match_id"], "match_id"),
                _text(record["match_url"], "match_url"), fetched_at, raw,
                fetched_at if record["completed"] else None,
                raw if record["completed"] else None, fetched_at, kickoff, fetched_at,
            ))
        if not values:
            return
        with self._transaction() as cursor:
            cursor.executemany(
                """
                INSERT INTO fbref_control.match_report_observation AS old (
                    competition_id, season_id, match_id, match_url,
                    first_seen_at, first_seen_raw_key, first_completed_seen_at,
                    first_completed_raw_key, last_seen_at, kickoff_at, kickoff_observed_at
                ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (competition_id, season_id, match_id) DO UPDATE SET
                    first_seen_raw_key = CASE
                        WHEN EXCLUDED.first_seen_at < old.first_seen_at
                        THEN EXCLUDED.first_seen_raw_key
                        ELSE old.first_seen_raw_key END,
                    first_seen_at = LEAST(old.first_seen_at, EXCLUDED.first_seen_at),
                    first_completed_raw_key = CASE
                        WHEN old.first_completed_seen_at IS NULL OR
                             EXCLUDED.first_completed_seen_at < old.first_completed_seen_at
                        THEN COALESCE(EXCLUDED.first_completed_raw_key,
                                      old.first_completed_raw_key)
                        ELSE old.first_completed_raw_key END,
                    first_completed_seen_at = LEAST(
                        old.first_completed_seen_at, EXCLUDED.first_completed_seen_at),
                    last_seen_at = GREATEST(old.last_seen_at, EXCLUDED.last_seen_at),
                    kickoff_at = CASE
                        WHEN EXCLUDED.kickoff_observed_at IS NULL THEN old.kickoff_at
                        WHEN old.kickoff_observed_at IS NULL OR
                             EXCLUDED.kickoff_observed_at > old.kickoff_observed_at
                            THEN EXCLUDED.kickoff_at
                        WHEN EXCLUDED.kickoff_observed_at = old.kickoff_observed_at
                             AND EXCLUDED.kickoff_at IS DISTINCT FROM old.kickoff_at
                            THEN NULL
                        ELSE old.kickoff_at END,
                    kickoff_observed_at = GREATEST(old.kickoff_observed_at,
                                                  EXCLUDED.kickoff_observed_at)
                """,
                sorted(values, key=lambda row: row[:3]),
            )

    def list_frontier_provenance(
        self,
        *,
        parent_target_id: Optional[object] = None,
        child_target_id: Optional[object] = None,
        limit: int = 100,
    ) -> list[dict]:
        """Query bounded discovery ancestry in deterministic oldest-first order."""
        normalized_limit = int(limit)
        if not 1 <= normalized_limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        parent = (
            None
            if parent_target_id is None
            else _text(parent_target_id, "parent_target_id")
        )
        child = (
            None
            if child_target_id is None
            else _text(child_target_id, "child_target_id")
        )
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT provenance_id, parent_target_id, child_target_id,
                       relation, carried_competition_id, carried_season_id,
                       parent_content_hash, parser_version,
                       logical_refresh_id, metadata, discovered_at
                FROM fbref_control.frontier_provenance
                WHERE (%s::text IS NULL OR parent_target_id = %s)
                  AND (%s::text IS NULL OR child_target_id = %s)
                ORDER BY discovered_at, provenance_id
                LIMIT %s
                """,
                (parent, parent, child, child, normalized_limit),
            )
            return _fetchall(cursor)

    def list_male_eligible_frontier_targets(
        self,
        *,
        source: str = "fbref",
        page_kinds: Optional[Sequence[str]] = None,
        after_target_id: Optional[object] = None,
        limit: int = 25,
    ) -> list[dict]:
        """Return targets whose every carried scope resolves to an active male."""
        normalized_limit = int(limit)
        if not 1 <= normalized_limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        kinds = (
            None
            if page_kinds is None
            else sorted({_text(kind, "page_kind") for kind in page_kinds})
        )
        if kinds == []:
            return []
        after = (
            None
            if after_target_id is None
            else _text(after_target_id, "after_target_id")
        )
        with self._transaction() as cursor:
            cursor.execute(
                self._full_frontier_scope_cte(cursor)
                + """
                SELECT frontier.*, scope.scope_count
                FROM fbref_control.page_frontier AS frontier
                JOIN scope_rollup AS scope ON scope.target_id = frontier.target_id
                WHERE frontier.source = %s
                  AND frontier.state IN ('queued', 'retry', 'fetched')
                  AND scope.scope_count > 0
                  AND NOT COALESCE(scope.competition_missing, true)
                  AND NOT COALESCE(scope.has_female, false)
                  AND NOT COALESCE(scope.has_unknown, true)
                  AND NOT COALESCE(scope.inactive_competition, true)
                  AND NOT COALESCE(scope.invalid_season, true)
                  AND (
                    COALESCE(scope.has_competition_scope, false)
                    OR COALESCE(scope.has_current_season, false)
                    OR frontier.refresh_policy = 'historical_once'
                  )
                  AND (%s::text[] IS NULL OR frontier.page_kind = ANY(%s))
                  AND (%s::text IS NULL OR frontier.target_id > %s)
                ORDER BY frontier.target_id
                LIMIT %s
                """,
                (
                    _text(source, "source"),
                    kinds,
                    kinds,
                    after,
                    after,
                    normalized_limit,
                ),
            )
            return _fetchall(cursor)

    def _summary_rollup_ready(
        self,
        cursor: Any,
        *,
        candidate_subquery_sql: Optional[str] = None,
        candidate_params: tuple = (),
    ) -> bool:
        """True iff precomputed page_scope_summary columns are fresh."""
        if candidate_subquery_sql is not None:
            cursor.execute(
                "SELECT target_id FROM fbref_control.page_scope_summary "
                "WHERE is_complete AND NOT pending "
                "AND NOT EXISTS ("
                "SELECT 1 FROM fbref_control.page_scope_registry_dirty) "
                "AND NOT EXISTS ("
                f"SELECT 1 FROM ({candidate_subquery_sql}) AS ready_candidate "
                "LEFT JOIN fbref_control.page_scope_summary AS candidate_summary "
                "ON candidate_summary.target_id = ready_candidate.target_id "
                "WHERE NOT COALESCE(candidate_summary.is_complete, false) "
                "OR COALESCE(candidate_summary.pending, true)) "
                "LIMIT 1",
                candidate_params,
            )
        else:
            cursor.execute(
                "SELECT target_id FROM fbref_control.page_scope_summary "
                "WHERE is_complete AND NOT pending "
                "AND NOT EXISTS ("
                "SELECT 1 FROM fbref_control.page_scope_registry_dirty) "
                "AND NOT EXISTS ("
                "SELECT 1 FROM fbref_control.page_scope_summary AS incomplete_summary "
                "WHERE NOT incomplete_summary.is_complete OR incomplete_summary.pending) "
                "AND NOT EXISTS ("
                "SELECT 1 FROM fbref_control.page_scope_backfill AS backfill "
                "JOIN fbref_control.page_frontier AS backfill_frontier "
                "ON backfill_frontier.target_id > backfill.after_target_id "
                "LEFT JOIN fbref_control.page_scope_summary AS backfill_summary "
                "ON backfill_summary.target_id = backfill_frontier.target_id "
                "WHERE backfill.singleton AND backfill_summary.target_id IS NULL) "
                "LIMIT 1"
            )
        return _fetchone(cursor) is not None

    def _full_frontier_scope_cte(self, cursor: Any) -> str:
        """Use complete page_scope_summary instead of scanning frontier_provenance."""
        cursor.execute(
            """
            SELECT
                NOT EXISTS (
                    SELECT 1
                    FROM fbref_control.page_frontier AS frontier
                    LEFT JOIN fbref_control.page_scope_summary AS summary
                      USING (target_id)
                    WHERE NOT COALESCE(summary.is_complete, false)
                )
                AND EXISTS (
                    SELECT 1 FROM fbref_control.page_scope_summary
                ) AS summary_scope_ready,
                NOT EXISTS (
                    SELECT 1 FROM fbref_control.page_scope_registry_dirty
                )
                AND NOT EXISTS (
                    SELECT 1 FROM fbref_control.page_scope_summary AS pending_summary
                    WHERE pending_summary.pending
                ) AS summary_rollup_ready
            """
        )
        row = _fetchone(cursor)
        if row and bool(row.get("summary_scope_ready")):
            if bool(row.get("summary_rollup_ready")):
                return _FULL_SUMMARY_SCOPE_ROLLUP_CTE
            return _FRONTIER_SUMMARY_SCOPE_CTE
        return _FRONTIER_SCOPE_CTE

    def reconcile_frontier_scope(
        self,
        *,
        source: str = "fbref",
        target_ids: Optional[Sequence[object]] = None,
    ) -> dict[str, int]:
        """Fail closed on scope and reopen only our own resolved quarantine.

        This reconciliation changes frontier scheduling state only.  Immutable
        raw fetches, manifests, and Bronze datasets remain available for audit
        and parser replay.

        ``target_ids`` limits both statements to those frontier rows (#1958);
        each candidate gets the verdict the full-frontier form produces.  An
        empty sequence changes nothing and runs no SQL.
        """
        normalized_source = _text(source, "source")
        normalized_targets: Optional[list[str]] = None
        target_filter_sql = ""
        params: tuple[object, ...] = (normalized_source,)
        if target_ids is not None:
            normalized_targets = sorted(
                {_text(item, "target_id") for item in target_ids}
            )
            if not normalized_targets:
                return {"reopened": 0, "quarantined": 0, "total": 0}
            # The candidate joins narrow scope_rollup only: without this
            # filter every other frontier row would read as unresolved_scope.
            target_filter_sql = (
                "\n                      AND frontier.target_id = ANY(%s)"
            )
            params = (normalized_targets, normalized_source, normalized_targets)
        with self._transaction() as cursor:
            if normalized_targets is None:
                cte_sql = self._full_frontier_scope_cte(cursor)
            else:
                target_candidate_sql = (
                    "SELECT DISTINCT target_id FROM unnest(%s::text[])"
                    " AS target(target_id)"
                )
                if self._summary_rollup_ready(
                    cursor,
                    candidate_subquery_sql=target_candidate_sql,
                    candidate_params=(normalized_targets,),
                ):
                    cte_sql = _summary_scope_cte_for_candidates(
                        target_candidate_sql
                    )
                else:
                    cte_sql = _frontier_scope_cte_for_candidates(
                        target_candidate_sql
                    )
            cursor.execute(
                cte_sql
                + f"""
                , classified AS (
                    SELECT frontier.target_id,
                           CASE
                             WHEN scope.target_id IS NULL
                               THEN 'unresolved_scope'
                             WHEN COALESCE(scope.competition_missing, true)
                               THEN 'missing_competition'
                             WHEN COALESCE(scope.has_unknown, false)
                               THEN 'unknown_gender'
                             WHEN COALESCE(scope.has_female, false)
                               THEN 'female_gender'
                             WHEN COALESCE(scope.inactive_competition, true)
                               THEN 'inactive_competition'
                             WHEN COALESCE(scope.invalid_season, false)
                               THEN 'invalid_season'
                             WHEN NOT (
                               COALESCE(
                                 scope.has_competition_scope, false
                               )
                               OR COALESCE(scope.has_current_season, false)
                               OR frontier.refresh_policy = 'historical_once'
                             ) THEN 'noncurrent_season'
                             ELSE NULL
                           END AS reason
                    FROM fbref_control.page_frontier AS frontier
                    LEFT JOIN scope_rollup AS scope
                      ON scope.target_id = frontier.target_id
                    WHERE frontier.source = %s
                      AND frontier.page_kind <> 'competition_index'{target_filter_sql}
                )
                UPDATE fbref_control.page_frontier AS frontier
                SET state = 'queued', next_fetch_at = clock_timestamp(),
                    retry_after = NULL, last_error_class = NULL,
                    last_error_message = NULL,
                    updated_at = clock_timestamp()
                FROM classified
                WHERE classified.target_id = frontier.target_id
                  AND classified.reason IS NULL
                  AND frontier.state = 'quarantined'
                  AND frontier.last_error_class = 'ScopeQuarantined'
                RETURNING frontier.target_id
                """,
                params,
            )
            reopened = len(_fetchall(cursor))

            cursor.execute(
                cte_sql
                + f"""
                , classified AS (
                    SELECT frontier.target_id,
                           CASE
                             WHEN scope.target_id IS NULL
                               THEN 'unresolved_scope'
                             WHEN COALESCE(scope.competition_missing, true)
                               THEN 'missing_competition'
                             WHEN COALESCE(scope.has_unknown, false)
                               THEN 'unknown_gender'
                             WHEN COALESCE(scope.has_female, false)
                               THEN 'female_gender'
                             WHEN COALESCE(scope.inactive_competition, true)
                               THEN 'inactive_competition'
                             WHEN COALESCE(scope.invalid_season, false)
                               THEN 'invalid_season'
                             WHEN NOT (
                               COALESCE(
                                 scope.has_competition_scope, false
                               )
                               OR COALESCE(scope.has_current_season, false)
                               OR frontier.refresh_policy = 'historical_once'
                             ) THEN 'noncurrent_season'
                             ELSE NULL
                           END AS reason
                    FROM fbref_control.page_frontier AS frontier
                    LEFT JOIN scope_rollup AS scope
                      ON scope.target_id = frontier.target_id
                    WHERE frontier.source = %s
                      AND frontier.page_kind <> 'competition_index'{target_filter_sql}
                )
                UPDATE fbref_control.page_frontier AS frontier
                SET state = 'quarantined', next_fetch_at = NULL,
                    retry_after = NULL,
                    last_error_class = 'ScopeQuarantined',
                    last_error_message = classified.reason,
                    updated_at = clock_timestamp()
                FROM classified
                WHERE classified.target_id = frontier.target_id
                  AND classified.reason IS NOT NULL
                  AND frontier.state NOT IN ('leased', 'dead')
                  AND (
                    frontier.state <> 'quarantined'
                    OR (
                      frontier.last_error_class = 'ScopeQuarantined'
                      AND frontier.last_error_message IS DISTINCT FROM
                          classified.reason
                    )
                  )
                RETURNING classified.reason
                """,
                params,
            )
            counts: dict[str, int] = {"reopened": reopened, "quarantined": 0}
            for row in _fetchall(cursor):
                reason = str(row["reason"])
                counts[reason] = counts.get(reason, 0) + 1
                counts["quarantined"] += 1
            counts["total"] = counts["quarantined"]
            return counts

    def quarantine_ineligible_frontier_targets(
        self,
        *,
        source: str = "fbref",
    ) -> dict[str, int]:
        """Compatibility alias for full frontier scope reconciliation."""
        return self.reconcile_frontier_scope(source=source)

    def schedule_incomplete_match_refetch(
        self, target_id: object, *, content_hash: object, logical_refresh_id: object,
    ) -> bool:
        """Request fresh raw inside a bounded window.

        A replay of the same raw spends nothing while its refetch is armed;
        if that refetch was lost (target no longer queued/retry, not parked)
        it re-arms.
        """
        target = _text(target_id, "target_id")
        digest = _text(content_hash, "content_hash")
        refresh = _uuid(logical_refresh_id, "logical_refresh_id")
        reset = _INCOMPLETE_MATCH_WINDOW_RESET_SQL
        with self._transaction() as cursor:
            if self._latest_content_verdict(cursor, target, digest, refresh) is not True:
                return False
            cursor.execute(f"""INSERT INTO fbref_control.incomplete_match_refetch AS retry
                    (target_id, attempts, logical_refresh_id)
                SELECT target_id, 1, %s FROM fbref_control.page_frontier
                WHERE target_id = %s AND state NOT IN ('leased', 'dead', 'skipped', 'quarantined')
                ON CONFLICT (target_id) DO UPDATE SET
                    attempts = CASE WHEN {reset} THEN 1 ELSE retry.attempts + 1 END,
                    window_started_at = CASE WHEN {reset}
                        THEN clock_timestamp() ELSE retry.window_started_at END,
                    exhausted_at = NULL,
                    logical_refresh_id = EXCLUDED.logical_refresh_id
                WHERE (retry.logical_refresh_id <> EXCLUDED.logical_refresh_id
                       OR retry.exhausted_at IS NULL AND NOT EXISTS (
                         SELECT 1 FROM fbref_control.page_frontier AS armed
                         WHERE armed.target_id = retry.target_id
                           AND armed.state IN ('queued', 'retry')))
                    AND ({reset} OR retry.window_started_at
                         > clock_timestamp() - %s * interval '1 day')
                RETURNING attempts""",
                (refresh, target, INCOMPLETE_MATCH_REFETCH_WINDOW_DAYS))
            row = _fetchone(cursor)
            if row is None:
                return False
            delay_hours = min(
                INCOMPLETE_MATCH_MAX_REFETCH_INTERVAL_HOURS,
                3 ** min(int(row["attempts"]) - 1, 3),
            )
            cursor.execute("""UPDATE fbref_control.page_frontier
                SET state = 'retry',
                    next_fetch_at = clock_timestamp() + %s * interval '1 hour',
                    retry_after = clock_timestamp() + %s * interval '1 hour',
                    last_etag = NULL, last_modified = NULL,
                    last_error_class = 'IncompleteMatchPageError',
                    last_error_message = 'scored_match_incomplete',
                    updated_at = clock_timestamp()
                WHERE target_id = %s AND state NOT IN ('leased', 'dead', 'skipped', 'quarantined')""",
                (delay_hours, delay_hours, target))
            return bool(cursor.rowcount)

    def settle_unscheduled_incomplete_match(
        self, target_id: object, *, content_hash: object, logical_refresh_id: object,
    ) -> Optional[str]:
        """Classify a shell whose refetch was not scheduled (#2051).

        ``scheduled``: this exact raw already owns a pending refetch (replay
        of the same bytes).  ``superseded``: a newer fetch landed and owns the
        target.  ``exhausted``: the refetch window is spent; the target is
        parked as fetched with ``IncompleteMatchExhausted`` -- not terminal:
        only a later fetch opens a new window, i.e. a manual requeue --
        reconcile does not reopen it.
        ``already_exhausted``: a replay of the raw that was parked.
        ``None`` leaves the failure loud for the caller.
        """
        target = _text(target_id, "target_id")
        digest = _text(content_hash, "content_hash")
        refresh = _uuid(logical_refresh_id, "logical_refresh_id")
        with self._transaction() as cursor:
            verdict = self._latest_content_verdict(cursor, target, digest, refresh)
            if verdict is None:
                return None
            if verdict is False:
                cursor.execute("""SELECT 1 FROM fbref_control.fetch_attempt AS current_raw
                    JOIN fbref_control.fetch_attempt AS newer
                      ON newer.target_id = current_raw.target_id
                     AND newer.lease_epoch > current_raw.lease_epoch
                     AND newer.status = 'succeeded'
                    WHERE current_raw.target_id = %s
                      AND current_raw.logical_refresh_id = %s
                    LIMIT 1""", (target, refresh))
                return "superseded" if _fetchone(cursor) is not None else None
            cursor.execute("""SELECT retry.attempts, retry.logical_refresh_id,
                       retry.exhausted_at IS NOT NULL AS exhausted,
                       retry.window_started_at
                           <= clock_timestamp() - %s * interval '1 day' AS window_spent,
                       frontier.state
                FROM fbref_control.incomplete_match_refetch AS retry
                JOIN fbref_control.page_frontier AS frontier USING (target_id)
                WHERE retry.target_id = %s FOR UPDATE OF retry""",
                (INCOMPLETE_MATCH_REFETCH_WINDOW_DAYS, target))
            row = _fetchone(cursor)
            if row is None:
                return None
            if str(row["logical_refresh_id"]) == refresh:
                if row["exhausted"]:
                    return "already_exhausted"
                if row["state"] in ("queued", "retry"):
                    return "scheduled"
            if row["exhausted"] or not row["window_spent"]:
                return None
            cursor.execute("""UPDATE fbref_control.page_frontier
                SET state = 'fetched', next_fetch_at = NULL,
                    retry_after = NULL,
                    last_error_class = 'IncompleteMatchExhausted',
                    last_error_message = %s,
                    updated_at = clock_timestamp()
                WHERE target_id = %s
                  AND last_content_hash = %s
                  AND state NOT IN ('leased', 'dead', 'skipped', 'quarantined')""",
                (f"{INCOMPLETE_MATCH_EXHAUSTED_REASON}:attempts={int(row['attempts'])}",
                 target, digest))
            if not cursor.rowcount:
                return None
            cursor.execute("""UPDATE fbref_control.incomplete_match_refetch
                SET exhausted_at = clock_timestamp(), logical_refresh_id = %s
                WHERE target_id = %s""", (refresh, target))
            return "exhausted"

    def match_detail_coverage(
        self, competition_id: object
    ) -> dict[str, dict[str, int]]:
        """Combine positive and exhausted evidence for one competition (#2057).

        ``populated_match_count`` counts distinct matches whose typed detail
        dataset committed rows; ``exhausted_match_count`` counts scored
        matches whose refetch window is spent.  Zero populated matches beside
        exhausted ones is competition-level evidence that the source never
        publishes that dataset there, not evidence the next fetch will.
        """
        normalized = _text(competition_id, "competition_id")
        with self._transaction() as cursor:
            cursor.execute("""
                WITH populated AS (
                    SELECT manifest.dataset AS dataset,
                           count(DISTINCT manifest.target_id)
                               AS populated_match_count
                    FROM fbref_control.dataset_manifest AS manifest
                    JOIN fbref_control.page_frontier AS frontier
                      ON frontier.target_id = manifest.target_id
                    WHERE frontier.source = 'fbref'
                      AND frontier.page_kind = 'match'
                      AND frontier.source_ids ->> 'competition_id' = %s
                      AND manifest.dataset IN (
                          'typed:match_events', 'typed:lineups')
                      AND manifest.availability = 'available'
                      AND manifest.row_count > 0
                      AND manifest.parse_status = 'succeeded'
                      AND manifest.persistence_status = 'succeeded'
                      AND manifest.validation_status = 'succeeded'
                    GROUP BY manifest.dataset
                ), exhausted AS (
                    SELECT count(DISTINCT retry.target_id)
                               AS exhausted_match_count
                    FROM fbref_control.incomplete_match_refetch AS retry
                    JOIN fbref_control.page_frontier AS frontier
                      ON frontier.target_id = retry.target_id
                    WHERE frontier.source = 'fbref'
                      AND frontier.page_kind = 'match'
                      AND frontier.source_ids ->> 'competition_id' = %s
                      AND retry.exhausted_at IS NOT NULL
                      AND frontier.last_error_class = 'IncompleteMatchExhausted'
                )
                SELECT datasets.dataset AS dataset,
                       COALESCE(populated.populated_match_count, 0)
                           AS populated_match_count,
                       COALESCE(exhausted.exhausted_match_count, 0)
                           AS exhausted_match_count
                FROM (VALUES ('typed:match_events'), ('typed:lineups'))
                         AS datasets (dataset)
                CROSS JOIN exhausted
                LEFT JOIN populated
                  ON populated.dataset = datasets.dataset
            """, (normalized, normalized))
            rows = _fetchall(cursor)
        return {
            str(row["dataset"]).removeprefix("typed:"): {
                "populated_match_count": int(row["populated_match_count"]),
                "exhausted_match_count": int(row["exhausted_match_count"]),
            }
            for row in rows
        }

    def quarantine_contract_rejected_target(
        self,
        target_id: object,
        *,
        content_hash: object,
        reason: object,
    ) -> bool:
        """Retire one target whose own published shape the parser cannot use.

        Fenced to the exact bytes that were rejected: a fetch that landed newer
        content while the verdict was being formed must not be retired on a
        stale reading.  Callers treat ``False`` as "not retired" and fail their
        wave, so a lost race is reported rather than silently swallowed.

        Deliberately a different ``last_error_class`` than the scope quarantine:
        scope reconciliation reopens only its own verdict, so a page the parser
        has proven unusable is not resurrected by the next registry sweep.
        Reopening this verdict is an out-of-band decision, by design -- the
        source shape has to change first.
        """

        target = _text(target_id, "target_id")
        digest = _text(content_hash, "content_hash")
        detail = _text(reason, "reason")[:1000]
        with self._transaction() as cursor:
            cursor.execute(
                """
                UPDATE fbref_control.page_frontier
                SET state = 'quarantined', next_fetch_at = NULL,
                    retry_after = NULL,
                    last_error_class = 'ParseContractQuarantined',
                    last_error_message = %s,
                    updated_at = clock_timestamp()
                WHERE target_id = %s
                  AND last_content_hash = %s
                  AND state NOT IN ('leased', 'dead')
                """,
                (detail, target, digest),
            )
            return bool(cursor.rowcount)

    def list_acceptance_candidates(
        self,
        *,
        scope: str,
        limit: int = 1000,
    ) -> list[dict]:
        """List deterministic, evidence-backed candidates for manual sampling.

        The query never invents scope or an evidence class.  Player and match
        classifications exist only when the newest successful raw content has
        complete successful generic/typed manifests; ambiguous or conflicting
        evidence remains ``NULL`` and therefore cannot fill a strict slot.
        """

        normalized_scope = str(scope).strip().casefold()
        if normalized_scope not in {"current", "history"}:
            raise ValueError("acceptance scope must be current or history")
        normalized_limit = int(limit)
        if not 1 <= normalized_limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        from scrapers.fbref.policy import (
            MATCH_TYPED_MANIFESTS,
            PAGE_DOCUMENT_VERSION,
            SQUAD_NON_ROSTER_PATH,
            TYPED_BRONZE_PARSER_VERSION,
        )

        match_datasets = sorted(MATCH_TYPED_MANIFESTS)
        with self._transaction() as cursor:
            cursor.execute(
                _FRONTIER_SCOPE_CTE
                + """
                , latest_success AS MATERIALIZED (
                    SELECT DISTINCT ON (attempt.target_id)
                           attempt.target_id, attempt.content_hash
                    FROM fbref_control.fetch_attempt AS attempt
                    WHERE attempt.status = 'succeeded'
                      AND attempt.content_hash IS NOT NULL
                      AND attempt.raw_manifest_key IS NOT NULL
                    ORDER BY attempt.target_id, attempt.finished_at DESC,
                             attempt.attempt_number DESC, attempt.attempt_id DESC
                ), page_evidence AS MATERIALIZED (
                    SELECT latest.target_id,
                           bool_and(
                             manifest.availability = 'available'
                             AND manifest.row_count > 0
                           ) AS all_populated,
                           bool_and(
                             manifest.availability = 'empty'
                             AND manifest.row_count = 0
                             AND NULLIF(trim(manifest.error_message), '')
                                 IS NOT NULL
                           ) AS all_empty
                    FROM latest_success AS latest
                    JOIN fbref_control.dataset_manifest AS manifest
                      ON manifest.target_id = latest.target_id
                     AND manifest.content_hash = latest.content_hash
                     AND manifest.dataset = '__page__'
                    WHERE manifest.parse_status = 'succeeded'
                      AND manifest.persistence_status = 'succeeded'
                      AND manifest.validation_status = 'succeeded'
                      AND manifest.parser_version = %s
                    GROUP BY latest.target_id
                ), match_evidence AS MATERIALIZED (
                    SELECT latest.target_id,
                           count(DISTINCT manifest.dataset) FILTER (
                             WHERE manifest.dataset = ANY(%s::text[])
                           ) = %s AS all_datasets,
                           bool_and(
                             manifest.parse_status = 'succeeded'
                             AND manifest.persistence_status IN (
                               'succeeded', 'skipped'
                             )
                             AND manifest.validation_status IN (
                               'succeeded', 'skipped'
                             )
                             AND manifest.availability NOT IN ('unknown', 'error')
                             AND (
                               manifest.availability NOT IN (
                                 'empty', 'restricted', 'not_applicable'
                               )
                               OR NULLIF(trim(manifest.error_message), '')
                                  IS NOT NULL
                             )
                           ) FILTER (
                             WHERE manifest.dataset = ANY(%s::text[])
                           ) AS all_safe,
                           bool_or(
                             manifest.dataset = 'typed:__complete__'
                             AND manifest.parse_status = 'succeeded'
                             AND manifest.persistence_status = 'succeeded'
                             AND manifest.validation_status = 'succeeded'
                           ) AS completed,
                           bool_and(
                             manifest.availability = 'available'
                             AND manifest.row_count > 0
                           ) FILTER (
                             WHERE manifest.dataset = 'typed:match_player_stats'
                           ) AS player_stats_populated,
                           bool_and(
                             manifest.availability IN (
                               'empty', 'restricted', 'not_applicable'
                             )
                             AND manifest.row_count = 0
                             AND NULLIF(trim(manifest.error_message), '')
                                 IS NOT NULL
                           ) FILTER (
                             WHERE manifest.dataset = 'typed:match_player_stats'
                           ) AS player_stats_sparse
                    FROM latest_success AS latest
                    JOIN fbref_control.dataset_manifest AS manifest
                      ON manifest.target_id = latest.target_id
                     AND manifest.content_hash = latest.content_hash
                    WHERE (
                      manifest.dataset = 'typed:__complete__'
                      OR manifest.dataset = ANY(%s::text[])
                    )
                      AND manifest.parser_version = %s
                    GROUP BY latest.target_id
                ), eligible AS MATERIALIZED (
                    SELECT frontier.target_id, frontier.page_kind,
                           frontier.canonical_url, frontier.source_ids,
                           frontier.refresh_policy, frontier.state,
                           selected.gender, selected.competition_id,
                           selected.season_id, selected.is_current,
                           CASE
                             WHEN frontier.page_kind = 'player'
                              AND page_evidence.all_populated
                               THEN 'populated_player'
                             WHEN frontier.page_kind = 'player'
                              AND page_evidence.all_empty
                               THEN 'empty_player'
                             WHEN frontier.page_kind = 'match'
                              AND match_evidence.all_datasets
                              AND match_evidence.all_safe
                              AND match_evidence.completed
                              AND match_evidence.player_stats_populated
                               THEN 'full_match'
                             WHEN frontier.page_kind = 'match'
                              AND match_evidence.all_datasets
                              AND match_evidence.all_safe
                              AND match_evidence.completed
                              AND match_evidence.player_stats_sparse
                               THEN 'sparse_match'
                             ELSE NULL
                           END AS evidence_class,
                           row_number() OVER (
                             PARTITION BY
                               selected.competition_id,
                               selected.season_id,
                               frontier.page_kind,
                               COALESCE(frontier.source_ids ->> 'stat_route', ''),
                               CASE
                                 WHEN frontier.page_kind = 'player'
                                  AND page_evidence.all_populated
                                   THEN 'populated_player'
                                 WHEN frontier.page_kind = 'player'
                                  AND page_evidence.all_empty
                                   THEN 'empty_player'
                                 WHEN frontier.page_kind = 'match'
                                  AND match_evidence.all_datasets
                                  AND match_evidence.all_safe
                                  AND match_evidence.completed
                                  AND match_evidence.player_stats_populated
                                   THEN 'full_match'
                                 WHEN frontier.page_kind = 'match'
                                  AND match_evidence.all_datasets
                                  AND match_evidence.all_safe
                                  AND match_evidence.completed
                                  AND match_evidence.player_stats_sparse
                                   THEN 'sparse_match'
                                 ELSE ''
                               END
                             ORDER BY frontier.priority DESC,
                                      frontier.target_id
                           ) AS bucket_rank
                    FROM fbref_control.page_frontier AS frontier
                    LEFT JOIN scope_rollup AS scope_rollup
                      ON scope_rollup.target_id = frontier.target_id
                    LEFT JOIN LATERAL (
                      SELECT competition.gender,
                             canonical.competition_id,
                             canonical.season_id,
                             season.is_current
                      FROM canonical_scope AS canonical
                      JOIN fbref_control.competition_registry AS competition
                        ON competition.source = canonical.source
                       AND competition.competition_id = canonical.competition_id
                      LEFT JOIN fbref_control.season_registry AS season
                        ON season.source = canonical.source
                       AND season.competition_id = canonical.competition_id
                       AND season.season_id = canonical.season_id
                      WHERE canonical.target_id = frontier.target_id
                        AND (
                          canonical.season_id IS NULL
                          OR (
                            season.lifecycle_state = 'present'
                            AND season.present
                            AND (
                              (%s = 'current' AND season.is_current)
                              OR (%s = 'history' AND NOT season.is_current)
                            )
                          )
                        )
                      ORDER BY COALESCE(season.is_current, false) DESC,
                               canonical.competition_id, canonical.season_id
                      LIMIT 1
                    ) AS selected ON true
                    LEFT JOIN page_evidence
                      ON page_evidence.target_id = frontier.target_id
                    LEFT JOIN match_evidence
                      ON match_evidence.target_id = frontier.target_id
                    WHERE frontier.source = 'fbref'
                      AND (
                        frontier.page_kind <> 'squad'
                        OR split_part(split_part(frontier.canonical_url, '?', 1), '#', 1) !~ %s
                      )
                      AND (
                        frontier.state IN ('queued', 'fetched')
                        OR (
                          frontier.state = 'retry'
                          AND (
                            frontier.retry_after IS NULL
                            OR frontier.retry_after <= clock_timestamp()
                          )
                        )
                      )
                      AND (
                        frontier.page_kind = 'competition_index'
                        OR (
                          selected.gender = 'male'
                          AND scope_rollup.scope_count > 0
                          AND NOT COALESCE(
                            scope_rollup.competition_missing, true
                          )
                          AND NOT COALESCE(scope_rollup.has_female, false)
                          AND NOT COALESCE(scope_rollup.has_unknown, true)
                          AND NOT COALESCE(
                            scope_rollup.inactive_competition, true
                          )
                          AND NOT COALESCE(scope_rollup.invalid_season, true)
                        )
                      )
                      AND (
                        (
                          %s = 'current'
                          AND frontier.refresh_policy <> 'historical_once'
                          AND (
                            frontier.page_kind = 'competition_index'
                            OR selected.season_id IS NULL
                            OR selected.is_current
                          )
                        )
                        OR (
                          %s = 'history'
                          AND frontier.page_kind <> 'competition_index'
                          AND frontier.refresh_policy = 'historical_once'
                          AND selected.season_id IS NOT NULL
                          AND NOT selected.is_current
                        )
                      )
                ), representatives AS (
                    SELECT eligible.*,
                           CASE
                             WHEN page_kind = 'season_stats'
                              AND source_ids ->> 'stat_route' IN (
                                'standard', 'shooting', 'playingtime',
                                'misc', 'keepers'
                              )
                               THEN 'season_stats_' ||
                                    (source_ids ->> 'stat_route')
                             WHEN evidence_class = 'populated_player'
                               THEN 'player_populated'
                             WHEN evidence_class = 'empty_player'
                               THEN 'player_empty'
                             WHEN evidence_class = 'full_match'
                               THEN 'match_full'
                             WHEN evidence_class = 'sparse_match'
                               THEN 'match_sparse'
                             WHEN page_kind IN (
                               'competition_index', 'competition', 'season',
                               'schedule', 'standings', 'squad', 'matchlog'
                             ) THEN page_kind
                             ELSE NULL
                           END AS coverage_slot,
                           row_number() OVER (
                             PARTITION BY page_kind,
                               COALESCE(source_ids ->> 'stat_route', ''),
                               COALESCE(evidence_class, '')
                             ORDER BY target_id
                           ) AS coverage_rank
                    FROM eligible
                ), history_season_coverage AS (
                    SELECT competition_id, season_id,
                           count(DISTINCT coverage_slot) AS slot_count
                    FROM representatives
                    WHERE competition_id IS NOT NULL
                      AND season_id IS NOT NULL
                      AND is_current = false
                      AND coverage_slot IS NOT NULL
                    GROUP BY competition_id, season_id
                ), ranked_history_seasons AS (
                    SELECT competition_id, season_id, slot_count,
                           row_number() OVER (
                             ORDER BY (slot_count >= 14) DESC,
                                      slot_count DESC,
                                      competition_id, season_id
                           ) AS season_rank
                    FROM history_season_coverage
                )
                SELECT target_id, page_kind, canonical_url, source_ids,
                       refresh_policy, state, gender, competition_id,
                       season_id, is_current, evidence_class
                FROM representatives
                LEFT JOIN ranked_history_seasons AS history
                  USING (competition_id, season_id)
                WHERE (%s = 'current' AND coverage_rank <= 10)
                   OR (
                     %s = 'history'
                     AND history.season_rank <= 5
                     AND bucket_rank <= 3
                   )
                ORDER BY CASE WHEN %s = 'current' THEN page_kind ELSE '' END,
                         CASE WHEN %s = 'current'
                           THEN COALESCE(source_ids ->> 'stat_route', '')
                           ELSE ''
                         END,
                         CASE WHEN %s = 'current'
                           THEN COALESCE(evidence_class, '') ELSE '' END,
                         history.season_rank NULLS FIRST,
                         competition_id NULLS FIRST, season_id NULLS FIRST,
                         page_kind,
                         COALESCE(source_ids ->> 'stat_route', ''),
                         evidence_class NULLS LAST, bucket_rank, target_id
                LIMIT %s
                """,
                (
                    PAGE_DOCUMENT_VERSION,
                    match_datasets,
                    len(match_datasets),
                    match_datasets,
                    match_datasets,
                    TYPED_BRONZE_PARSER_VERSION,
                    normalized_scope,
                    normalized_scope,
                    SQUAD_NON_ROSTER_PATH,
                    normalized_scope,
                    normalized_scope,
                    normalized_scope,
                    normalized_scope,
                    normalized_scope,
                    normalized_scope,
                    normalized_scope,
                    normalized_limit,
                ),
            )
            rows = _fetchall(cursor)
        candidates = []
        for row in rows:
            source_ids = row.get("source_ids") or {}
            if isinstance(source_ids, str):
                source_ids = json.loads(source_ids)
            if not isinstance(source_ids, Mapping):
                raise StateConflict(
                    f"Acceptance candidate {row.get('target_id')} has invalid source_ids"
                )
            candidates.append(
                {
                    "target_id": str(row["target_id"]),
                    "page_kind": str(row["page_kind"]),
                    "canonical_url": str(row["canonical_url"]),
                    "source_ids": dict(source_ids),
                    "refresh_policy": str(row["refresh_policy"]),
                    "state": str(row["state"]),
                    "gender": (
                        None if row.get("gender") is None else str(row["gender"])
                    ),
                    "competition_id": (
                        None
                        if row.get("competition_id") is None
                        else str(row["competition_id"])
                    ),
                    "season_id": (
                        None
                        if row.get("season_id") is None
                        else str(row["season_id"])
                    ),
                    "is_current": (
                        None
                        if row.get("is_current") is None
                        else bool(row["is_current"])
                    ),
                    "evidence_class": (
                        None
                        if row.get("evidence_class") is None
                        else str(row["evidence_class"])
                    ),
                }
            )
        return candidates

    def create_explicit_run_cohort(
        self,
        run_id: object,
        target_ids: Sequence[object],
    ) -> list[CohortTarget]:
        """Atomically freeze an exact, ordered, already-crawlable cohort.

        Unlike due-frontier admission this method never chooses targets.  The
        caller supplies every identity and PostgreSQL either installs that
        exact sequence or installs nothing.  A retry is idempotent only when
        the complete immutable membership is byte-for-byte equivalent.
        """

        run = _uuid(run_id, "run_id")
        normalized_ids = [_text(item, "target_id") for item in target_ids]
        if not 1 <= len(normalized_ids) <= 25:
            raise ValueError("explicit cohort must contain between 1 and 25 targets")
        if len(normalized_ids) != len(set(normalized_ids)):
            raise ValueError("explicit cohort contains duplicate target IDs")
        cohort = [
            CohortTarget(
                target_id=target_id,
                logical_refresh_id=make_logical_refresh_id(run, target_id),
                ordinal=ordinal,
            )
            for ordinal, target_id in enumerate(normalized_ids)
        ]

        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status, run_type, request_limit, byte_limit, metadata
                FROM fbref_control.crawl_run
                WHERE run_id = %s
                FOR UPDATE
                """,
                (run,),
            )
            crawl_run = _fetchone(cursor)
            if crawl_run is None or crawl_run["status"] != "running":
                raise StateConflict(f"Run {run} cannot accept an explicit cohort")
            metadata = _json_mapping(
                crawl_run.get("metadata") or {}, "crawl run metadata"
            )
            scope = str(metadata.get("acceptance_scope") or "").casefold()
            if (
                scope not in {"current", "history"}
                or metadata.get("acceptance_profile") is not True
                or metadata.get("publication_eligible") is not False
                or int(metadata.get("shard_size") or 0) != 25
                or int(crawl_run["request_limit"]) != 100
                or int(crawl_run["byte_limit"]) != 50 * 1024 * 1024
                or (
                    scope == "current" and crawl_run["run_type"] != "current"
                )
                or (
                    scope == "history" and crawl_run["run_type"] != "backfill"
                )
            ):
                raise StateConflict(
                    f"Run {run} is not the bounded nonpublishing acceptance profile"
                )
            cursor.execute(
                """
                SELECT target_id, logical_refresh_id, ordinal
                FROM fbref_control.run_target
                WHERE run_id = %s
                ORDER BY ordinal
                """,
                (run,),
            )
            installed = _fetchall(cursor)
            if installed:
                installed_cohort = [
                    CohortTarget(
                        target_id=str(item["target_id"]),
                        logical_refresh_id=str(item["logical_refresh_id"]),
                        ordinal=int(item["ordinal"]),
                    )
                    for item in installed
                ]
                if installed_cohort != cohort:
                    raise StateConflict(
                        f"Run {run} already has a different immutable cohort"
                    )
                return cohort

            cursor.execute(
                _FRONTIER_SCOPE_CTE
                + """
                , requested(target_id, ordinal) AS (
                    SELECT requested.target_id, requested.ordinality - 1
                    FROM unnest(%s::text[]) WITH ORDINALITY
                         AS requested(target_id, ordinality)
                )
                SELECT requested.target_id
                FROM requested
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = requested.target_id
                LEFT JOIN scope_rollup AS scope
                  ON scope.target_id = frontier.target_id
                WHERE frontier.source = 'fbref'
                  AND (
                    frontier.state IN ('queued', 'fetched')
                    OR (
                      frontier.state = 'retry'
                      AND (
                        frontier.retry_after IS NULL
                        OR frontier.retry_after <= clock_timestamp()
                      )
                    )
                  )
                  AND (
                    frontier.page_kind = 'competition_index'
                    OR (
                      scope.scope_count > 0
                      AND NOT COALESCE(scope.competition_missing, true)
                      AND NOT COALESCE(scope.has_female, false)
                      AND NOT COALESCE(scope.has_unknown, true)
                      AND NOT COALESCE(scope.inactive_competition, true)
                      AND NOT COALESCE(scope.invalid_season, true)
                    )
                  )
                  AND (
                    (
                      %s = 'current'
                      AND (
                        frontier.page_kind = 'competition_index'
                        OR (
                          frontier.refresh_policy <> 'historical_once'
                          AND (
                            COALESCE(scope.has_competition_scope, false)
                            OR COALESCE(scope.has_current_season, false)
                          )
                        )
                      )
                    )
                    OR (
                      %s = 'history'
                      AND frontier.page_kind <> 'competition_index'
                      AND frontier.refresh_policy = 'historical_once'
                      AND NOT COALESCE(scope.has_current_season, false)
                      AND NOT COALESCE(scope.has_competition_scope, false)
                    )
                  )
                ORDER BY requested.ordinal
                FOR UPDATE OF frontier
                """,
                (normalized_ids, scope, scope),
            )
            crawlable_ids = [
                str(item["target_id"]) for item in _fetchall(cursor)
            ]
            if crawlable_ids != normalized_ids:
                unavailable = [
                    target_id
                    for target_id in normalized_ids
                    if target_id not in set(crawlable_ids)
                ]
                raise StateConflict(
                    "Explicit cohort contains absent, leased, out-of-scope, "
                    "or non-crawlable targets: " + ", ".join(unavailable)
                )
            cursor.execute(
                """
                SELECT outstanding.target_id, outstanding.run_id
                FROM fbref_control.run_target AS outstanding
                JOIN fbref_control.crawl_run AS outstanding_run
                  ON outstanding_run.run_id = outstanding.run_id
                WHERE outstanding.target_id = ANY(%s::text[])
                  AND outstanding.run_id <> %s
                  AND outstanding.status IN ('pending', 'leased', 'retry')
                  AND outstanding_run.status IN ('pending', 'running')
                ORDER BY outstanding.target_id
                LIMIT 1
                """,
                (normalized_ids, run),
            )
            outstanding = _fetchone(cursor)
            if outstanding is not None:
                raise StateConflict(
                    f"Target {outstanding['target_id']} already belongs to active "
                    f"run {outstanding['run_id']}"
                )
            for item in cohort:
                cursor.execute(
                    """
                    INSERT INTO fbref_control.run_target (
                        run_id, target_id, logical_refresh_id, ordinal
                    ) VALUES (%s, %s, %s, %s)
                    """,
                    (
                        run,
                        item.target_id,
                        item.logical_refresh_id,
                        item.ordinal,
                    ),
                )
                cursor.execute(
                    """
                    UPDATE fbref_control.page_frontier
                    SET state = 'queued', next_fetch_at = clock_timestamp(),
                        retry_after = NULL, updated_at = clock_timestamp()
                    WHERE target_id = %s
                    """,
                    (item.target_id,),
                )
                if cursor.rowcount != 1:
                    raise StateConflict(f"Target {item.target_id} was lost")
        return cohort

    def create_run_cohort(
        self,
        run_id: object,
        targets: Sequence[CohortTarget],
    ) -> int:
        """Insert immutable run membership; only processing status may change."""
        run = _uuid(run_id, "run_id")
        normalized = []
        seen_targets = set()
        seen_refreshes = set()
        seen_ordinals = set()
        for target in targets:
            item = CohortTarget(
                target_id=_text(target.target_id, "target_id"),
                logical_refresh_id=_uuid(
                    target.logical_refresh_id, "logical_refresh_id"
                ),
                ordinal=_non_negative(target.ordinal, "ordinal"),
            )
            if (
                item.target_id in seen_targets
                or item.logical_refresh_id in seen_refreshes
                or item.ordinal in seen_ordinals
            ):
                raise ValueError("Run cohort contains duplicate identities")
            seen_targets.add(item.target_id)
            seen_refreshes.add(item.logical_refresh_id)
            seen_ordinals.add(item.ordinal)
            normalized.append(item)

        inserted = 0
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status FROM fbref_control.crawl_run
                WHERE run_id = %s FOR UPDATE
                """,
                (run,),
            )
            crawl_run = _fetchone(cursor)
            if crawl_run is None or crawl_run["status"] not in {"pending", "running"}:
                raise StateConflict(f"Run {run} cannot accept a cohort")
            for item in normalized:
                cursor.execute(
                    """
                    SELECT state
                    FROM fbref_control.page_frontier
                    WHERE target_id = %s
                    FOR UPDATE
                    """,
                    (item.target_id,),
                )
                frontier = _fetchone(cursor)
                cursor.execute(
                    """
                    SELECT logical_refresh_id, ordinal
                    FROM fbref_control.run_target
                    WHERE run_id = %s AND target_id = %s
                    """,
                    (run, item.target_id),
                )
                existing = _fetchone(cursor)
                if existing is not None:
                    if (
                        str(existing["logical_refresh_id"])
                        != item.logical_refresh_id
                        or int(existing["ordinal"]) != item.ordinal
                    ):
                        raise StateConflict(
                            f"Run cohort target {item.target_id} is immutable"
                        )
                    continue
                if frontier is None or frontier["state"] in {
                    "leased", "dead", "quarantined", "skipped"
                }:
                    raise StateConflict(
                        f"Target {item.target_id} is absent or not crawlable"
                    )
                cursor.execute(
                    """
                    SELECT outstanding.run_id
                    FROM fbref_control.run_target AS outstanding
                    JOIN fbref_control.crawl_run AS outstanding_run
                      ON outstanding_run.run_id = outstanding.run_id
                    WHERE outstanding.target_id = %s
                      AND outstanding.run_id <> %s
                      AND outstanding.status IN (
                          'pending', 'leased', 'retry'
                      )
                      AND outstanding_run.status IN ('pending', 'running')
                    LIMIT 1
                    """,
                    (item.target_id, run),
                )
                outstanding = _fetchone(cursor)
                if outstanding is not None:
                    raise StateConflict(
                        f"Target {item.target_id} already belongs to active run "
                        f"{outstanding['run_id']}"
                    )
                cursor.execute(
                    """
                    INSERT INTO fbref_control.run_target (
                        run_id, target_id, logical_refresh_id, ordinal
                    ) VALUES (%s, %s, %s, %s)
                    """,
                    (
                        run,
                        item.target_id,
                        item.logical_refresh_id,
                        item.ordinal,
                    ),
                )
                cursor.execute(
                    """
                    UPDATE fbref_control.page_frontier
                    SET state = CASE
                            WHEN state = 'fetched' THEN 'queued'
                            ELSE state
                        END,
                        updated_at = clock_timestamp()
                    WHERE target_id = %s
                    """,
                    (item.target_id,),
                )
                if cursor.rowcount != 1:
                    raise StateConflict(f"Target {item.target_id} was lost")
                inserted += 1
        return inserted

    def normalize_current_enrichment(self) -> int:
        """Repair recurring current targets without opening quarantines or leases."""
        values = ", ".join(
            f"('{kind}', '{policy}', {priority}, {hours})"
            for kind, (policy, priority, hours) in CURRENT_ENRICHMENT.items()
        )
        candidate_sql = f"""
            SELECT f.target_id FROM fbref_control.page_frontier f
            JOIN (VALUES {values}) AS desired_filter(page_kind, policy, priority, hours)
              ON desired_filter.page_kind = f.page_kind
            WHERE f.source = 'fbref'
              AND f.page_kind IN ('season', 'season_stats', 'squad')
              AND f.refresh_policy <> 'historical_once'
              AND f.state IN ('queued', 'retry', 'fetched')
              AND (f.refresh_policy, f.priority)
                IS DISTINCT FROM (desired_filter.policy, desired_filter.priority)
        """
        predicate = """
                WHERE frontier.target_id = scope.target_id
                  AND frontier.source = 'fbref'
                  AND frontier.page_kind = desired.page_kind
                  AND frontier.refresh_policy <> 'historical_once'
                  AND frontier.state IN ('queued', 'retry', 'fetched')
                  AND COALESCE(scope.has_current_ownership, false)
                  AND NOT COALESCE(scope.competition_missing, true)
                  AND NOT COALESCE(scope.has_female, false)
                  AND NOT COALESCE(scope.has_unknown, true)
                  AND NOT COALESCE(scope.inactive_competition, true)
                  AND NOT COALESCE(scope.invalid_season, true)
                  AND (frontier.page_kind <> 'squad' OR
                       frontier.canonical_url !~ '/(matchlogs|goallogs|history|wages)(/|$)')
                  AND NOT EXISTS (
                    SELECT 1 FROM fbref_control.run_target member
                    JOIN fbref_control.crawl_run run USING (run_id)
                    WHERE member.target_id = frontier.target_id
                      AND member.status IN ('pending', 'leased', 'retry')
                      AND run.status IN ('pending', 'running')
                  )
                  AND (frontier.refresh_policy, frontier.priority)
                    IS DISTINCT FROM (desired.policy, desired.priority)
        """
        with self._transaction() as cursor:
            if self._summary_rollup_ready(cursor):
                scope_sql = _summary_scope_cte_for_candidates(
                    candidate_sql, include_canonical_scope=True
                ) + f", desired(page_kind, policy, priority, hours) AS (VALUES {values}) "
            else:
                scope_sql = _frontier_scope_cte_for_candidates(
                    """
            SELECT f.target_id FROM fbref_control.page_frontier f
            WHERE f.page_kind IN ('season', 'season_stats', 'squad')
              AND f.refresh_policy <> 'historical_once'
              AND f.state IN ('queued', 'retry', 'fetched')
        """
                ) + f", desired(page_kind, policy, priority, hours) AS (VALUES {values}) "
            cursor.execute(
                scope_sql + """
                SELECT frontier.target_id FROM fbref_control.page_frontier AS frontier,
                  desired, scope_rollup AS scope
                """ + predicate + " ORDER BY frontier.target_id FOR UPDATE OF frontier SKIP LOCKED"
            )
            target_ids = [row["target_id"] for row in _fetchall(cursor)]
            if not target_ids:
                return 0
            # Admission fences the same frontier row. Recheck membership in a
            # new command snapshot after acquiring that fence, as due admission
            # does, so a concurrent cohort cannot be normalized underneath it.
            cursor.execute(
                scope_sql + """
                UPDATE fbref_control.page_frontier AS frontier
                SET refresh_policy = desired.policy, priority = desired.priority,
                    updated_at = clock_timestamp()
                FROM desired, scope_rollup AS scope
                """ + predicate + " AND frontier.target_id = ANY(%s::text[])",
                (target_ids,),
            )
            updated = cursor.rowcount
            self._refresh_scope_summaries(cursor, target_ids)
            return updated

    def create_due_run_cohort(
        self,
        run_id: object,
        *,
        page_kinds: Optional[Sequence[str]] = None,
        refresh_policies: Optional[Sequence[str]] = None,
        limit: int = 25,
    ) -> list[CohortTarget]:
        """Atomically select a due shard and assign stable refresh identities."""
        run = _uuid(run_id, "run_id")
        normalized_limit = int(limit)
        if not 1 <= normalized_limit <= 25:
            raise ValueError("limit must be between 1 and 25")
        kinds = None
        if page_kinds is not None:
            kinds = sorted({_text(kind, "page_kind") for kind in page_kinds})
            if not kinds:
                return []
        policies = None
        if refresh_policies is not None:
            policies = sorted(
                {_text(policy, "refresh_policy") for policy in refresh_policies}
            )
            if not policies:
                return []
        if (policies is not None and "historical_once" not in policies
                and set(policies) & {"daily", "weekly", "monthly", "six_hourly"}):
            self.normalize_current_enrichment()
        # Admission tiers keep the publication spine ahead of an arbitrarily
        # old enrichment backlog.  In particular, a newly discovered current
        # match must not need a previous fetch before it becomes critical.
        # The escape hatch above the match drain is deliberate: a spine page
        # that is overdue by more than a whole freshness SLA has stopped
        # discovering the very matches the drain feeds on, so it preempts it.
        cohort = []
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status, metadata FROM fbref_control.crawl_run
                WHERE run_id = %s FOR UPDATE
                """,
                (run,),
            )
            crawl_run = _fetchone(cursor)
            if crawl_run is None or crawl_run["status"] not in {"pending", "running"}:
                raise StateConflict(f"Run {run} cannot accept a due cohort")
            candidate_sql = """        SELECT candidate_frontier.target_id
        FROM fbref_control.page_frontier AS candidate_frontier
        WHERE (
                candidate_frontier.state IN ('queued', 'retry')
                OR (
                    candidate_frontier.state = 'fetched'
                    AND candidate_frontier.next_fetch_at IS NOT NULL
                    AND candidate_frontier.next_fetch_at <= clock_timestamp()
                )
            )
          AND (candidate_frontier.next_fetch_at IS NULL
               OR candidate_frontier.next_fetch_at <= clock_timestamp())
          AND (candidate_frontier.retry_after IS NULL
               OR candidate_frontier.retry_after <= clock_timestamp())
          AND (%s::text[] IS NULL
               OR candidate_frontier.page_kind = ANY(%s::text[]))
          AND (%s::text[] IS NULL
               OR candidate_frontier.refresh_policy = ANY(%s::text[]))"""
            candidate_params: tuple = ()
            use_summary: Optional[bool] = None
            metadata = crawl_run.get("metadata")
            if isinstance(metadata, Mapping) and "history_campaign" in metadata:
                # A history campaign pins whole seasons, and its per-row
                # ``history_seasons`` fence in ``eligible`` costs minutes over
                # every due historical page (#1958).  Resolve the same
                # membership once instead: a target belongs to a pinned season
                # through its own ``source_ids`` or a provenance edge, under the
                # canonical season id or one of its aliases.  This candidate set
                # must stay a superset of that fence.
                pinned_seasons = sorted({
                    (str(item["competition_id"]), str(item["season_id"]))
                    for item in (metadata.get("history_seasons") or ())
                    if isinstance(item, Mapping)
                    and item.get("competition_id") is not None
                    and item.get("season_id") is not None
                })
                if not pinned_seasons:
                    # No pinned season means no target can satisfy the fence.
                    return []
                use_summary = self._summary_rollup_ready(cursor)
                if use_summary:
                    candidate_sql = """        SELECT candidate_frontier.target_id
        FROM fbref_control.page_frontier AS candidate_frontier
        JOIN fbref_control.page_scope_summary AS candidate_summary
          ON candidate_summary.target_id = candidate_frontier.target_id
        WHERE (
                candidate_frontier.state IN ('queued', 'retry')
                OR (
                    candidate_frontier.state = 'fetched'
                    AND candidate_frontier.next_fetch_at IS NOT NULL
                    AND candidate_frontier.next_fetch_at <= clock_timestamp()
                )
            )
          AND (candidate_frontier.next_fetch_at IS NULL
               OR candidate_frontier.next_fetch_at <= clock_timestamp())
          AND (candidate_frontier.retry_after IS NULL
               OR candidate_frontier.retry_after <= clock_timestamp())
          AND (%s::text[] IS NULL
               OR candidate_frontier.page_kind = ANY(%s::text[]))
          AND (%s::text[] IS NULL
               OR candidate_frontier.refresh_policy = ANY(%s::text[]))
          AND EXISTS (
              SELECT 1
              FROM unnest(%s::text[], %s::text[]) AS pin(competition_id, season_id)
              WHERE candidate_summary.scopes @> jsonb_build_array(
                  jsonb_build_object(
                      'competition_id', pin.competition_id,
                      'season_id', pin.season_id
                  )
              )
          )"""
                    candidate_params = (
                        [competition_id for competition_id, _ in pinned_seasons],
                        [season_id for _, season_id in pinned_seasons],
                    )
                else:
                    cursor.execute(
                        "SELECT competition_id, alias FROM fbref_control.season_alias "
                        "WHERE source = 'fbref' "
                        "AND (competition_id, season_id) IN "
                        "(SELECT * FROM unnest(%s::text[], %s::text[]))",
                        (
                            [competition_id for competition_id, _ in pinned_seasons],
                            [season_id for _, season_id in pinned_seasons],
                        ),
                    )
                    key_pairs = sorted(
                        set(pinned_seasons)
                        | {
                            (str(row["competition_id"]), str(row["alias"]))
                            for row in _fetchall(cursor)
                        }
                    )
                    key_cids = [competition_id for competition_id, _ in key_pairs]
                    key_sids = [season_id for _, season_id in key_pairs]
                    candidate_sql = """        SELECT DISTINCT candidate_frontier.target_id
        FROM (
            SELECT f.target_id
            FROM fbref_control.page_frontier AS f
            JOIN unnest(%s::text[], %s::text[]) AS pin(competition_id, season_key)
              ON f.source = 'fbref'
             AND f.source_ids ->> 'competition_id' = pin.competition_id
             AND f.source_ids ->> 'season_id' = pin.season_key
            UNION
            SELECT e.child_target_id AS target_id
            FROM fbref_control.frontier_provenance AS e
            JOIN unnest(%s::text[], %s::text[]) AS pin(competition_id, season_key)
              ON e.carried_competition_id = pin.competition_id
             AND e.carried_season_id = pin.season_key
        ) AS pinned_targets
        JOIN fbref_control.page_frontier AS candidate_frontier
          ON candidate_frontier.target_id = pinned_targets.target_id
        WHERE (
                candidate_frontier.state IN ('queued', 'retry')
                OR (
                    candidate_frontier.state = 'fetched'
                    AND candidate_frontier.next_fetch_at IS NOT NULL
                    AND candidate_frontier.next_fetch_at <= clock_timestamp()
                )
            )
          AND (candidate_frontier.next_fetch_at IS NULL
               OR candidate_frontier.next_fetch_at <= clock_timestamp())
          AND (candidate_frontier.retry_after IS NULL
               OR candidate_frontier.retry_after <= clock_timestamp())
          AND (%s::text[] IS NULL
               OR candidate_frontier.page_kind = ANY(%s::text[]))
          AND (%s::text[] IS NULL
               OR candidate_frontier.refresh_policy = ANY(%s::text[]))"""
                    candidate_params = (key_cids, key_sids, key_cids, key_sids)
            if use_summary is None:
                use_summary = self._summary_rollup_ready(cursor)
            if use_summary:
                scope_cte_sql = _summary_scope_cte_for_candidates(
                    candidate_sql, include_canonical_scope=True
                )
                if isinstance(metadata, Mapping) and "history_campaign" in metadata:
                    filter_params = (kinds, kinds, policies, policies, *candidate_params)
                else:
                    filter_params = (kinds, kinds, policies, policies)
            else:
                scope_cte_sql = _frontier_scope_cte_for_candidates(candidate_sql)
                filter_params = (*candidate_params, kinds, kinds, policies, policies)
            cursor.execute(
                scope_cte_sql
                + f"""
                , sla(page_kind, sla_seconds) AS (
                    VALUES {_PAGE_KIND_SLA_VALUES}
                )
                , eligible AS MATERIALIZED (
                  SELECT frontier.target_id, frontier.page_kind,
                         frontier.last_fetched_at, frontier.created_at,
                         frontier.priority, frontier.next_fetch_at,
                         COALESCE(
                           frontier.retry_after,
                           frontier.next_fetch_at,
                           frontier.last_fetched_at,
                           frontier.created_at
                         ) AS due_at,
                         CASE
                           WHEN frontier.page_kind IN ('season', 'season_stats', 'squad')
                            AND frontier.refresh_policy <> 'historical_once'
                             THEN 5
                           WHEN frontier.page_kind = 'competition_index'
                             THEN 0
                           WHEN frontier.page_kind = ANY(%s::text[])
                            AND frontier.refresh_policy <> 'historical_once'
                            AND COALESCE(
                                  frontier.retry_after,
                                  frontier.next_fetch_at,
                                  frontier.last_fetched_at,
                                  frontier.created_at
                                ) < clock_timestamp()
                                    - (sla.sla_seconds * interval '1 second')
                             THEN 1
                           WHEN frontier.page_kind = 'match'
                            AND frontier.refresh_policy <> 'historical_once'
                            AND COALESCE(scope.has_current_season, false)
                             THEN 2
                           WHEN frontier.page_kind = ANY(%s::text[])
                            AND frontier.refresh_policy <> 'historical_once'
                             THEN 3
                           WHEN frontier.page_kind = ANY(%s::text[])
                            AND frontier.refresh_policy <> 'historical_once'
                             THEN 4
                           ELSE 5
                         END AS admission_tier,
                         row_number() OVER (
                           PARTITION BY (frontier.page_kind IN ('season', 'season_stats', 'squad')
                             AND frontier.refresh_policy <> 'historical_once')
                           ORDER BY frontier.priority DESC,
                             COALESCE(frontier.retry_after, frontier.next_fetch_at,
                               frontier.last_fetched_at, frontier.created_at), frontier.target_id
                         ) AS kind_ordinal,
                         (frontier.page_kind IN ('season', 'season_stats', 'squad')
                           AND frontier.refresh_policy <> 'historical_once') AS enrichment
                  FROM fbref_control.page_frontier AS frontier
                  JOIN scope_candidates AS cohort_candidate
                    ON cohort_candidate.target_id = frontier.target_id
                  LEFT JOIN scope_rollup AS scope
                    ON scope.target_id = frontier.target_id
                  LEFT JOIN sla
                    ON sla.page_kind = frontier.page_kind
                  WHERE (
                        frontier.state IN ('queued', 'retry')
                        OR (
                            frontier.state = 'fetched'
                            AND frontier.next_fetch_at IS NOT NULL
                            AND frontier.next_fetch_at <= clock_timestamp()
                        )
                    )
                  AND (frontier.page_kind <> 'squad' OR frontier.canonical_url !~ '/(matchlogs|goallogs|history|wages)(/|$)')
                  AND (frontier.next_fetch_at IS NULL
                       OR frontier.next_fetch_at <= clock_timestamp())
                  AND (frontier.retry_after IS NULL
                       OR frontier.retry_after <= clock_timestamp())
                  AND (%s::text[] IS NULL
                       OR frontier.page_kind = ANY(%s::text[]))
                  AND (%s::text[] IS NULL
                       OR frontier.refresh_policy = ANY(%s::text[]))
                  AND (
                    frontier.page_kind = 'competition_index'
                    OR (
                      scope.scope_count > 0
                      AND NOT COALESCE(scope.competition_missing, true)
                      AND NOT COALESCE(scope.has_female, false)
                      AND NOT COALESCE(scope.has_unknown, true)
                      AND NOT COALESCE(scope.inactive_competition, true)
                      AND NOT COALESCE(scope.invalid_season, true)
                      AND (
                        COALESCE(scope.has_competition_scope, false)
                        OR COALESCE(scope.has_current_season, false)
                        OR frontier.refresh_policy = 'historical_once'
                      )
                    )
                  )
                  AND (
                    NOT EXISTS (SELECT 1 FROM fbref_control.crawl_run campaign_run
                      WHERE campaign_run.run_id=%s AND campaign_run.metadata ? 'history_campaign')
                    OR EXISTS (
                      SELECT 1 FROM canonical_scope selected_scope
                      JOIN fbref_control.crawl_run campaign_run ON campaign_run.run_id=%s
                      CROSS JOIN LATERAL jsonb_array_elements(campaign_run.metadata->'history_seasons') selected
                      WHERE selected_scope.target_id=frontier.target_id
                        AND strpos(frontier.canonical_url,'#superseded:')=0
                        AND selected_scope.competition_id=selected->>'competition_id'
                        AND selected_scope.season_id=selected->>'season_id'
                    )
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM fbref_control.run_target AS existing
                      WHERE existing.run_id = %s
                        AND existing.target_id = frontier.target_id
                  )
                  AND NOT EXISTS (
                      SELECT 1
                      FROM fbref_control.run_target AS outstanding
                      JOIN fbref_control.crawl_run AS outstanding_run
                        ON outstanding_run.run_id = outstanding.run_id
                      WHERE outstanding.target_id = frontier.target_id
                        AND outstanding.status IN (
                            'pending', 'leased', 'retry'
                        )
                        AND outstanding_run.status IN ('pending', 'running')
                  )
                )
                SELECT frontier.target_id
                FROM eligible
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = eligible.target_id
                WHERE NOT eligible.enrichment OR eligible.kind_ordinal <= {normalized_limit // 4}
                   OR NOT EXISTS (SELECT 1 FROM eligible urgent WHERE urgent.admission_tier < 5)
                ORDER BY eligible.admission_tier,
                         CASE WHEN eligible.enrichment THEN frontier.priority ELSE 0 END DESC,
                         eligible.due_at,
                         frontier.priority DESC,
                         frontier.created_at,
                         frontier.target_id
                LIMIT %s
                FOR UPDATE OF frontier SKIP LOCKED
                """,
                (
                    *filter_params,
                    [kind for kind in DISCOVERY_SPINE_PAGE_KINDS if kind != "season"],
                    [kind for kind in DISCOVERY_SPINE_PAGE_KINDS if kind != "season"],
                    list(OTHER_PUBLICATION_CRITICAL_PAGE_KINDS),
                    kinds,
                    kinds,
                    policies,
                    policies,
                    run,
                    run,
                    run,
                    normalized_limit,
                ),
            )
            candidates = _fetchall(cursor)
            cursor.execute(
                """
                SELECT COALESCE(max(ordinal), -1) + 1 AS next_ordinal
                FROM fbref_control.run_target WHERE run_id = %s
                """,
                (run,),
            )
            next_ordinal = int(_fetchone(cursor)["next_ordinal"])
            accepted_offset = 0
            for candidate in candidates:
                target_id = str(candidate["target_id"])
                # The candidate CTE is evaluated before its frontier row is
                # locked.  A competing run may have committed membership in
                # that narrow interval, so recheck while this transaction now
                # owns the target's frontier fence.
                cursor.execute(
                    """
                    SELECT outstanding.run_id
                    FROM fbref_control.run_target AS outstanding
                    JOIN fbref_control.crawl_run AS outstanding_run
                      ON outstanding_run.run_id = outstanding.run_id
                    WHERE outstanding.target_id = %s
                      AND outstanding.status IN (
                          'pending', 'leased', 'retry'
                      )
                      AND outstanding_run.status IN ('pending', 'running')
                    LIMIT 1
                    """,
                    (target_id,),
                )
                if _fetchone(cursor) is not None:
                    continue
                item = CohortTarget(
                    target_id=target_id,
                    logical_refresh_id=make_logical_refresh_id(run, target_id),
                    ordinal=next_ordinal + accepted_offset,
                )
                cursor.execute(
                    """
                    INSERT INTO fbref_control.run_target (
                        run_id, target_id, logical_refresh_id, ordinal
                    ) VALUES (%s, %s, %s, %s)
                    """,
                    (
                        run,
                        item.target_id,
                        item.logical_refresh_id,
                        item.ordinal,
                    ),
                )
                cursor.execute(
                    """
                    UPDATE fbref_control.page_frontier
                    SET state = 'queued', updated_at = clock_timestamp()
                    WHERE target_id = %s
                    """,
                    (item.target_id,),
                )
                cohort.append(item)
                accepted_offset += 1
        return cohort

    @staticmethod
    def _target_counts(cursor, run: str) -> dict[str, int]:
        """Count this run's targets by status - one grouped statement."""
        cursor.execute(
            """
            SELECT status, count(*) AS count
            FROM fbref_control.run_target
            WHERE run_id = %s GROUP BY status ORDER BY status
            """,
            (run,),
        )
        return {
            str(row["status"]): int(row["count"]) for row in _fetchall(cursor)
        }

    def count_skipped_enrichment(self, run_id: object, target_ids: Sequence[str]) -> int:
        """Confirm deliberate hand-back between admission and the first claim."""
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT count(*) AS count FROM fbref_control.run_target member
                JOIN fbref_control.page_frontier page USING (target_id)
                WHERE member.run_id = %s AND member.target_id = ANY(%s::text[])
                  AND member.status = 'skipped'
                  AND page.page_kind IN ('season', 'season_stats', 'squad')
                  AND page.refresh_policy <> 'historical_once'
                  AND page.state IN ('queued', 'retry')
                """, (_uuid(run_id, "run_id"), list(target_ids)),
            )
            return int(_fetchone(cursor)["count"])

    def get_run_target_counts(self, run_id: object) -> dict[str, int]:
        """Return the run's target counts by status without the full summary.

        ``fetch_wave`` needs nothing else from ``get_run_summary`` when a claim
        comes back empty, and the summary drags the full-frontier scope rollup
        through the hot path of every batch (#1319).
        """
        run = _uuid(run_id, "run_id")
        with self._transaction() as cursor:
            return self._target_counts(cursor, run)

    def record_deferred_parse_observations(
        self, run_id: object, observations: Sequence[Mapping[str, Any]]
    ) -> None:
        """Carry bounded, still-failed live observations across a deadline.

        Lock the source run and observations together. Raw and processing state
        stay intact for lane recovery; only this run's validation is exempted.
        """
        run = _uuid(run_id, "run_id")
        if not 1 <= len(observations) <= 25:
            raise StateConflict(
                "Deferred parse carryover must contain 1..25 observations"
            )
        with self._transaction() as cursor:
            cursor.execute(
                "SELECT status, run_type, metadata FROM fbref_control.crawl_run "
                "WHERE run_id = %s FOR UPDATE",
                (run,),
            )
            source = _fetchone(cursor)
            if source is None or source["run_type"] not in _RECOVERY_RUN_TYPES:
                raise StateConflict("Only live runs can carry deferred parses")
            metadata = _json_mapping(
                source.get("metadata") or {}, "crawl run metadata"
            )
            if metadata.get("acceptance_profile") or metadata.get("acceptance_replay"):
                raise StateConflict("Acceptance runs cannot carry deferred parses")
            installed = list(metadata.get("deferred_parse_observations") or [])
            carried = list(installed)
            for item in sorted(
                observations, key=lambda row: row["logical_refresh_id"]
            ):
                evidence = dict(item)
                evidence["run_id"] = run
                if evidence.get("reason") != "deadline_after_transient_trino_failure":
                    raise StateConflict("Unknown deferred parse reason")
                if "deferred_errors" in evidence:
                    errors = evidence["deferred_errors"]
                    if (
                        not isinstance(errors, list)
                        or not 1 <= len(errors) <= _MAX_DEFERRED_PARSE_ERRORS
                        or any(
                            not isinstance(error, Mapping)
                            or set(error) != {"error_class", "error_message"}
                            or not all(
                                isinstance(value, str)
                                for value in error.values()
                            )
                            for error in errors
                        )
                        or dict(errors[-1]) != {
                            "error_class": evidence["error_class"],
                            "error_message": evidence["error_message"],
                        }
                    ):
                        raise StateConflict("Invalid deferred parse errors")
                cursor.execute(
                    """
                    SELECT observed.status, observed.error_class,
                           observed.error_message,
                           extract(epoch from observed.updated_at)::text AS failed_updated_at
                    FROM fbref_control.fetch_attempt AS attempt
                    JOIN fbref_control.observation_processing AS observed
                      ON observed.logical_refresh_id = attempt.logical_refresh_id
                     AND observed.target_id = attempt.target_id
                     AND observed.content_hash = attempt.content_hash
                    WHERE attempt.run_id = %s AND attempt.attempt_id = %s
                      AND attempt.logical_refresh_id = %s
                      AND attempt.target_id = %s AND attempt.content_hash = %s
                      AND attempt.raw_manifest_key = %s
                      AND attempt.status = 'succeeded'
                      AND observed.parser_version = %s
                      AND observed.typed_parser_version = %s
                      AND observed.stateful_parser_version = %s
                    FOR UPDATE OF observed
                    """,
                    (
                        run,
                        evidence["attempt_id"],
                        evidence["logical_refresh_id"],
                        evidence["target_id"],
                        evidence["content_hash"],
                        evidence["raw_manifest_key"],
                        evidence["parser_version"],
                        evidence["typed_parser_version"],
                        evidence["stateful_parser_version"],
                    ),
                )
                observed = _fetchone(cursor)
                if observed is not None and observed["status"] == "succeeded":
                    continue  # A later wave/recovery already completed this raw.
                if (
                    observed is None
                    or observed["status"] != "failed"
                    or observed["error_class"] != evidence["error_class"]
                    or observed["error_message"] != evidence["error_message"]
                ):
                    raise StateConflict("Deferred observation changed before carryover")
                evidence["failed_updated_at"] = observed["failed_updated_at"]
                if evidence in carried:
                    continue
                if source["status"] != "running":
                    raise StateConflict("Deferred parses require a running source run")
                # A retry can fail identically with a new observation timestamp.
                # Replace its previous fence instead of accumulating exemptions.
                carried = [
                    row for row in carried
                    if {
                        key: value for key, value in row.items()
                        if key != "failed_updated_at"
                    } != {
                        key: value for key, value in evidence.items()
                        if key != "failed_updated_at"
                    }
                ]
                carried.append(evidence)
            if len(carried) > 25:
                raise StateConflict("Too many deferred parse observations")
            if carried != installed:
                cursor.execute(
                    "UPDATE fbref_control.crawl_run "
                    "SET metadata = metadata || %s::jsonb, updated_at = clock_timestamp() "
                    "WHERE run_id = %s",
                    (_json({"deferred_parse_observations": carried}), run),
                )
                if cursor.rowcount != 1:
                    raise StateConflict("Deferred parse run disappeared")

    def get_run_summary(
        self,
        run_id: object,
        *,
        parser_version: Optional[object] = None,
        typed_parser_version: Optional[object] = None,
        stateful_parser_version: Optional[object] = None,
        raw_processing_sla_seconds: int = 86_400,
    ) -> Optional[dict]:
        """Return compact budget/target/attempt/dataset counts for DAG gates.

        Supplying all parser versions scopes validation to the per-observation
        fence.  The unversioned form remains available to diagnostic and
        one-off remediation callers that predate that fence.
        """
        run = _uuid(run_id, "run_id")
        supplied_versions = (
            parser_version,
            typed_parser_version,
            stateful_parser_version,
        )
        if any(value is not None for value in supplied_versions) and not all(
            value is not None for value in supplied_versions
        ):
            raise ValueError("all parser versions must be supplied together")
        parser = (
            None
            if parser_version is None
            else _text(parser_version, "parser_version")
        )
        typed_parser = (
            None
            if typed_parser_version is None
            else _text(typed_parser_version, "typed_parser_version")
        )
        stateful_parser = (
            None
            if stateful_parser_version is None
            else _text(stateful_parser_version, "stateful_parser_version")
        )
        raw_sla = int(raw_processing_sla_seconds)
        if raw_sla <= 0:
            raise ValueError("raw_processing_sla_seconds must be positive")
        with self._transaction() as cursor:
            cursor.execute(
                "SELECT * FROM fbref_control.crawl_run WHERE run_id = %s",
                (run,),
            )
            summary = _fetchone(cursor)
            if summary is None:
                return None
            # Keep summary aggregates off Postgres dynamic shared memory
            # (/dev/shm is 64 MiB by default in Docker containers; Parallel Hash
            # over page_frontier x page_scope_summary overflows it with DiskFull).
            cursor.execute("SET LOCAL max_parallel_workers_per_gather = 0")
            summary_run_type = str(summary.get("run_type") or "").casefold()
            if summary_run_type in _RECOVERY_RUN_TYPES:
                recovery_lane_run_type: Optional[str] = summary_run_type
            elif summary_run_type in {"replay", "publication"}:
                # Replay selects one explicit source run, while publication is
                # a zero-budget generation record. Neither owns an autonomous
                # current/backfill recovery lane.
                recovery_lane_run_type = None
            else:
                raise StateConflict(
                    "crawl run_type must be current, backfill, replay, or "
                    "publication"
                )
            metadata = _json_mapping(
                summary.get("metadata") or {}, "crawl run metadata"
            )
            deferred = [
                row
                for row in metadata.get("deferred_parse_observations", [])
                if recovery_lane_run_type is not None
                and not metadata.get("acceptance_profile")
                and not metadata.get("acceptance_replay")
                and parser is not None
                and row.get("run_id") == run
                and row.get("parser_version") == parser
                and row.get("typed_parser_version") == typed_parser
                and row.get("stateful_parser_version") == stateful_parser
            ]
            deferred_json = json.dumps(deferred)
            deferred_manifest_sql = _DEFERRED_PARSE_ATTEMPT_SQL.replace(
                "carried.status = 'failed'",
                "carried.status = 'failed' "
                # A manifest keeps the error of the wave that wrote it; the
                # card lists every deferred error of this raw (#1915).
                "AND EXISTS (SELECT 1 "
                "FROM jsonb_array_elements(%s::jsonb) AS card(value) "
                "CROSS JOIN LATERAL jsonb_array_elements(coalesce("
                "card.value -> 'deferred_errors', "
                "jsonb_build_array(jsonb_build_object("
                "'error_class', card.value ->> 'error_class', "
                "'error_message', card.value ->> 'error_message')))) "
                "AS deferred_error(value) "
                "WHERE card.value ->> 'run_id' = attempt.run_id::text "
                "AND card.value ->> 'attempt_id' = attempt.attempt_id::text "
                "AND card.value ->> 'logical_refresh_id' = "
                "attempt.logical_refresh_id::text "
                "AND card.value ->> 'target_id' = attempt.target_id "
                "AND card.value ->> 'content_hash' = attempt.content_hash "
                "AND card.value ->> 'raw_manifest_key' = attempt.raw_manifest_key "
                "AND card.value ->> 'parser_version' = carried.parser_version "
                "AND card.value ->> 'typed_parser_version' = "
                "carried.typed_parser_version "
                "AND card.value ->> 'stateful_parser_version' = "
                "carried.stateful_parser_version "
                "AND card.value ->> 'failed_updated_at' = "
                "extract(epoch from carried.updated_at)::text "
                "AND deferred_error.value ->> 'error_class' = manifest.error_class "
                "AND deferred_error.value ->> 'error_message' = "
                "left(manifest.error_message, 2000)) "
                "AND ((manifest.dataset = '__page__' "
                "AND manifest.parser_version = carried.parser_version) "
                "OR (manifest.dataset LIKE 'typed:%%' "
                "AND manifest.parser_version = carried.typed_parser_version "
                "AND manifest.parse_status = 'succeeded' "
                "AND manifest.persistence_status = 'failed'))",
            )
            summary["deferred_parse_observation_count"] = len(deferred)
            summary["deferred_parse_observations"] = deferred
            summary["target_counts"] = self._target_counts(cursor, run)
            cursor.execute(
                """
                SELECT frontier.page_kind, count(*) AS count
                FROM fbref_control.run_target AS target
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = target.target_id
                WHERE target.run_id = %s
                GROUP BY frontier.page_kind
                ORDER BY frontier.page_kind
                """,
                (run,),
            )
            summary["cohort_page_kind_counts"] = {
                str(row["page_kind"]): int(row["count"])
                for row in _fetchall(cursor)
            }
            cursor.execute(
                """
                SELECT CASE
                         WHEN frontier.page_kind = 'season_stats'
                           THEN 'season_stats:' || COALESCE(
                             frontier.source_ids ->> 'stat_route', 'unknown'
                           )
                         ELSE frontier.page_kind
                       END AS route,
                       count(*) AS count
                FROM fbref_control.run_target AS target
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = target.target_id
                WHERE target.run_id = %s
                GROUP BY route
                ORDER BY route
                """,
                (run,),
            )
            summary["cohort_route_counts"] = {
                str(row["route"]): int(row["count"])
                for row in _fetchall(cursor)
            }
            cursor.execute(
                """
                SELECT
                    count(*) FILTER (
                        WHERE season.is_current
                          AND frontier.refresh_policy <> 'historical_once'
                    )
                        AS current_pending_match_count,
                    count(*) FILTER (
                        WHERE NOT season.is_current
                          AND frontier.refresh_policy = 'historical_once'
                    ) AS historical_pending_match_count
                FROM fbref_control.page_frontier AS frontier
                JOIN fbref_control.competition_registry AS competition
                  ON competition.source = frontier.source
                 AND competition.competition_id =
                     frontier.source_ids ->> 'competition_id'
                JOIN fbref_control.season_registry AS season
                  ON season.source = frontier.source
                 AND season.competition_id = competition.competition_id
                 AND season.season_id =
                     frontier.source_ids ->> 'season_id'
                WHERE frontier.source = 'fbref'
                  AND frontier.page_kind = 'match'
                  AND (
                    frontier.state IN ('queued', 'retry', 'leased')
                    OR (
                      frontier.state = 'fetched'
                      AND frontier.next_fetch_at IS NOT NULL
                      AND frontier.next_fetch_at <= clock_timestamp()
                    )
                  )
                  AND competition.gender = 'male'
                  AND competition.crawl_state = 'active'
                  AND competition.lifecycle_state IN (
                      'present', 'missing_once'
                  )
                  AND competition.present
                  AND season.lifecycle_state = 'present'
                  AND season.present
                """
            )
            pending_matches = _fetchone(cursor)
            current_pending = int(
                0
                if pending_matches is None
                else pending_matches.get("current_pending_match_count") or 0
            )
            historical_pending = int(
                0
                if pending_matches is None
                else pending_matches.get("historical_pending_match_count") or 0
            )
            # Compatibility key consumed by the existing hard gate.  It now
            # deliberately describes only the current registry snapshot.
            summary["promotion_pending_match_count"] = current_pending
            summary["current_pending_match_count"] = current_pending
            summary["historical_pending_match_count"] = historical_pending
            cursor.execute(
                """
                SELECT frontier.target_id,
                       frontier.source_ids ->> 'competition_id'
                           AS competition_id,
                       frontier.source_ids ->> 'season_id' AS season_id,
                       frontier.state, frontier.last_error_class,
                       left(frontier.last_error_message, 500)
                           AS last_error_message
                FROM fbref_control.page_frontier AS frontier
                JOIN fbref_control.competition_registry AS competition
                  ON competition.source = frontier.source
                 AND competition.competition_id =
                     frontier.source_ids ->> 'competition_id'
                JOIN fbref_control.season_registry AS season
                  ON season.source = frontier.source
                 AND season.competition_id = competition.competition_id
                 AND season.season_id =
                     frontier.source_ids ->> 'season_id'
                WHERE frontier.source = 'fbref'
                  AND frontier.page_kind = 'match'
                  AND (
                    frontier.state IN ('queued', 'retry', 'leased')
                    OR (
                      frontier.state = 'fetched'
                      AND frontier.next_fetch_at IS NOT NULL
                      AND frontier.next_fetch_at <= clock_timestamp()
                    )
                  )
                  AND competition.gender = 'male'
                  AND competition.crawl_state = 'active'
                  AND competition.lifecycle_state IN (
                      'present', 'missing_once'
                  )
                  AND competition.present
                  AND season.lifecycle_state = 'present'
                  AND season.present
                  AND season.is_current
                  AND frontier.refresh_policy <> 'historical_once'
                ORDER BY frontier.priority DESC,
                         COALESCE(
                           frontier.retry_after,
                           frontier.next_fetch_at,
                           frontier.created_at
                         ),
                         frontier.target_id
                LIMIT %s
                """,
                (_PENDING_MATCH_SAMPLE_LIMIT,),
            )
            summary["current_pending_match_sample"] = [
                {
                    "target_id": str(row["target_id"]),
                    "competition_id": str(row["competition_id"]),
                    "season_id": str(row["season_id"]),
                    "state": str(row["state"]),
                    "last_error_class": row.get("last_error_class"),
                    "last_error_message": row.get("last_error_message"),
                }
                for row in _fetchall(cursor)
            ]
            cursor.execute(
                """
                SELECT status, count(*) AS count
                FROM fbref_control.fetch_attempt
                WHERE run_id = %s GROUP BY status ORDER BY status
                """,
                (run,),
            )
            summary["attempt_counts"] = {
                str(row["status"]): int(row["count"])
                for row in _fetchall(cursor)
            }
            cursor.execute(
                f"""
                SELECT manifest.validation_status AS status, count(*) AS count
                FROM fbref_control.dataset_manifest AS manifest
                JOIN fbref_control.fetch_attempt AS attempt
                  ON attempt.target_id = manifest.target_id
                 AND attempt.content_hash = manifest.content_hash
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = attempt.target_id
                WHERE attempt.run_id = %s AND attempt.status = 'succeeded'
                  AND frontier.state <> 'quarantined'
                  AND NOT (
                    manifest.validation_status = 'failed'
                    AND ({deferred_manifest_sql})
                  )
                  AND NOT (
                    manifest.validation_status = 'failed'
                    AND {_OWNED_MATCH_SHELL_SQL}
                  )
                  AND (
                    %s::text IS NULL
                    OR (
                      manifest.parser_version IN (%s, %s)
                      AND EXISTS (
                        SELECT 1
                        FROM fbref_control.observation_processing AS observed
                        WHERE observed.logical_refresh_id =
                              attempt.logical_refresh_id
                          AND observed.parser_version = %s
                          AND observed.typed_parser_version = %s
                          AND observed.stateful_parser_version = %s
                      )
                    )
                  )
                GROUP BY manifest.validation_status
                ORDER BY manifest.validation_status
                """,
                (
                    run,
                    deferred_json,
                    deferred_json,
                    parser,
                    typed_parser,
                    stateful_parser,
                    parser,
                    parser,
                    typed_parser,
                    parser,
                    typed_parser,
                    stateful_parser,
                ),
            )
            summary["dataset_validation_counts"] = {
                str(row["status"]): int(row["count"])
                for row in _fetchall(cursor)
            }
            cursor.execute(
                f"""
                SELECT count(*) AS count
                FROM (
                    SELECT DISTINCT attempt.target_id, attempt.content_hash
                    FROM fbref_control.fetch_attempt AS attempt
                    JOIN fbref_control.page_frontier AS frontier
                      ON frontier.target_id = attempt.target_id
                    WHERE attempt.run_id = %s
                      AND attempt.status = 'succeeded'
                      AND frontier.state <> 'quarantined'
                      AND NOT ({_DEFERRED_PARSE_ATTEMPT_SQL})
                      AND NOT {_OWNED_MATCH_SHELL_SQL}
                      AND (
                        (
                          %s::text IS NULL
                          AND NOT EXISTS (
                            SELECT 1
                            FROM fbref_control.dataset_manifest AS manifest
                            WHERE manifest.target_id = attempt.target_id
                              AND manifest.content_hash = attempt.content_hash
                              AND manifest.dataset = '__page__'
                              AND manifest.parse_status = 'succeeded'
                              AND manifest.persistence_status = 'succeeded'
                              AND manifest.validation_status = 'succeeded'
                          )
                        )
                        OR (
                          %s::text IS NOT NULL
                          AND NOT EXISTS (
                            SELECT 1
                            FROM fbref_control.observation_processing AS observed
                            WHERE observed.logical_refresh_id =
                                  attempt.logical_refresh_id
                              AND observed.parser_version = %s
                              AND observed.typed_parser_version = %s
                              AND observed.stateful_parser_version = %s
                              AND observed.status = 'succeeded'
                              AND observed.generic_status = 'succeeded'
                              AND observed.typed_status IN (
                                  'succeeded', 'skipped'
                              )
                              AND observed.stateful_status IN (
                                  'succeeded', 'skipped'
                              )
                              AND observed.validation_status = 'succeeded'
                          )
                        )
                      )
                ) AS missing
                """,
                (
                    run,
                    deferred_json,
                    parser,
                    typed_parser,
                    stateful_parser,
                    parser,
                    parser,
                    parser,
                    typed_parser,
                    stateful_parser,
                ),
            )
            missing = _fetchone(cursor)
            summary["unvalidated_target_count"] = int(
                0 if missing is None else missing["count"]
            )

            classified_errors = [
                "budget_exhausted",
                "clearance_failed",
                "clearance_export_failed",
                "hard_transport_policy",
                "http_exception",
                "http_status",
                "empty_body",
                "response_too_large",
                "invalid_encoding",
                "invalid_content_type",
                # A clearance/transport failure names the session, not a
                # surprise: the wave resolves it by re-solving on a fresh proxy
                # and re-claiming the same lease, and the attempt is kept as
                # traffic evidence. Counting it unclassified made the run red
                # for handling a dead proxy exactly as designed (#1122).
                "warm_session_cloudflare",
                "warm_session_connection",
                "warm_session_forbidden",
                "warm_session_rate_limit",
                "warm_session_timeout",
                # Abort bookkeeping stamps in-flight attempts with the classes
                # below (#1102).  They are deliberate run-lifecycle evidence,
                # not unclassified surprises — without them here a resumed run
                # was branded red by the accounting of its own abort.
                "AirflowDagFailure",
                "RunAborted",
                "LiveWavesSubprocessTimeout",
                "LiveWavesSubprocessFailure",
                "LiveWavesResultMissing",
                "LiveWavesExternalInterruption",
            ]
            cursor.execute(
                """
                SELECT frontier.page_kind,
                       COALESCE(sum(attempt.http_request_count) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                       ), 0) AS network_attempts,
                       COALESCE(sum(
                           COALESCE(cardinality(array_positions(
                               attempt.http_status_history, 200
                           )), 0)
                           + COALESCE(cardinality(array_positions(
                               attempt.http_status_history, 304
                           )), 0)
                       ) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                       ), 0) AS warm_http_successes,
                       count(*) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                             AND attempt.status = 'failed'
                       ) AS failed_network_attempts,
                       count(*) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                             AND attempt.status = 'failed'
                             AND (
                                 attempt.error_class IS NULL
                                 OR NOT (
                                     attempt.error_class = ANY(%s::text[])
                                     OR attempt.error_class LIKE 'page_contract_%%'
                                     OR attempt.error_class LIKE 'raw_contract_%%'
                                 )
                             )
                       ) AS unclassified_failures,
                       COALESCE(sum(
                           GREATEST(attempt.http_request_count - 1, 0)
                           + CASE WHEN attempt.attempt_number > 1
                                  THEN 1 ELSE 0 END
                       ) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                       ), 0) AS classified_retries,
                       count(*) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                             AND attempt.attempt_number > 1
                             AND NOT EXISTS (
                                 SELECT 1
                                 FROM fbref_control.fetch_attempt AS prior
                                 WHERE prior.logical_refresh_id =
                                       attempt.logical_refresh_id
                                   AND prior.attempt_number <
                                       attempt.attempt_number
                                   -- 'cancelled' priors are consciously
                                   -- returned-unfetched claims (budget stop
                                   -- / UnfetchedRequeue); a reanimated run
                                   -- re-claiming them (#1102) is not a
                                   -- duplicate paid fetch.
                                   AND prior.status IN (
                                       'failed', 'expired', 'cancelled'
                                   )
                                   AND prior.error_class IS NOT NULL
                             )
                       )
                       + count(*) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                             AND attempt.http_request_count > 1
                             AND (
                               cardinality(attempt.http_status_history) <
                                   attempt.http_request_count - 1
                               OR EXISTS (
                                   SELECT 1
                                   FROM unnest(
                                       attempt.http_status_history[
                                           1:GREATEST(
                                               attempt.http_request_count - 1,
                                               0
                                           )::integer
                                       ]
                                   ) AS retry_status(status)
                                   WHERE retry_status.status NOT IN (
                                       500, 502, 503, 504
                                   )
                               )
                             )
                       ) AS duplicate_fetch_violations,
                       percentile_cont(0.5) WITHIN GROUP (
                           ORDER BY attempt.latency_ms
                       ) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                             AND attempt.http_status IN (200, 304)
                             AND attempt.raw_manifest_key IS NOT NULL
                             AND attempt.latency_ms IS NOT NULL
                       ) AS p50_latency_ms,
                       percentile_cont(0.95) WITHIN GROUP (
                           ORDER BY attempt.latency_ms
                       ) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                             AND attempt.http_status IN (200, 304)
                             AND attempt.raw_manifest_key IS NOT NULL
                             AND attempt.latency_ms IS NOT NULL
                       ) AS p95_latency_ms,
                       percentile_cont(0.5) WITHIN GROUP (
                           ORDER BY attempt.wire_bytes
                       ) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                             AND attempt.http_status IN (200, 304)
                             AND attempt.raw_manifest_key IS NOT NULL
                             AND attempt.wire_bytes IS NOT NULL
                       ) AS p50_http_wire_bytes,
                       percentile_cont(0.95) WITHIN GROUP (
                           ORDER BY attempt.wire_bytes
                       ) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                             AND attempt.http_status IN (200, 304)
                             AND attempt.raw_manifest_key IS NOT NULL
                             AND attempt.wire_bytes IS NOT NULL
                       ) AS p95_http_wire_bytes,
                       percentile_cont(0.5) WITHIN GROUP (
                           ORDER BY attempt.provider_billed_bytes
                       ) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                             AND attempt.http_status IN (200, 304)
                             AND attempt.raw_manifest_key IS NOT NULL
                             AND attempt.provider_billed_bytes IS NOT NULL
                       ) AS p50_provider_billed_bytes,
                       percentile_cont(0.95) WITHIN GROUP (
                           ORDER BY attempt.provider_billed_bytes
                       ) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                             AND attempt.http_status IN (200, 304)
                             AND attempt.raw_manifest_key IS NOT NULL
                             AND attempt.provider_billed_bytes IS NOT NULL
                       ) AS p95_provider_billed_bytes,
                       COALESCE(sum(attempt.wire_bytes) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                       ), 0) AS http_wire_bytes,
                       COALESCE(sum(attempt.decoded_bytes) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                       ), 0)
                           AS decoded_html_bytes,
                       COALESCE(sum(attempt.compressed_bytes) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                       ), 0)
                           AS compressed_raw_bytes,
                       sum(attempt.provider_billed_bytes) FILTER (
                           WHERE attempt.reservation_id IS NOT NULL
                       )
                           AS provider_billed_bytes
                FROM fbref_control.fetch_attempt AS attempt
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = attempt.target_id
                WHERE attempt.run_id = %s
                GROUP BY frontier.page_kind
                ORDER BY frontier.page_kind
                """,
                (classified_errors, run),
            )
            traffic_by_kind = {}
            for row in _fetchall(cursor):
                attempts = int(row["network_attempts"] or 0)
                successes = int(row["warm_http_successes"] or 0)
                traffic_by_kind[str(row["page_kind"])] = {
                    **row,
                    "network_attempts": attempts,
                    "warm_http_successes": successes,
                    "warm_http_success_rate": (
                        None if attempts == 0 else successes / attempts
                    ),
                }
            summary["traffic_by_page_kind"] = traffic_by_kind
            summary["traffic_totals"] = {
                "network_attempts": sum(
                    row["network_attempts"] for row in traffic_by_kind.values()
                ),
                "warm_http_successes": sum(
                    row["warm_http_successes"]
                    for row in traffic_by_kind.values()
                ),
                "failed_network_attempts": sum(
                    int(row["failed_network_attempts"] or 0)
                    for row in traffic_by_kind.values()
                ),
                "unclassified_failures": sum(
                    int(row["unclassified_failures"] or 0)
                    for row in traffic_by_kind.values()
                ),
                "classified_retries": sum(
                    int(row["classified_retries"] or 0)
                    for row in traffic_by_kind.values()
                ),
                "duplicate_fetch_violations": sum(
                    int(row["duplicate_fetch_violations"] or 0)
                    for row in traffic_by_kind.values()
                ),
            }
            total_attempts = summary["traffic_totals"]["network_attempts"]
            total_successes = summary["traffic_totals"]["warm_http_successes"]
            summary["traffic_totals"]["warm_http_success_rate"] = (
                None
                if total_attempts == 0
                else total_successes / total_attempts
            )
            summary["traffic_totals"]["unclassified_failure_rate"] = (
                0.0
                if total_attempts == 0
                else summary["traffic_totals"]["unclassified_failures"]
                / total_attempts
            )

            cursor.execute(
                """
                SELECT count(*) AS sessions,
                       COALESCE(max(browser_bootstrap_attempts), 0)
                           AS max_bootstraps_per_session,
                       COALESCE(sum(browser_bootstrap_attempts), 0)
                           AS browser_bootstrap_attempts,
                       COALESCE(sum(browser_bootstrap_requests), 0)
                           AS browser_bootstrap_requests,
                       COALESCE(sum(browser_document_bytes), 0)
                           AS browser_document_bytes,
                       COALESCE(sum(browser_asset_bytes), 0)
                           AS browser_asset_bytes,
                       COALESCE(sum(browser_unobserved_bytes), 0)
                           AS browser_unobserved_bytes,
                       COALESCE(sum(http_requests), 0) AS http_requests,
                       COALESCE(sum(http_wire_bytes), 0) AS http_wire_bytes,
                       COALESCE(sum(decoded_html_bytes), 0)
                           AS decoded_html_bytes,
                       COALESCE(sum(compressed_raw_bytes), 0)
                           AS compressed_raw_bytes,
                       sum(provider_billed_bytes) AS provider_billed_bytes
                FROM fbref_control.clearance_session
                WHERE run_id = %s
                """,
                (run,),
            )
            summary["session_metrics"] = _fetchone(cursor) or {}

            cursor.execute(
                """
                SELECT crawl_state, lifecycle_state, count(*) AS count
                FROM fbref_control.competition_registry
                WHERE source = 'fbref'
                GROUP BY crawl_state, lifecycle_state
                ORDER BY crawl_state, lifecycle_state
                """
            )
            summary["competition_coverage"] = _fetchall(cursor)
            cursor.execute(
                """
                SELECT gender, count(*) AS count
                FROM fbref_control.competition_registry
                WHERE source = 'fbref'
                  AND lifecycle_state <> 'disappeared'
                GROUP BY gender
                ORDER BY gender
                """
            )
            registry_gender_counts = {
                "male": 0,
                "female": 0,
                "unknown": 0,
            }
            for row in _fetchall(cursor):
                registry_gender_counts[str(row["gender"])] = int(
                    row["count"] or 0
                )
            summary["registry_gender_counts"] = registry_gender_counts
            summary["unknown_gender_registry_count"] = (
                registry_gender_counts["unknown"]
            )
            cursor.execute(
                """
                SELECT page_kind, state, count(*) AS count,
                       count(*) FILTER (
                           WHERE state IN ('queued', 'retry')
                              OR (
                                  state = 'fetched'
                                  AND next_fetch_at IS NOT NULL
                                  AND next_fetch_at <= clock_timestamp()
                              )
                       ) AS due_count,
                       min(
                           CASE
                             WHEN state = 'retry' THEN retry_after
                             WHEN state = 'fetched' THEN next_fetch_at
                             WHEN state = 'queued' THEN created_at
                             ELSE NULL
                           END
                       ) AS oldest_due_at
                FROM fbref_control.page_frontier
                WHERE source = 'fbref'
                GROUP BY page_kind, state
                ORDER BY page_kind, state
                """
            )
            frontier_sla: dict[str, dict[str, Any]] = {}
            for row in _fetchall(cursor):
                kind = str(row["page_kind"])
                bucket = frontier_sla.setdefault(
                    kind,
                    {
                        "states": {},
                        "total": 0,
                        "due": 0,
                        "oldest_due_at": None,
                    },
                )
                count = int(row["count"] or 0)
                due = int(row["due_count"] or 0)
                bucket["states"][str(row["state"])] = count
                bucket["total"] += count
                bucket["due"] += due
                observed_oldest = row.get("oldest_due_at")
                if observed_oldest is not None and (
                    bucket["oldest_due_at"] is None
                    or observed_oldest < bucket["oldest_due_at"]
                ):
                    bucket["oldest_due_at"] = observed_oldest
            summary["frontier_sla_by_page_kind"] = frontier_sla

            full_scope_cte = self._full_frontier_scope_cte(cursor)
            cursor.execute(
                full_scope_cte
                + f"""
                , sla(page_kind, sla_seconds) AS (
                    VALUES {_PAGE_KIND_SLA_VALUES}
                ), current_scope AS (
                    SELECT frontier.page_kind, frontier.state,
                           frontier.refresh_policy, frontier.created_at,
                           frontier.last_fetched_at, sla.sla_seconds
                    FROM fbref_control.page_frontier AS frontier
                    JOIN sla ON sla.page_kind = frontier.page_kind
                    LEFT JOIN scope_rollup AS scope
                      ON scope.target_id = frontier.target_id
                    WHERE frontier.source = 'fbref'
                      AND (frontier.page_kind NOT IN ('season', 'season_stats', 'squad')
                        OR (frontier.state NOT IN ('quarantined', 'dead', 'skipped')
                          AND frontier.refresh_policy <> 'historical_once'
                          AND (frontier.page_kind <> 'squad' OR frontier.canonical_url
                            !~ '/(matchlogs|goallogs|history|wages)(/|$)')))
                      -- Current runs cannot claim historical one-shot matches.
                      AND NOT (
                        frontier.page_kind = 'match'
                        AND frontier.refresh_policy = 'historical_once'
                      )
                      AND (
                        frontier.page_kind = 'competition_index'
                        OR (
                          scope.scope_count > 0
                          AND NOT COALESCE(
                              scope.competition_missing, true
                          )
                          AND NOT COALESCE(scope.has_female, false)
                          AND NOT COALESCE(scope.has_unknown, true)
                          -- History may crawl a discontinued last edition,
                          -- but that ownership cannot become current SLA debt.
                          -- Activity and current season must share the same
                          -- canonical/provenance scope, not separate witnesses.
                          AND COALESCE(scope.has_current_ownership, false)
                          AND NOT COALESCE(
                              scope.inactive_competition, true
                          )
                          AND NOT COALESCE(scope.invalid_season, true)
                        )
                      )
                ), evaluated_scope AS (
                    SELECT current_scope.*,
                           CASE
                             WHEN page_kind = 'match'
                              AND refresh_policy = 'current_completed_once'
                             THEN (
                               (
                                 state = 'fetched'
                                 AND last_fetched_at IS NOT NULL
                               )
                               OR (
                                 state IN ('queued', 'retry', 'leased')
                                 AND COALESCE(
                                   last_fetched_at, created_at
                                 ) >= clock_timestamp()
                                   - (sla_seconds * interval '1 second')
                               )
                             )
                            ELSE (
                              last_fetched_at IS NOT NULL
                              AND last_fetched_at >= clock_timestamp()
                                - (sla_seconds * interval '1 second')
                            ) OR (
                              last_fetched_at IS NULL
                              AND state IN ('queued', 'retry', 'leased')
                              AND created_at >= clock_timestamp()
                                - (sla_seconds * interval '1 second')
                            )
                           END AS within_sla
                    FROM current_scope
                )
                SELECT page_kind, max(sla_seconds) AS sla_seconds,
                       count(*) AS total_targets,
                       count(*) FILTER (
                           WHERE last_fetched_at IS NULL
                       ) AS never_fetched_targets,
                       count(*) FILTER (WHERE NOT within_sla)
                           AS stale_targets,
                       count(*) FILTER (
                           WHERE NOT within_sla AND last_fetched_at IS NULL
                       ) AS stale_never_fetched_targets,
                       count(*) FILTER (
                           WHERE NOT within_sla AND last_fetched_at IS NOT NULL
                       ) AS aged_targets,
                       count(*) FILTER (WHERE within_sla)
                           AS fresh_targets,
                       min(last_fetched_at) AS oldest_last_fetched_at
                FROM evaluated_scope
                GROUP BY page_kind
                ORDER BY page_kind
                """
            )
            freshness_by_kind = {
                str(row["page_kind"]): {
                    "sla_seconds": int(row["sla_seconds"]),
                    "total_targets": int(row["total_targets"] or 0),
                    "fresh_targets": int(row["fresh_targets"] or 0),
                    "stale_targets": int(row["stale_targets"] or 0),
                    "never_fetched_targets": int(
                        row["never_fetched_targets"] or 0
                    ),
                    "stale_never_fetched_targets": int(
                        row["stale_never_fetched_targets"] or 0
                    ),
                    "aged_targets": int(row["aged_targets"] or 0),
                    "oldest_last_fetched_at": row.get(
                        "oldest_last_fetched_at"
                    ),
                }
                for row in _fetchall(cursor)
            }
            summary["freshness_by_page_kind"] = freshness_by_kind
            freshness_totals = {
                "total_targets": sum(
                    row["total_targets"]
                    for row in freshness_by_kind.values()
                ),
                "fresh_targets": sum(
                    row["fresh_targets"]
                    for row in freshness_by_kind.values()
                ),
                "stale_targets": sum(
                    row["stale_targets"]
                    for row in freshness_by_kind.values()
                ),
                "never_fetched_targets": sum(
                    row["never_fetched_targets"]
                    for row in freshness_by_kind.values()
                ),
                "stale_never_fetched_targets": sum(
                    row["stale_never_fetched_targets"]
                    for row in freshness_by_kind.values()
                ),
                "aged_targets": sum(
                    row["aged_targets"] for row in freshness_by_kind.values()
                ),
            }
            freshness_totals["all_within_sla"] = (
                freshness_totals["stale_targets"] == 0
            )
            summary["current_scope_freshness"] = freshness_totals
            publication_rows = [
                row
                for kind, row in freshness_by_kind.items()
                if kind in PUBLICATION_FRESHNESS_PAGE_KINDS
            ]
            publication_freshness = {
                "total_targets": sum(
                    row["total_targets"] for row in publication_rows
                ),
                "fresh_targets": sum(
                    row["fresh_targets"] for row in publication_rows
                ),
                "stale_targets": sum(
                    row["stale_targets"] for row in publication_rows
                ),
                "never_fetched_targets": sum(
                    row["never_fetched_targets"] for row in publication_rows
                ),
                "stale_never_fetched_targets": sum(
                    row["stale_never_fetched_targets"]
                    for row in publication_rows
                ),
                "aged_targets": sum(
                    row["aged_targets"] for row in publication_rows
                ),
            }
            publication_freshness["all_within_sla"] = (
                publication_freshness["stale_targets"] == 0
            )
            summary["publication_scope_freshness"] = publication_freshness

            cursor.execute(
                f"""
                SELECT frontier.page_kind,
                       count(*) FILTER (
                           WHERE attempt.run_id = %s
                             AND NOT ({_DEFERRED_PARSE_ATTEMPT_SQL})
                       ) AS run_count,
                       count(*) FILTER (
                           WHERE source_run.run_type = %s
                       ) AS lane_count,
                       count(*) FILTER (
                           WHERE source_run.run_type = %s
                             AND NOT version_lag.lagging
                             AND COALESCE(
                               attempt.finished_at, attempt.started_at
                             ) < clock_timestamp()
                               - (%s * interval '1 second')
                       ) AS lane_sla_overdue_count,
                       count(*) AS global_count,
                       count(*) FILTER (
                           WHERE NOT version_lag.lagging
                             AND COALESCE(
                               attempt.finished_at, attempt.started_at
                           ) < clock_timestamp()
                               - (%s * interval '1 second')
                       ) AS global_sla_overdue_count,
                       min(COALESCE(
                           attempt.finished_at, attempt.started_at
                       )) FILTER (
                           WHERE attempt.run_id = %s
                             AND NOT ({_DEFERRED_PARSE_ATTEMPT_SQL})
                       ) AS run_oldest_raw_at,
                       min(COALESCE(
                           attempt.finished_at, attempt.started_at
                       )) FILTER (
                           WHERE source_run.run_type = %s
                       ) AS lane_oldest_raw_at,
                       min(COALESCE(
                           attempt.finished_at, attempt.started_at
                       )) AS global_oldest_raw_at,
                       count(*) FILTER (
                           WHERE source_run.run_type = %s
                             AND version_lag.lagging
                       ) AS lane_version_lag_count,
                       count(*) FILTER (
                           WHERE version_lag.lagging
                       ) AS global_version_lag_count
                FROM fbref_control.fetch_attempt AS attempt
                JOIN fbref_control.crawl_run AS source_run
                  ON source_run.run_id = attempt.run_id
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = attempt.target_id
                CROSS JOIN LATERAL (
                    SELECT {_PARSER_VERSION_LAG_SQL} AS lagging
                ) AS version_lag
                WHERE attempt.status = 'succeeded'
                  AND attempt.raw_manifest_key IS NOT NULL
                  AND attempt.content_hash IS NOT NULL
                  -- Only the newest successful raw of a target is still debt
                  -- (#1332): older raw is superseded content and must not
                  -- inflate the run gate, lane/global counts, oldest raw
                  -- timestamps, SLA overdue counts, or version lag here.
                  AND {_LATEST_RAW_ATTEMPT_SQL}
                  -- Raw behind a retired target is out of scope by the same
                  -- decision that retired it, exactly as in the recovery
                  -- cohort.  Without this the run would clear recovery and
                  -- then fail its own unprocessed-raw gate on the same bytes.
                  AND frontier.state <> 'quarantined'
                  AND NOT {_OWNED_MATCH_SHELL_SQL}
                  AND (
                    (
                      %s::text IS NULL
                      AND NOT EXISTS (
                        SELECT 1
                        FROM fbref_control.dataset_manifest AS manifest
                        WHERE manifest.target_id = attempt.target_id
                          AND manifest.content_hash = attempt.content_hash
                          AND manifest.dataset = '__page__'
                          AND manifest.parse_status = 'succeeded'
                          AND manifest.persistence_status = 'succeeded'
                          AND manifest.validation_status = 'succeeded'
                      )
                    )
                    OR (
                      %s::text IS NOT NULL
                      AND NOT EXISTS (
                        SELECT 1
                        FROM fbref_control.observation_processing AS observed
                        WHERE observed.logical_refresh_id =
                              attempt.logical_refresh_id
                          AND observed.parser_version = %s
                          AND observed.typed_parser_version = %s
                          AND observed.stateful_parser_version = %s
                          AND observed.status = 'succeeded'
                          AND observed.generic_status = 'succeeded'
                          AND observed.typed_status IN (
                              'succeeded', 'skipped'
                          )
                          AND observed.stateful_status IN (
                              'succeeded', 'skipped'
                          )
                          AND observed.validation_status = 'succeeded'
                      )
                      AND NOT (
                        EXISTS (
                          SELECT 1
                          FROM fbref_control.observation_processing
                               AS failed_observed
                          WHERE failed_observed.logical_refresh_id =
                                attempt.logical_refresh_id
                            AND failed_observed.parser_version = %s
                            AND failed_observed.typed_parser_version = %s
                            AND failed_observed.stateful_parser_version = %s
                            AND failed_observed.status = 'failed'
                        )
                        AND EXISTS (
                          SELECT 1
                          FROM fbref_control.fetch_attempt AS newer_attempt
                          JOIN fbref_control.observation_processing
                               AS newer_observed
                            ON newer_observed.logical_refresh_id =
                               newer_attempt.logical_refresh_id
                          WHERE newer_attempt.target_id = attempt.target_id
                            AND newer_attempt.lease_epoch > attempt.lease_epoch
                            AND newer_attempt.status = 'succeeded'
                            AND newer_observed.parser_version = %s
                            AND newer_observed.typed_parser_version = %s
                            AND newer_observed.stateful_parser_version = %s
                            AND newer_observed.status = 'succeeded'
                            AND newer_observed.generic_status = 'succeeded'
                            AND newer_observed.typed_status IN (
                                'succeeded', 'skipped'
                            )
                            AND newer_observed.stateful_status IN (
                                'succeeded', 'skipped'
                            )
                            AND newer_observed.validation_status = 'succeeded'
                        )
                      )
                    )
                  )
                GROUP BY frontier.page_kind
                ORDER BY frontier.page_kind
                """,
                (
                    run,
                    deferred_json,
                    recovery_lane_run_type,
                    recovery_lane_run_type,
                    raw_sla,
                    raw_sla,
                    run,
                    deferred_json,
                    recovery_lane_run_type,
                    recovery_lane_run_type,
                    parser,
                    typed_parser,
                    stateful_parser,
                    parser,
                    parser,
                    parser,
                    typed_parser,
                    stateful_parser,
                    parser,
                    typed_parser,
                    stateful_parser,
                    parser,
                    typed_parser,
                    stateful_parser,
                ),
            )
            raw_rows = _fetchall(cursor)
            run_raw_by_kind = {
                str(row["page_kind"]): {
                    "count": int(row["run_count"] or 0),
                    "oldest_raw_at": row.get("run_oldest_raw_at"),
                }
                for row in raw_rows
                if int(row["run_count"] or 0) > 0
            }
            lane_raw_by_kind = {
                str(row["page_kind"]): {
                    "count": int(row["lane_count"] or 0),
                    "sla_overdue_count": int(
                        row["lane_sla_overdue_count"] or 0
                    ),
                    "oldest_raw_at": row.get("lane_oldest_raw_at"),
                }
                for row in raw_rows
                if int(row["lane_count"] or 0) > 0
            }
            global_raw_by_kind = {
                str(row["page_kind"]): {
                    "count": int(row["global_count"] or 0),
                    "sla_overdue_count": int(
                        row["global_sla_overdue_count"] or 0
                    ),
                    "oldest_raw_at": row.get("global_oldest_raw_at"),
                }
                for row in raw_rows
            }
            summary["unprocessed_raw_by_page_kind"] = run_raw_by_kind
            summary["unprocessed_raw_count"] = sum(
                row["count"] for row in run_raw_by_kind.values()
            )
            summary["recovery_lane_run_type"] = recovery_lane_run_type
            summary["lane_unprocessed_raw_by_page_kind"] = lane_raw_by_kind
            summary["lane_unprocessed_raw_count"] = sum(
                row["count"] for row in lane_raw_by_kind.values()
            )
            lane_sla_overdue = sum(
                row["sla_overdue_count"]
                for row in lane_raw_by_kind.values()
            )
            summary["lane_unprocessed_raw_sla_overdue_count"] = (
                lane_sla_overdue
            )
            summary["global_unprocessed_raw_by_page_kind"] = (
                global_raw_by_kind
            )
            summary["global_unprocessed_raw_count"] = sum(
                row["count"] for row in global_raw_by_kind.values()
            )
            global_sla_overdue = sum(
                row["sla_overdue_count"]
                for row in global_raw_by_kind.values()
            )
            summary["global_unprocessed_raw_sla_overdue_count"] = (
                global_sla_overdue
            )
            # Preserve the pre-lane dashboard contract. New validation uses
            # the explicit lane key; the unqualified legacy key stays global.
            summary["unprocessed_raw_sla_overdue_count"] = global_sla_overdue
            summary["raw_processing_sla_seconds"] = raw_sla
            # Raw parsed by an older parser generation: re-parse backlog,
            # reported apart from the SLA counts above (#2050).
            summary["parser_version_lag_raw_by_page_kind"] = {
                str(row["page_kind"]): int(row.get("lane_version_lag_count") or 0)
                for row in raw_rows
                if int(row.get("lane_version_lag_count") or 0) > 0
            }
            summary["parser_version_lag_raw_count"] = sum(
                summary["parser_version_lag_raw_by_page_kind"].values()
            )
            summary["global_parser_version_lag_raw_count"] = sum(
                int(row.get("global_version_lag_count") or 0)
                for row in raw_rows
            )
            cursor.execute(
                """
                SELECT count(*) FILTER (
                           WHERE frontier.state IN ('queued', 'retry', 'leased')
                       ) AS pending_count,
                       count(*) FILTER (
                           WHERE refetch.exhausted_at IS NOT NULL
                             AND frontier.last_error_class = 'IncompleteMatchExhausted'
                       ) AS exhausted_count
                FROM fbref_control.incomplete_match_refetch AS refetch
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = refetch.target_id
                """
            )
            shells = _fetchone(cursor) or {}
            summary["incomplete_match_refetch_pending_count"] = int(
                shells.get("pending_count") or 0
            )
            summary["incomplete_match_exhausted_count"] = int(
                shells.get("exhausted_count") or 0
            )

            cursor.execute(
                full_scope_cte
                + """
                SELECT
                    CASE
                      WHEN scope.target_id IS NULL THEN 'unresolved_scope'
                      WHEN COALESCE(scope.competition_missing, true)
                        THEN 'missing_competition'
                      WHEN COALESCE(scope.has_unknown, false)
                        THEN 'unknown_gender'
                      WHEN COALESCE(scope.has_female, false)
                        THEN 'female_gender'
                      WHEN COALESCE(scope.inactive_competition, true)
                        THEN 'inactive_competition'
                      WHEN COALESCE(scope.invalid_season, false)
                        THEN 'invalid_season'
                      WHEN NOT (
                        COALESCE(scope.has_competition_scope, false)
                        OR COALESCE(scope.has_current_season, false)
                        OR frontier.refresh_policy = 'historical_once'
                      ) THEN 'noncurrent_season'
                      ELSE 'eligible_male'
                    END AS scope_status,
                    frontier.state NOT IN (
                      'skipped', 'quarantined', 'dead'
                    ) AS crawlable,
                    count(*) AS count
                FROM fbref_control.page_frontier AS frontier
                LEFT JOIN scope_rollup AS scope
                  ON scope.target_id = frontier.target_id
                WHERE frontier.source = 'fbref'
                  AND frontier.page_kind <> 'competition_index'
                GROUP BY scope_status, crawlable
                ORDER BY scope_status, crawlable
                """
            )
            scope_rows = _fetchall(cursor)
            scope_counts: dict[str, int] = {}
            crawlable_scope_counts: dict[str, int] = {}
            noncrawlable_scope_counts: dict[str, int] = {}
            for row in scope_rows:
                status = str(row["scope_status"])
                count = int(row["count"] or 0)
                scope_counts[status] = scope_counts.get(status, 0) + count
                target = (
                    crawlable_scope_counts
                    if row["crawlable"]
                    else noncrawlable_scope_counts
                )
                target[status] = target.get(status, 0) + count
            summary["frontier_scope_counts"] = scope_counts
            summary["crawlable_frontier_scope_counts"] = (
                crawlable_scope_counts
            )
            summary["noncrawlable_frontier_scope_counts"] = (
                noncrawlable_scope_counts
            )
            cursor.execute(
                """
                SELECT manifest.availability, count(*) AS count
                FROM fbref_control.dataset_manifest AS manifest
                JOIN fbref_control.fetch_attempt AS attempt
                  ON attempt.target_id = manifest.target_id
                 AND attempt.content_hash = manifest.content_hash
                WHERE attempt.run_id = %s AND manifest.dataset <> '__page__'
                  AND manifest.dataset NOT LIKE 'table:%%'
                  AND (
                    %s::text IS NULL
                    OR (
                      manifest.parser_version IN (%s, %s)
                      AND EXISTS (
                        SELECT 1
                        FROM fbref_control.observation_processing AS observed
                        WHERE observed.logical_refresh_id =
                              attempt.logical_refresh_id
                          AND observed.parser_version = %s
                          AND observed.typed_parser_version = %s
                          AND observed.stateful_parser_version = %s
                      )
                    )
                  )
                GROUP BY manifest.availability
                ORDER BY manifest.availability
                """,
                (
                    run,
                    parser,
                    parser,
                    typed_parser,
                    parser,
                    typed_parser,
                    stateful_parser,
                ),
            )
            summary["table_availability"] = {
                str(row["availability"]): int(row["count"])
                for row in _fetchall(cursor)
            }
            cursor.execute(
                """
                SELECT CASE WHEN scope.is_complete AND NOT scope.pending
                                 AND scope.gender_classified
                                 AND NOT EXISTS (SELECT 1 FROM fbref_control.page_scope_registry_dirty)
                            THEN scope.gender_class ELSE 'unknown' END AS gender,
                       count(*) AS count,
                       count(*) FILTER (WHERE frontier.state NOT IN
                           ('skipped', 'quarantined', 'dead')
                           AND frontier.page_kind <> 'competition_index') AS active_count,
                       count(*) FILTER (WHERE scope.is_complete AND NOT scope.pending
                           AND scope.gender_classified
                           AND NOT EXISTS (SELECT 1 FROM fbref_control.page_scope_registry_dirty)) AS classified_count
                FROM fbref_control.page_frontier AS frontier
                LEFT JOIN fbref_control.page_scope_summary AS scope USING (target_id)
                GROUP BY 1 ORDER BY 1
                """
            )
            gender_rows = _fetchall(cursor)
            summary["frontier_gender_counts"] = {
                str(row["gender"]): int(row["count"]) for row in gender_rows
            }
            summary["frontier_gender_total"] = sum(int(row["count"]) for row in gender_rows)
            summary["frontier_gender_classified"] = sum(int(row["classified_count"]) for row in gender_rows)
            out_of_scope = {str(row["gender"]): int(row["active_count"]) for row in gender_rows}
            summary["female_downstream_targets"] = out_of_scope.get("female", 0) + out_of_scope.get("mixed", 0)
            summary["unknown_gender_downstream_targets"] = out_of_scope.get("unknown", 0)
            cursor.execute(
                """
                SELECT metadata
                FROM fbref_control.registry_snapshot
                WHERE source = 'fbref' AND successful
                  AND metadata ->> 'page_kind' = 'competition_index'
                ORDER BY fetched_at DESC LIMIT 1
                """
            )
            snapshot = _fetchone(cursor)
            summary["sentinel_coverage"] = (
                {}
                if not snapshot
                else dict(snapshot.get("metadata") or {}).get("sentinels", {})
            )
            return summary

    def get_acceptance_run_evidence(self, run_id: object) -> Optional[dict]:
        """Return stable target/dataset proof for live or no-op replay.

        A replay run owns no fetch attempts.  When it was initialized through
        the acceptance replay API, its metadata identifies the frozen source;
        target and dataset evidence therefore comes from that source while the
        returned summary (including zero traffic) remains the replay run's.
        """

        from scrapers.fbref.policy import (
            DISCOVERY_PARSER_VERSION,
            MATCH_TYPED_MANIFESTS,
            PAGE_DOCUMENT_VERSION,
            TYPED_BRONZE_PARSER_VERSION,
        )

        run = _uuid(run_id, "run_id")
        summary = self.get_run_summary(
            run,
            parser_version=PAGE_DOCUMENT_VERSION,
            typed_parser_version=TYPED_BRONZE_PARSER_VERSION,
            stateful_parser_version=DISCOVERY_PARSER_VERSION,
        )
        if summary is None:
            return None
        metadata = summary.get("metadata")
        evidence_run = run
        if (
            str(summary.get("run_type") or "").casefold() == "replay"
            and isinstance(metadata, Mapping)
            and metadata.get("acceptance_replay") is True
        ):
            evidence_run = _uuid(
                metadata.get("acceptance_replay_source_run_id"),
                "acceptance_replay_source_run_id",
            )
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT target.ordinal, target.target_id,
                       target.logical_refresh_id, target.status,
                       frontier.page_kind, frontier.canonical_url,
                       frontier.source_ids, attempt.attempt_id,
                       attempt.attempt_number, attempt.http_status,
                       attempt.raw_manifest_key, attempt.content_hash,
                       attempt.http_request_count, attempt.wire_bytes,
                       attempt.decoded_bytes, attempt.compressed_bytes,
                       attempt.provider_billed_bytes, attempt.finished_at
                FROM fbref_control.run_target AS target
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = target.target_id
                LEFT JOIN LATERAL (
                  SELECT candidate.*
                  FROM fbref_control.fetch_attempt AS candidate
                  WHERE candidate.logical_refresh_id = target.logical_refresh_id
                  ORDER BY candidate.attempt_number DESC,
                           candidate.attempt_id DESC
                  LIMIT 1
                ) AS attempt ON true
                WHERE target.run_id = %s
                ORDER BY target.ordinal
                """,
                (evidence_run,),
            )
            targets = []
            for row in _fetchall(cursor):
                source_ids = row.get("source_ids") or {}
                if isinstance(source_ids, str):
                    source_ids = json.loads(source_ids)
                targets.append(
                    {
                        "ordinal": int(row["ordinal"]),
                        "target_id": str(row["target_id"]),
                        "logical_refresh_id": str(row["logical_refresh_id"]),
                        "status": str(row["status"]),
                        "page_kind": str(row["page_kind"]),
                        "canonical_url": str(row["canonical_url"]),
                        "source_ids": dict(source_ids),
                        "attempt_id": (
                            None
                            if row.get("attempt_id") is None
                            else str(row["attempt_id"])
                        ),
                        "attempt_number": (
                            None
                            if row.get("attempt_number") is None
                            else int(row["attempt_number"])
                        ),
                        "http_status": (
                            None
                            if row.get("http_status") is None
                            else int(row["http_status"])
                        ),
                        "raw_manifest_key": row.get("raw_manifest_key"),
                        "content_hash": row.get("content_hash"),
                        "http_request_count": int(
                            row.get("http_request_count") or 0
                        ),
                        "wire_bytes": int(row.get("wire_bytes") or 0),
                        "decoded_bytes": int(row.get("decoded_bytes") or 0),
                        "compressed_bytes": int(
                            row.get("compressed_bytes") or 0
                        ),
                        "provider_billed_bytes": (
                            None
                            if row.get("provider_billed_bytes") is None
                            else int(row["provider_billed_bytes"])
                        ),
                        "finished_at": row.get("finished_at"),
                        "evidence_class": None,
                    }
                )
            cursor.execute(
                """
                WITH latest_success AS (
                  SELECT DISTINCT ON (target.logical_refresh_id)
                         target.ordinal, target.target_id,
                         frontier.page_kind, attempt.content_hash,
                         target.logical_refresh_id
                  FROM fbref_control.run_target AS target
                  JOIN fbref_control.page_frontier AS frontier
                    ON frontier.target_id = target.target_id
                  JOIN fbref_control.fetch_attempt AS attempt
                    ON attempt.logical_refresh_id = target.logical_refresh_id
                  WHERE target.run_id = %s
                    AND attempt.status = 'succeeded'
                    AND attempt.content_hash IS NOT NULL
                  ORDER BY target.logical_refresh_id,
                           attempt.attempt_number DESC, attempt.attempt_id DESC
                )
                SELECT latest.ordinal, latest.target_id, latest.page_kind,
                       manifest.parser_version, manifest.dataset,
                       manifest.availability, manifest.parse_status,
                       manifest.persistence_status,
                       manifest.validation_status, manifest.row_count,
                       manifest.manifest_key, manifest.error_class,
                       manifest.error_message, manifest.completed_at
                FROM latest_success AS latest
                JOIN fbref_control.dataset_manifest AS manifest
                  ON manifest.target_id = latest.target_id
                 AND manifest.content_hash = latest.content_hash
                WHERE manifest.parser_version IN (%s, %s)
                  AND EXISTS (
                    SELECT 1
                    FROM fbref_control.observation_processing AS observed
                    WHERE observed.logical_refresh_id = latest.logical_refresh_id
                      AND observed.parser_version = %s
                      AND observed.typed_parser_version = %s
                      AND observed.stateful_parser_version = %s
                      AND observed.status = 'succeeded'
                      AND observed.generic_status = 'succeeded'
                      AND observed.typed_status IN ('succeeded', 'skipped')
                      AND observed.stateful_status IN ('succeeded', 'skipped')
                      AND observed.validation_status = 'succeeded'
                  )
                ORDER BY latest.ordinal, manifest.parser_version,
                         manifest.dataset
                """,
                (
                    evidence_run,
                    PAGE_DOCUMENT_VERSION,
                    TYPED_BRONZE_PARSER_VERSION,
                    PAGE_DOCUMENT_VERSION,
                    TYPED_BRONZE_PARSER_VERSION,
                    DISCOVERY_PARSER_VERSION,
                ),
            )
            datasets = [
                {
                    "ordinal": int(row["ordinal"]),
                    "target_id": str(row["target_id"]),
                    "page_kind": str(row["page_kind"]),
                    "parser_version": str(row["parser_version"]),
                    "dataset": str(row["dataset"]),
                    "availability": str(row["availability"]),
                    "parse_status": str(row["parse_status"]),
                    "persistence_status": str(row["persistence_status"]),
                    "validation_status": str(row["validation_status"]),
                    "row_count": int(row["row_count"]),
                    "manifest_key": row.get("manifest_key"),
                    "error_class": row.get("error_class"),
                    "error_message": row.get("error_message"),
                    "empty_reason": (
                        row.get("error_message")
                        if str(row["availability"]) in {
                            "empty", "restricted", "not_applicable"
                        }
                        else None
                    ),
                    "completed_at": row.get("completed_at"),
                }
                for row in _fetchall(cursor)
            ]
        datasets_by_target: dict[str, list[dict]] = {}
        for dataset in datasets:
            datasets_by_target.setdefault(dataset["target_id"], []).append(
                dataset
            )
        required_match_datasets = MATCH_TYPED_MANIFESTS
        explicit_empty = {"empty", "restricted", "not_applicable"}
        for target in targets:
            manifests = datasets_by_target.get(target["target_id"], [])
            if target["page_kind"] == "player":
                pages = [
                    item for item in manifests if item["dataset"] == "__page__"
                ]
                if pages and all(
                    item["availability"] == "available"
                    and item["row_count"] > 0
                    and item["parse_status"] == "succeeded"
                    and item["persistence_status"] == "succeeded"
                    and item["validation_status"] == "succeeded"
                    for item in pages
                ):
                    target["evidence_class"] = "populated_player"
                elif pages and all(
                    item["availability"] == "empty"
                    and item["row_count"] == 0
                    and bool(str(item.get("empty_reason") or "").strip())
                    and item["parse_status"] == "succeeded"
                    and item["persistence_status"] == "succeeded"
                    and item["validation_status"] == "succeeded"
                    for item in pages
                ):
                    target["evidence_class"] = "empty_player"
            elif target["page_kind"] == "match":
                typed = {
                    item["dataset"]: item
                    for item in manifests
                    if item["dataset"] in required_match_datasets
                }
                complete = next(
                    (
                        item
                        for item in manifests
                        if item["dataset"] == "typed:__complete__"
                    ),
                    None,
                )
                safe = (
                    set(typed) == required_match_datasets
                    and complete is not None
                    and all(
                        item["availability"] not in {"unknown", "error"}
                        and item["parse_status"] == "succeeded"
                        and item["persistence_status"]
                        in {"succeeded", "skipped"}
                        and item["validation_status"]
                        in {"succeeded", "skipped"}
                        and (
                            item["availability"] not in explicit_empty
                            or bool(
                                str(item.get("empty_reason") or "").strip()
                            )
                        )
                        for item in typed.values()
                    )
                    and complete["parse_status"] == "succeeded"
                    and complete["persistence_status"] == "succeeded"
                    and complete["validation_status"] == "succeeded"
                )
                player_stats = typed.get("typed:match_player_stats")
                if safe and player_stats is not None:
                    if (
                        player_stats["availability"] == "available"
                        and player_stats["row_count"] > 0
                    ):
                        target["evidence_class"] = "full_match"
                    elif (
                        player_stats["availability"] in explicit_empty
                        and player_stats["row_count"] == 0
                        and bool(
                            str(player_stats.get("empty_reason") or "").strip()
                        )
                    ):
                        target["evidence_class"] = "sparse_match"
        return {
            "summary": summary,
            "targets": targets,
            "datasets": datasets,
            "processing_control_run_id": run,
            "evidence_control_run_id": evidence_run,
        }

    def list_successful_fetch_attempts(
        self,
        run_id: object,
        *,
        limit: int = 250,
        after: Optional[tuple[int, int, str]] = None,
    ) -> list[dict]:
        """Page successful raw evidence in stable run-cohort order."""
        run = _uuid(run_id, "run_id")
        normalized_limit = int(limit)
        if not 1 <= normalized_limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        if after is None:
            after_ordinal = None
            after_attempt_number = None
            after_attempt_id = None
        else:
            if len(after) != 3:
                raise ValueError(
                    "after must be (ordinal, attempt_number, attempt_id)"
                )
            after_ordinal = _non_negative(after[0], "after ordinal")
            after_attempt_number = int(after[1])
            if after_attempt_number <= 0:
                raise ValueError("after attempt_number must be positive")
            after_attempt_id = _uuid(after[2], "after attempt_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT attempt.attempt_id, attempt.run_id,
                       attempt.target_id, attempt.logical_refresh_id,
                       attempt.attempt_number, target.ordinal,
                       frontier.page_kind, frontier.canonical_url,
                       frontier.source_ids, attempt.http_status,
                       attempt.content_hash, attempt.raw_manifest_key,
                       attempt.decoded_bytes, attempt.compressed_bytes,
                       attempt.wire_bytes, attempt.provider_billed_bytes,
                       attempt.http_request_count,
                       attempt.http_status_history, attempt.etag,
                       attempt.last_modified, attempt.transport_version,
                       attempt.session_version, attempt.latency_ms,
                       attempt.started_at, attempt.finished_at
                FROM fbref_control.fetch_attempt AS attempt
                JOIN fbref_control.run_target AS target
                  ON target.run_id = attempt.run_id
                 AND target.target_id = attempt.target_id
                 AND target.logical_refresh_id = attempt.logical_refresh_id
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = attempt.target_id
                WHERE attempt.run_id = %s
                  AND attempt.status = 'succeeded'
                  AND (
                    %s::bigint IS NULL
                    OR (
                      target.ordinal, attempt.attempt_number,
                      attempt.attempt_id
                    ) > (%s::bigint, %s::integer, %s::uuid)
                  )
                ORDER BY target.ordinal, attempt.attempt_number,
                         attempt.attempt_id
                LIMIT %s
                """,
                (
                    run,
                    after_ordinal,
                    after_ordinal,
                    after_attempt_number,
                    after_attempt_id,
                    normalized_limit,
                ),
            )
            rows = _fetchall(cursor)
        for row in rows:
            for key in (
                "attempt_id",
                "run_id",
                "logical_refresh_id",
            ):
                row[key] = str(row[key])
            source_ids = row.get("source_ids") or {}
            if isinstance(source_ids, str):
                source_ids = json.loads(source_ids)
            row["source_ids"] = dict(source_ids)
        return rows

    def list_fetch_attempts_for_refresh(
        self,
        run_id: object,
        logical_refresh_id: object,
    ) -> list[dict]:
        """Return raw-evidence lineage for one run-local logical refresh.

        A zero-network ``raw-recovery`` success intentionally has no network
        counters of its own.  Raw acceptance uses this bounded lineage to
        match the immutable manifest's original attempt and audit the counters
        that were reattributed to it transactionally by ``complete_fetch``.
        """

        run = _uuid(run_id, "run_id")
        refresh = _uuid(logical_refresh_id, "logical_refresh_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT attempt_id, run_id, target_id, logical_refresh_id,
                       attempt_number, status, http_status, content_hash,
                       raw_manifest_key, decoded_bytes, compressed_bytes,
                       wire_bytes, provider_billed_bytes, http_request_count,
                       http_status_history, etag, last_modified,
                       transport_version, session_version, latency_ms,
                       started_at, finished_at
                FROM fbref_control.fetch_attempt
                WHERE run_id = %s AND logical_refresh_id = %s
                ORDER BY attempt_number, attempt_id
                """,
                (run, refresh),
            )
            rows = _fetchall(cursor)
        for row in rows:
            for key in ("attempt_id", "run_id", "logical_refresh_id"):
                row[key] = str(row[key])
        return rows

    def get_succeeded_fetch_evidence(
        self,
        logical_refresh_id: object,
        *,
        target_id: object,
        content_hash: object,
        raw_manifest_key: object,
    ) -> dict:
        """Return one exact successful raw/control binding across all runs."""

        refresh = _uuid(logical_refresh_id, "logical_refresh_id")
        target = _text(target_id, "target_id")
        digest = _text(content_hash, "content_hash")
        manifest = _text(raw_manifest_key, "raw_manifest_key")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT attempt_id, run_id, target_id, logical_refresh_id,
                       content_hash, raw_manifest_key
                FROM fbref_control.fetch_attempt
                WHERE logical_refresh_id = %s AND target_id = %s
                  AND status = 'succeeded' AND content_hash = %s
                  AND raw_manifest_key = %s
                ORDER BY lease_epoch DESC, attempt_number DESC, attempt_id DESC
                """,
                (refresh, target, digest, manifest),
            )
            rows = _fetchall(cursor)
        if len(rows) != 1:
            raise StateConflict("Successful fetch/raw lineage is not singular")
        row = rows[0]
        for key in ("attempt_id", "run_id", "logical_refresh_id"):
            row[key] = str(row[key])
        return row

    def get_observation_cleanup_evidence(
        self,
        logical_refresh_id: object,
    ) -> Optional[dict]:
        """Return DB-clock ownership evidence for safe staging cleanup."""
        refresh = _uuid(logical_refresh_id, "logical_refresh_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT target.run_id, run.status AS run_status,
                       EXISTS (
                         SELECT 1
                         FROM fbref_control.page_frontier AS frontier
                         WHERE frontier.target_id = target.target_id
                           AND frontier.lease_run_id = target.run_id
                           AND frontier.lease_refresh_id =
                               target.logical_refresh_id
                           AND frontier.state = 'leased'
                           AND frontier.claim_token IS NOT NULL
                           AND frontier.lease_expires_at > clock_timestamp()
                       ) AS active_fetch_lease,
                       EXISTS (
                         SELECT 1
                         FROM fbref_control.budget_reservation AS reservation
                         WHERE reservation.run_id = target.run_id
                           AND reservation.logical_refresh_id =
                               target.logical_refresh_id
                           AND reservation.status = 'reserved'
                       ) AS active_budget_reservation,
                       EXISTS (
                         SELECT 1
                         FROM fbref_control.observation_processing
                              AS processing
                         WHERE processing.logical_refresh_id =
                               target.logical_refresh_id
                           AND processing.status = 'processing'
                           AND processing.claim_token IS NOT NULL
                       ) AS active_observation_processing
                FROM fbref_control.run_target AS target
                JOIN fbref_control.crawl_run AS run
                  ON run.run_id = target.run_id
                WHERE target.logical_refresh_id = %s
                """,
                (refresh,),
            )
            row = _fetchone(cursor)
        if row is not None:
            row["run_id"] = str(row["run_id"])
            for key in (
                "active_fetch_lease",
                "active_budget_reservation",
                "active_observation_processing",
            ):
                row[key] = bool(row[key])
        return row

    def list_unprocessed_fetches(
        self,
        *,
        run_type: object,
        parser_version: object,
        typed_parser_version: object,
        stateful_parser_version: object,
        source: str = "fbref",
        page_kinds: Optional[Sequence[str]] = None,
        limit: int = 25,
        history_run_id: Optional[str] = None,
        include_version_lag: Optional[bool] = None,
    ) -> list[dict]:
        """Return one lane's raw missing the exact successful parse.

        Selection is intentionally independent of the source crawl-run status:
        a successful immutable raw commit remains recoverable when a later task
        made its parent run fail or get cancelled.  Raw without any successful
        parse comes before parser-version lag; within each, oldest raw is
        drained first so repeated bounded calls cannot starve earlier
        observations.

        Only the newest successful raw of a target is still recovery work
        (#1332): once a newer successful raw exists, older raw is superseded
        content and is neither selected nor counted, however its own parse
        ended.

        A scored match shell is excluded only while a fresh request owns it
        (the same rule as the run gate, #2051); a shell nobody owns is
        selected again so its re-parse schedules a refetch or parks it.

        Quarantined targets are excluded: their raw is out of scope by the same
        decision that retired them, and without this a page the parser has
        already proven unusable would be re-selected by every later run.
        Reopening a target requeues it and makes its raw eligible again.
        """
        lane_run_type = _recovery_run_type(run_type)
        parser = _text(parser_version, "parser_version")
        typed_parser = _text(typed_parser_version, "typed_parser_version")
        stateful_parser = _text(
            stateful_parser_version, "stateful_parser_version"
        )
        normalized_limit = int(limit)
        if not 1 <= normalized_limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        kinds = (
            None
            if page_kinds is None
            else sorted({_text(kind, "page_kind") for kind in page_kinds})
        )
        if include_version_lag is not None and not isinstance(
            include_version_lag, bool
        ):
            raise ValueError("include_version_lag must be a boolean")
        effective_include_lag = (
            history_run_id is None
            if include_version_lag is None
            else include_version_lag
        )
        if kinds == []:
            return []
        if effective_include_lag:
            history_scope_sql = (
                """AND (%s::uuid IS NULL OR NOT """ + _PARSER_VERSION_LAG_SQL + """ OR EXISTS (
                    SELECT 1 FROM fbref_control.crawl_run campaign_run
                    CROSS JOIN LATERAL jsonb_array_elements(campaign_run.metadata->'history_seasons') selected
                    WHERE campaign_run.run_id=%s AND (
                      (frontier.source_ids->>'competition_id'=selected->>'competition_id'
                       AND COALESCE((SELECT alias.season_id FROM fbref_control.season_alias alias
                         WHERE alias.source=frontier.source
                           AND alias.competition_id=frontier.source_ids->>'competition_id'
                           AND alias.alias=frontier.source_ids->>'season_id'),
                         frontier.source_ids->>'season_id')=selected->>'season_id')
                      OR EXISTS (SELECT 1 FROM fbref_control.frontier_provenance edge
                        WHERE edge.child_target_id=frontier.target_id
                          AND edge.carried_competition_id=selected->>'competition_id'
                          AND COALESCE((SELECT alias.season_id FROM fbref_control.season_alias alias
                            WHERE alias.source=frontier.source
                              AND alias.competition_id=edge.carried_competition_id
                              AND alias.alias=edge.carried_season_id),
                            edge.carried_season_id)=selected->>'season_id')
                    )
                  ))"""
            )
            history_scope_params: tuple = (history_run_id, history_run_id)
            order_by_lag_sql = _PARSER_VERSION_LAG_SQL + ",\n                    "
        else:
            # SLA-debt-only mode for bounded history slices: drain only
            # genuinely unparsed raw (NOT _PARSER_VERSION_LAG_SQL) and skip
            # the campaign-season subquery so version-lag re-parsing stays in
            # dag_reparse_fbref instead of crowding the 60-minute slice.
            history_scope_sql = "AND NOT " + _PARSER_VERSION_LAG_SQL
            history_scope_params = ()
            order_by_lag_sql = ""
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT attempt.attempt_id, attempt.run_id,
                       source_run.status AS source_run_status,
                       source_run.run_type AS source_run_type,
                       attempt.target_id, attempt.logical_refresh_id,
                       attempt.content_hash, attempt.raw_manifest_key,
                       attempt.http_status, attempt.started_at,
                       attempt.finished_at, frontier.page_kind,
                       frontier.canonical_url, frontier.source_ids
                FROM fbref_control.fetch_attempt AS attempt
                JOIN fbref_control.crawl_run AS source_run
                  ON source_run.run_id = attempt.run_id
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = attempt.target_id
                WHERE frontier.source = %s
                  AND source_run.run_type = %s
                  AND frontier.state <> 'quarantined'
                  AND attempt.status = 'succeeded'
                  AND attempt.raw_manifest_key IS NOT NULL
                  AND attempt.content_hash IS NOT NULL
                  AND """ + _LATEST_RAW_ATTEMPT_SQL + """
                  AND (%s::text[] IS NULL OR frontier.page_kind = ANY(%s))
                  """ + history_scope_sql + """
                  AND NOT EXISTS (
                    SELECT 1
                    FROM fbref_control.observation_processing AS observed
                    WHERE observed.logical_refresh_id =
                          attempt.logical_refresh_id
                      AND observed.parser_version = %s
                      AND observed.typed_parser_version = %s
                      AND observed.stateful_parser_version = %s
                      AND observed.status = 'succeeded'
                      AND observed.generic_status = 'succeeded'
                      AND observed.typed_status IN ('succeeded', 'skipped')
                      AND observed.stateful_status IN (
                          'succeeded', 'skipped'
                      )
                      AND observed.validation_status = 'succeeded'
                  )
                  AND NOT (
                    EXISTS (
                      SELECT 1
                      FROM fbref_control.observation_processing
                           AS failed_observed
                      WHERE failed_observed.logical_refresh_id =
                            attempt.logical_refresh_id
                        AND failed_observed.parser_version = %s
                        AND failed_observed.typed_parser_version = %s
                        AND failed_observed.stateful_parser_version = %s
                        AND failed_observed.status = 'failed'
                        AND (EXISTS (
                      SELECT 1
                      FROM fbref_control.fetch_attempt AS newer_attempt
                      JOIN fbref_control.observation_processing
                           AS newer_observed
                        ON newer_observed.logical_refresh_id =
                           newer_attempt.logical_refresh_id
                      WHERE newer_attempt.target_id = attempt.target_id
                        AND newer_attempt.lease_epoch > attempt.lease_epoch
                        AND newer_attempt.status = 'succeeded'
                        AND newer_observed.parser_version = %s
                        AND newer_observed.typed_parser_version = %s
                        AND newer_observed.stateful_parser_version = %s
                        AND newer_observed.status = 'succeeded'
                        AND newer_observed.generic_status = 'succeeded'
                        AND newer_observed.typed_status IN (
                            'succeeded', 'skipped'
                        )
                        AND newer_observed.stateful_status IN (
                            'succeeded', 'skipped'
                        )
                        AND newer_observed.validation_status = 'succeeded'
                             ))
                    )
                  )
                  AND NOT """ + _OWNED_MATCH_SHELL_SQL + """
                ORDER BY """ + order_by_lag_sql + """COALESCE(
                    attempt.finished_at, attempt.started_at
                ), attempt.attempt_id
                LIMIT %s
                """,
                (
                    _text(source, "source"),
                    lane_run_type,
                    kinds,
                    kinds,
                    *history_scope_params,
                    parser,
                    typed_parser,
                    stateful_parser,
                    parser,
                    typed_parser,
                    stateful_parser,
                    parser,
                    typed_parser,
                    stateful_parser,
                    parser,
                    typed_parser,
                    stateful_parser,
                    normalized_limit,
                ),
            )
            return _fetchall(cursor)

    def list_version_lagging_fetches(
        self,
        *,
        parser_version: object,
        typed_parser_version: object,
        stateful_parser_version: object,
        source: str = "fbref",
        page_kinds: Optional[Sequence[str]] = None,
        limit: int = 100,
    ) -> list[dict]:
        """Return the newest raw of each target parsed only by older parsers.

        Offline version re-parse (#1332) works both lanes at once, so the row
        carries ``source_run_type`` for the stateful identity.  Superseded raw
        and raw without any prior success (the recovery lanes' work) are not
        selected.  Current lane first, then the newest season, grouped by page
        kind so one selection fills one write group.
        """

        parser = _text(parser_version, "parser_version")
        typed_parser = _text(typed_parser_version, "typed_parser_version")
        stateful_parser = _text(
            stateful_parser_version, "stateful_parser_version"
        )
        normalized_limit = int(limit)
        if not 1 <= normalized_limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        kinds = (
            None
            if page_kinds is None
            else sorted({_text(kind, "page_kind") for kind in page_kinds})
        )
        if kinds == []:
            return []
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT attempt.attempt_id, attempt.run_id,
                       source_run.status AS source_run_status,
                       source_run.run_type AS source_run_type,
                       attempt.target_id, attempt.logical_refresh_id,
                       attempt.content_hash, attempt.raw_manifest_key,
                       attempt.http_status, attempt.started_at,
                       attempt.finished_at, frontier.page_kind,
                       frontier.canonical_url, frontier.source_ids
                FROM fbref_control.fetch_attempt AS attempt
                JOIN fbref_control.crawl_run AS source_run
                  ON source_run.run_id = attempt.run_id
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = attempt.target_id
                WHERE frontier.source = %s
                  AND source_run.run_type IN ('current', 'backfill')
                  AND frontier.state <> 'quarantined'
                  AND attempt.status = 'succeeded'
                  AND attempt.raw_manifest_key IS NOT NULL
                  AND attempt.content_hash IS NOT NULL
                  AND (%s::text[] IS NULL OR frontier.page_kind = ANY(%s))
                  AND """ + _LATEST_RAW_ATTEMPT_SQL + """
                  AND NOT EXISTS (
                    SELECT 1
                    FROM fbref_control.observation_processing AS observed
                    WHERE observed.logical_refresh_id =
                          attempt.logical_refresh_id
                      AND observed.parser_version = %s
                      AND observed.typed_parser_version = %s
                      AND observed.stateful_parser_version = %s
                      AND observed.status = 'succeeded'
                      AND observed.generic_status = 'succeeded'
                      AND observed.typed_status IN ('succeeded', 'skipped')
                      AND observed.stateful_status IN (
                          'succeeded', 'skipped'
                      )
                      AND observed.validation_status = 'succeeded'
                  )
                  AND """ + _PARSER_VERSION_LAG_SQL + """
                ORDER BY (source_run.run_type = 'current') DESC,
                    frontier.source_ids->>'season_id' DESC NULLS LAST,
                    frontier.page_kind,
                    COALESCE(
                    attempt.finished_at, attempt.started_at
                ) DESC, attempt.attempt_id
                LIMIT %s
                """,
                (
                    _text(source, "source"),
                    kinds,
                    kinds,
                    parser,
                    typed_parser,
                    stateful_parser,
                    normalized_limit,
                ),
            )
            return _fetchall(cursor)

    def get_frontier_target(self, target_id: object) -> Optional[dict]:
        """Return fetch validators and latest content for conditional requests."""
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT target_id, source, page_kind, canonical_url, source_ids,
                       refresh_policy, state, priority, next_fetch_at,
                       retry_after, last_fetched_at, last_http_status,
                       last_content_hash, last_etag, last_modified,
                       last_error_class, last_error_message,
                       EXISTS (SELECT 1 FROM fbref_control.incomplete_match_refetch retry
                           WHERE retry.target_id = page_frontier.target_id
                             AND retry.logical_refresh_id = (
                                 SELECT attempt.logical_refresh_id
                                 FROM fbref_control.fetch_attempt attempt
                                 WHERE attempt.target_id = page_frontier.target_id
                                   AND attempt.status = 'succeeded'
                                 ORDER BY attempt.lease_epoch DESC, attempt.attempt_number DESC
                                 LIMIT 1)) AS requires_fresh_match_fetch
                FROM fbref_control.page_frontier
                WHERE target_id = %s
                """,
                (_text(target_id, "target_id"),),
            )
            return _fetchone(cursor)

    @contextmanager
    def guard_latest_content(
        self,
        target_id: object,
        content_hash: object,
        logical_refresh_id: object,
    ):
        """Fence a typed write to the frontier's newest committed content.

        ``FOR NO KEY UPDATE`` blocks claims and fetch completions for this one
        target while allowing dataset-manifest foreign-key checks on the same
        row.  The lock therefore spans the external typed Bronze write without
        blocking its completion markers.  Both the digest and the immutable
        logical-refresh identity must match: content can repeat after a 304 or
        an A -> B -> A transition.
        """

        target = _text(target_id, "target_id")
        expected_hash = _text(content_hash, "content_hash")
        expected_refresh = _uuid(logical_refresh_id, "logical_refresh_id")
        with self._transaction() as cursor:
            yield self._latest_content_verdict(
                cursor, target, expected_hash, expected_refresh
            )

    @contextmanager
    def guard_latest_contents(
        self, guards: Sequence[tuple[object, object, object]]
    ):
        """Fence a whole typed batch on one control transaction.

        Same rows, lock mode and target order as entering
        ``guard_latest_content`` per match, but one connection instead of
        one per match: a 25-match batch must not take 25 slots of the shared
        Postgres (#1320, run 2026-09-27).
        """

        parsed = sorted(
            (
                _text(target_id, "target_id"),
                _text(content_hash, "content_hash"),
                _uuid(logical_refresh_id, "logical_refresh_id"),
            )
            for target_id, content_hash, logical_refresh_id in guards
        )
        targets = [target for target, _hash, _refresh in parsed]
        if len(set(targets)) != len(targets):
            raise ValueError("duplicate target_id in latest-content guard")
        if not parsed:
            yield {}
            return
        with self._transaction() as cursor:
            yield {
                target: self._latest_content_verdict(
                    cursor, target, expected_hash, expected_refresh
                )
                for target, expected_hash, expected_refresh in parsed
            }

    def _latest_content_verdict(
        self,
        cursor: Any,
        target: str,
        expected_hash: str,
        expected_refresh: str,
    ) -> Optional[bool]:
        cursor.execute(
            """
            SELECT state, last_content_hash
            FROM fbref_control.page_frontier
            WHERE target_id = %s
            FOR NO KEY UPDATE
            """,
            (target,),
        )
        row = _fetchone(cursor)
        if row is None or row["state"] == "leased":
            # ``None`` means retry later: absence or an in-flight refresh
            # is not evidence that this raw observation is stale.
            return None
        cursor.execute(
            """
            SELECT logical_refresh_id, content_hash
            FROM fbref_control.fetch_attempt
            WHERE target_id = %s AND status = 'succeeded'
            ORDER BY lease_epoch DESC, attempt_number DESC
            LIMIT 1
            """,
            (target,),
        )
        latest = _fetchone(cursor)
        return (
            latest is not None
            and str(latest["logical_refresh_id"]) == expected_refresh
            and str(latest.get("content_hash") or "") == expected_hash
            and str(row.get("last_content_hash") or "") == expected_hash
        )

    def claim_observation_processing(
        self,
        *,
        logical_refresh_id: object,
        target_id: object,
        content_hash: object,
        parser_version: object,
        typed_parser_version: object,
        stateful_parser_version: object,
        lease_seconds: int = 3600,
    ) -> Optional[ObservationLease]:
        """Claim one parser-version fence for one successful observation."""

        refresh = _uuid(logical_refresh_id, "logical_refresh_id")
        target = _text(target_id, "target_id")
        digest = _text(content_hash, "content_hash")
        parser = _text(parser_version, "parser_version")
        typed_parser = _text(typed_parser_version, "typed_parser_version")
        stateful_parser = _text(
            stateful_parser_version, "stateful_parser_version"
        )
        seconds = int(lease_seconds)
        if not 1 <= seconds <= 24 * 60 * 60:
            raise ValueError("lease_seconds must be between 1 and 86400")
        token = str(uuid.uuid4())
        with self._transaction() as cursor:
            cursor.execute(
                """
                INSERT INTO fbref_control.observation_processing (
                    logical_refresh_id, parser_version,
                    typed_parser_version, stateful_parser_version,
                    target_id, content_hash
                )
                SELECT target.logical_refresh_id, %s, %s, %s,
                       target.target_id, attempt.content_hash
                FROM fbref_control.run_target AS target
                JOIN fbref_control.fetch_attempt AS attempt
                  ON attempt.run_id = target.run_id
                 AND attempt.target_id = target.target_id
                 AND attempt.logical_refresh_id = target.logical_refresh_id
                WHERE target.logical_refresh_id = %s
                  AND target.target_id = %s
                  AND attempt.content_hash = %s
                  AND attempt.status = 'succeeded'
                ON CONFLICT (
                    logical_refresh_id, parser_version, typed_parser_version,
                    stateful_parser_version
                ) DO NOTHING
                """,
                (
                    parser,
                    typed_parser,
                    stateful_parser,
                    refresh,
                    target,
                    digest,
                ),
            )
            cursor.execute(
                """
                SELECT *, (
                    status = 'processing'
                    AND lease_expires_at > clock_timestamp()
                ) AS active_claim
                FROM fbref_control.observation_processing
                WHERE logical_refresh_id = %s AND parser_version = %s
                  AND typed_parser_version = %s
                  AND stateful_parser_version = %s
                FOR UPDATE
                """,
                (refresh, parser, typed_parser, stateful_parser),
            )
            row = _fetchone(cursor)
            if row is None:
                raise StateConflict(
                    "Observation fence requires matching successful fetch evidence"
                )
            if row["target_id"] != target or row["content_hash"] != digest:
                raise StateConflict("Observation fence evidence is immutable")
            if row["status"] == "succeeded" or bool(row["active_claim"]):
                return None
            cursor.execute(
                """
                UPDATE fbref_control.observation_processing
                SET status = 'processing', claim_token = %s,
                    lease_expires_at = clock_timestamp()
                        + (%s * interval '1 second'),
                    error_class = NULL, error_message = NULL,
                    started_at = COALESCE(started_at, clock_timestamp()),
                    updated_at = clock_timestamp()
                WHERE logical_refresh_id = %s AND parser_version = %s
                  AND typed_parser_version = %s
                  AND stateful_parser_version = %s
                RETURNING lease_expires_at
                """,
                (
                    token,
                    seconds,
                    refresh,
                    parser,
                    typed_parser,
                    stateful_parser,
                ),
            )
            claimed = _fetchone(cursor)
            if claimed is None:
                raise LeaseLost(f"Observation claim lost for {refresh}")
            return ObservationLease(
                logical_refresh_id=refresh,
                target_id=target,
                content_hash=digest,
                parser_version=parser,
                typed_parser_version=typed_parser,
                stateful_parser_version=stateful_parser,
                claim_token=token,
                lease_expires_at=claimed["lease_expires_at"],
            )

    def complete_observation_processing(
        self,
        lease: ObservationLease,
        *,
        typed_status: str,
        stateful_status: str,
        processing_work_ms: Optional[int] = None,
    ) -> None:
        """Close an observation only after all stateful effects succeeded."""

        started = time.monotonic()
        work_ms = (
            None
            if processing_work_ms is None
            else _non_negative(processing_work_ms, "processing_work_ms")
        )
        typed = str(typed_status).strip().lower()
        stateful = str(stateful_status).strip().lower()
        if typed not in {"succeeded", "skipped"}:
            raise ValueError("typed_status must be succeeded or skipped")
        if stateful not in {"succeeded", "skipped"}:
            raise ValueError("stateful_status must be succeeded or skipped")
        identity = (
            lease.logical_refresh_id,
            lease.parser_version,
            lease.typed_parser_version,
            lease.stateful_parser_version,
        )
        with self._transaction() as cursor:
            cursor.execute(
                """
                UPDATE fbref_control.observation_processing
                SET status = 'succeeded', generic_status = 'succeeded',
                    typed_status = %s, stateful_status = %s,
                    validation_status = 'succeeded', claim_token = NULL,
                    lease_expires_at = NULL, error_class = NULL,
                    error_message = NULL,
                    completed_at = clock_timestamp(),
                    updated_at = clock_timestamp()
                WHERE logical_refresh_id = %s AND parser_version = %s
                  AND typed_parser_version = %s
                  AND stateful_parser_version = %s
                  AND status = 'processing' AND claim_token = %s
                """,
                (typed, stateful, *identity, lease.claim_token),
            )
            if cursor.rowcount:
                if work_ms is not None:
                    # The fenced UPDATE holds the row until commit. Include its
                    # work in the same transaction; telemetry/commit is excluded.
                    cursor.execute(
                        """UPDATE fbref_control.observation_processing
                        SET processing_work_ms = %s
                        WHERE logical_refresh_id = %s AND parser_version = %s
                          AND typed_parser_version = %s
                          AND stateful_parser_version = %s""",
                        (
                            work_ms + math.ceil((time.monotonic() - started) * 1000),
                            *identity,
                        ),
                    )
                return
            cursor.execute(
                """
                SELECT status
                FROM fbref_control.observation_processing
                WHERE logical_refresh_id = %s AND parser_version = %s
                  AND typed_parser_version = %s
                  AND stateful_parser_version = %s
                """,
                identity,
            )
            row = _fetchone(cursor)
            if row is not None and row["status"] == "succeeded":
                return
            raise LeaseLost(
                f"Observation completion lease lost for {lease.logical_refresh_id}"
            )

    def fail_observation_processing(
        self,
        lease: ObservationLease,
        *,
        error_class: object,
        error_message: object,
    ) -> None:
        """Release a failed observation claim so a later wave can retry it."""

        with self._transaction() as cursor:
            cursor.execute(
                """
                UPDATE fbref_control.observation_processing
                SET status = 'failed', claim_token = NULL,
                    lease_expires_at = NULL, error_class = %s,
                    error_message = %s, updated_at = clock_timestamp()
                WHERE logical_refresh_id = %s AND parser_version = %s
                  AND typed_parser_version = %s
                  AND stateful_parser_version = %s
                  AND status = 'processing' AND claim_token = %s
                """,
                (
                    str(error_class)[:200],
                    str(error_message)[:2000],
                    lease.logical_refresh_id,
                    lease.parser_version,
                    lease.typed_parser_version,
                    lease.stateful_parser_version,
                    lease.claim_token,
                ),
            )
            if not cursor.rowcount:
                raise LeaseLost(
                    f"Observation failure lease lost for {lease.logical_refresh_id}"
                )

    def list_run_fetches(
        self,
        run_id: object,
        *,
        page_kinds: Optional[Sequence[str]] = None,
        only_unparsed: bool = False,
        parser_version: Optional[str] = None,
        typed_parser_version: Optional[str] = None,
        stateful_parser_version: Optional[str] = None,
        include_quarantined: bool = True,
        limit: int = 25,
    ) -> list[dict]:
        """Return a bounded offline-parse handoff for successful fetches.

        Pipeline work supplies both parser versions and is fenced by immutable
        ``logical_refresh_id``.  The parser-only form is retained for focused
        offline remediation jobs whose content manifest is their completion
        key.
        """
        run = _uuid(run_id, "run_id")
        normalized_limit = int(limit)
        if not 1 <= normalized_limit <= 400:
            raise ValueError("limit must be between 1 and 400")
        kinds = None
        if page_kinds is not None:
            kinds = sorted({_text(kind, "page_kind") for kind in page_kinds})
            if not kinds:
                return []
        if (typed_parser_version is None) != (
            stateful_parser_version is None
        ):
            raise ValueError(
                "typed and stateful parser versions must be supplied together"
            )
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT DISTINCT ON (target.ordinal)
                       attempt.target_id, frontier.page_kind,
                       frontier.canonical_url, frontier.source_ids,
                       attempt.content_hash, attempt.raw_manifest_key,
                       attempt.http_status, attempt.finished_at AS fetched_at,
                       target.logical_refresh_id, attempt.attempt_id
                FROM fbref_control.run_target AS target
                JOIN fbref_control.fetch_attempt AS attempt
                  ON attempt.run_id = target.run_id
                 AND attempt.target_id = target.target_id
                 AND attempt.logical_refresh_id = target.logical_refresh_id
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = target.target_id
                WHERE target.run_id = %s AND attempt.status = 'succeeded'
                  AND (%s::text[] IS NULL
                       OR frontier.page_kind = ANY(%s::text[]))
                  AND (
                      NOT %s
                      OR (
                        %s::text IS NOT NULL
                        AND NOT EXISTS (
                          SELECT 1
                          FROM fbref_control.observation_processing AS observed
                          WHERE observed.logical_refresh_id =
                                attempt.logical_refresh_id
                            AND observed.parser_version = %s
                            AND observed.typed_parser_version = %s
                            AND observed.stateful_parser_version = %s
                            AND (
                                observed.status = 'succeeded'
                                OR (observed.status = 'failed'
                                    AND observed.error_class = 'IncompleteMatchPageError')
                                OR (
                                    observed.status = 'processing'
                                    AND observed.lease_expires_at >
                                        clock_timestamp()
                                )
                            )
                        )
                      )
                      OR (
                        %s::text IS NULL
                        AND NOT EXISTS (
                          SELECT 1
                          FROM fbref_control.dataset_manifest AS manifest
                          WHERE manifest.target_id = attempt.target_id
                            AND manifest.content_hash = attempt.content_hash
                            AND (%s::text IS NULL
                                 OR manifest.parser_version = %s)
                            AND manifest.dataset = '__page__'
                            AND manifest.parse_status = 'succeeded'
                            AND manifest.persistence_status = 'succeeded'
                            AND manifest.validation_status = 'succeeded'
                        )
                      )
                  )
                  AND (%s OR frontier.state <> 'quarantined')
                ORDER BY target.ordinal, attempt.attempt_number DESC
                LIMIT %s
                """,
                (
                    run,
                    kinds,
                    kinds,
                    bool(only_unparsed),
                    typed_parser_version,
                    parser_version,
                    typed_parser_version,
                    stateful_parser_version,
                    typed_parser_version,
                    parser_version,
                    parser_version,
                    bool(include_quarantined),
                    normalized_limit,
                ),
            )
            return _fetchall(cursor)

    def list_replay_fetches(
        self,
        source_run_id: object,
        *,
        parser_version: object,
        typed_parser_version: Optional[object] = None,
        stateful_parser_version: Optional[object] = None,
        page_kinds: Optional[Sequence[str]] = None,
        limit: int = 25,
    ) -> list[dict]:
        """Return raw work missing either generic or typed parser evidence."""
        return self.list_run_fetches(
            source_run_id,
            page_kinds=page_kinds,
            only_unparsed=True,
            parser_version=_text(parser_version, "parser_version"),
            typed_parser_version=(
                None
                if typed_parser_version is None
                else _text(typed_parser_version, "typed_parser_version")
            ),
            stateful_parser_version=(
                None
                if stateful_parser_version is None
                else _text(
                    stateful_parser_version, "stateful_parser_version"
                )
            ),
            limit=limit,
        )

    @staticmethod
    def _settle_reserved_rows_conservatively(
        cursor: Any,
        rows: Sequence[Mapping[str, Any]],
    ) -> int:
        """Charge abandoned reservations after their run rows are locked."""

        totals: dict[str, dict[str, int]] = {}
        for row in rows:
            reservation = _budget_from_row(row)
            if reservation.status != "reserved":
                continue
            cursor.execute(
                """
                UPDATE fbref_control.budget_reservation
                SET status = 'settled',
                    requests_used = requests_reserved,
                    bytes_used = bytes_reserved,
                    settled_at = clock_timestamp()
                WHERE reservation_id = %s AND status = 'reserved'
                """,
                (reservation.reservation_id,),
            )
            if cursor.rowcount != 1:
                raise StateConflict(
                    f"Reservation {reservation.reservation_id} "
                    "lost conservative settlement race"
                )
            run_totals = totals.setdefault(
                reservation.run_id,
                {"requests": 0, "bytes": 0, "count": 0},
            )
            run_totals["requests"] += reservation.requests_reserved
            run_totals["bytes"] += reservation.bytes_reserved
            run_totals["count"] += 1

        for run_id, run_totals in totals.items():
            requests = run_totals["requests"]
            bytes_ = run_totals["bytes"]
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET requests_reserved = requests_reserved - %s,
                    bytes_reserved = bytes_reserved - %s,
                    requests_used = requests_used + %s,
                    bytes_used = bytes_used + %s,
                    budget_exceeded = budget_exceeded
                        OR requests_used + %s > request_limit
                        OR bytes_used + %s > byte_limit,
                    updated_at = clock_timestamp()
                WHERE run_id = %s
                  AND requests_reserved >= %s
                  AND bytes_reserved >= %s
                """,
                (
                    requests,
                    bytes_,
                    requests,
                    bytes_,
                    requests,
                    bytes_,
                    run_id,
                    requests,
                    bytes_,
                ),
            )
            if cursor.rowcount != 1:
                raise StateConflict(
                    f"Run {run_id} cannot settle abandoned reservations"
                )
        return sum(item["count"] for item in totals.values())

    @classmethod
    def _reap_expired(
        cls,
        cursor: Any,
        *,
        run_ids: Optional[Sequence[str]] = None,
        run_rows_locked: bool = False,
    ) -> int:
        # Discover candidates without locking. The second frontier query
        # revalidates expiry after all owning run rows have been locked, so a
        # concurrent heartbeat either wins before FOR UPDATE or loses its
        # exact fenced lease after the reaper locks it.
        if run_ids is None:
            cursor.execute(
                """
                SELECT DISTINCT lease_run_id AS run_id
                FROM fbref_control.page_frontier
                WHERE state = 'leased'
                  AND lease_expires_at <= clock_timestamp()
                ORDER BY lease_run_id
                """
            )
            normalized_run_ids = sorted(
                str(row["run_id"]) for row in _fetchall(cursor)
            )
        else:
            normalized_run_ids = sorted(
                {_uuid(run_id, "run_id") for run_id in run_ids}
            )
        if not normalized_run_ids:
            return 0
        if not run_rows_locked:
            cursor.execute(
                """
                SELECT run_id
                FROM fbref_control.crawl_run
                WHERE run_id = ANY(%s::uuid[])
                ORDER BY run_id
                FOR UPDATE
                """,
                (normalized_run_ids,),
            )
            locked_run_ids = {
                str(row["run_id"]) for row in _fetchall(cursor)
            }
            if locked_run_ids != set(normalized_run_ids):
                raise StateConflict(
                    "Expired leases reference a missing crawl run"
                )
        cursor.execute(
            """
            SELECT target_id, claim_token, lease_epoch,
                   lease_run_id, lease_refresh_id
            FROM fbref_control.page_frontier
            WHERE state = 'leased'
              AND lease_run_id = ANY(%s::uuid[])
              AND lease_expires_at <= clock_timestamp()
            ORDER BY lease_run_id, target_id
            FOR UPDATE
            """,
            (normalized_run_ids,),
        )
        expired_frontiers = _fetchall(cursor)
        reaped = 0
        for frontier in expired_frontiers:
            target_id = str(frontier["target_id"])
            claim_token = str(frontier["claim_token"])
            lease_epoch = int(frontier["lease_epoch"])
            run_id = str(frontier["lease_run_id"])
            refresh_id = str(frontier["lease_refresh_id"])

            # The frontier row remains locked for the whole transaction, so
            # a heartbeat cannot revive this exact token while its budget is
            # being charged and its state transitions are committed.
            cursor.execute(
                """
                SELECT reservation.*
                FROM fbref_control.budget_reservation AS reservation
                WHERE reservation.run_id = %s
                  AND reservation.logical_refresh_id = %s
                  AND reservation.status = 'reserved'
                ORDER BY reservation.reservation_id
                FOR UPDATE
                """,
                (run_id, refresh_id),
            )
            cls._settle_reserved_rows_conservatively(
                cursor, _fetchall(cursor)
            )
            cursor.execute(
                """
                UPDATE fbref_control.fetch_attempt
                SET status = 'expired', finished_at = clock_timestamp(),
                    error_class = 'LeaseExpired',
                    error_message = 'Worker lease expired before completion'
                WHERE run_id = %s AND target_id = %s
                  AND logical_refresh_id = %s AND claim_token = %s
                  AND lease_epoch = %s AND status = 'claimed'
                """,
                (
                    run_id,
                    target_id,
                    refresh_id,
                    claim_token,
                    lease_epoch,
                ),
            )
            cursor.execute(
                """
                UPDATE fbref_control.run_target
                SET status = 'retry', updated_at = clock_timestamp()
                WHERE run_id = %s AND target_id = %s
                  AND logical_refresh_id = %s AND status = 'leased'
                """,
                (run_id, target_id, refresh_id),
            )
            cursor.execute(
                """
                UPDATE fbref_control.page_frontier
                SET state = 'retry', retry_after = clock_timestamp(),
                    claim_token = NULL, lease_run_id = NULL,
                    lease_refresh_id = NULL, leased_by = NULL,
                    lease_expires_at = NULL, updated_at = clock_timestamp()
                WHERE target_id = %s AND state = 'leased'
                  AND claim_token = %s AND lease_epoch = %s
                  AND lease_run_id = %s AND lease_refresh_id = %s
                """,
                (
                    target_id,
                    claim_token,
                    lease_epoch,
                    run_id,
                    refresh_id,
                ),
            )
            if cursor.rowcount != 1:
                raise StateConflict(
                    f"Expired lease changed while reaping {target_id}"
                )
            reaped += 1
        return reaped

    def reap_expired_leases(self) -> int:
        with self._transaction() as cursor:
            return self._reap_expired(cursor)

    def abort_run(
        self,
        run_id: object,
        *,
        error_class: object = "RunAborted",
        error_message: object = "Control run aborted by its orchestrator",
    ) -> dict:
        """Fail a live run, settle its reservations, and release all leases.

        The operation is idempotent. A run already marked ``succeeded`` is
        never downgraded when a downstream Airflow task fails.
        """

        run = _uuid(run_id, "run_id")
        normalized_class = _text(error_class, "error_class")
        normalized_message = _text(error_message, "error_message")[:4000]
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status FROM fbref_control.crawl_run
                WHERE run_id = %s FOR UPDATE
                """,
                (run,),
            )
            locked = _fetchone(cursor)
            if locked is None:
                return {
                    "run_id": run,
                    "status": "missing",
                    "aborted": False,
                    "reservations_settled": 0,
                    "targets_released": 0,
                }
            if locked["status"] == "succeeded":
                return {
                    "run_id": run,
                    "status": "succeeded",
                    "aborted": False,
                    "reservations_settled": 0,
                    "targets_released": 0,
                }

            cursor.execute(
                """
                SELECT target_id
                FROM fbref_control.page_frontier
                WHERE state = 'leased' AND lease_run_id = %s
                ORDER BY target_id
                FOR UPDATE
                """,
                (run,),
            )
            _fetchall(cursor)
            cursor.execute(
                """
                SELECT * FROM fbref_control.budget_reservation
                WHERE run_id = %s
                ORDER BY reservation_id
                FOR UPDATE
                """,
                (run,),
            )
            reserved_rows = _fetchall(cursor)
            cursor.execute(
                """
                SELECT session_id
                FROM fbref_control.clearance_session
                WHERE run_id = %s
                ORDER BY session_id
                FOR UPDATE
                """,
                (run,),
            )
            _fetchall(cursor)
            cursor.execute(
                """
                SELECT session_id
                FROM fbref_control.clearance_session_tail_reservation
                WHERE run_id = %s
                ORDER BY session_id
                FOR UPDATE
                """,
                (run,),
            )
            _fetchall(cursor)
            cursor.execute(
                """
                SELECT reservation_id
                FROM fbref_control.clearance_session_page_accounting
                WHERE run_id = %s
                ORDER BY reservation_id
                FOR UPDATE
                """,
                (run,),
            )
            _fetchall(cursor)
            reservations_settled = self._settle_reserved_rows_conservatively(
                cursor, reserved_rows
            )
            cursor.execute(
                """
                UPDATE fbref_control.clearance_session_tail_reservation
                SET status = 'aborted'
                WHERE run_id = %s AND status = 'reserved'
                """,
                (run,),
            )
            cursor.execute(
                """
                UPDATE fbref_control.fetch_attempt
                SET status = 'failed', error_class = %s,
                    error_message = %s,
                    heartbeat_at = clock_timestamp(),
                    finished_at = clock_timestamp()
                WHERE run_id = %s AND status = 'claimed'
                """,
                (normalized_class, normalized_message, run),
            )
            attempts_failed = cursor.rowcount
            cursor.execute(
                """
                UPDATE fbref_control.run_target
                SET status = 'failed', updated_at = clock_timestamp()
                WHERE run_id = %s
                  AND status IN ('pending', 'leased', 'retry')
                """,
                (run,),
            )
            targets_failed = cursor.rowcount
            cursor.execute(
                """
                UPDATE fbref_control.page_frontier
                SET state = 'retry', retry_after = clock_timestamp(),
                    last_error_class = %s, last_error_message = %s,
                    claim_token = NULL, lease_run_id = NULL,
                    lease_refresh_id = NULL, leased_by = NULL,
                    lease_expires_at = NULL, updated_at = clock_timestamp()
                WHERE state = 'leased' AND lease_run_id = %s
                """,
                (normalized_class, normalized_message, run),
            )
            targets_released = cursor.rowcount
            cursor.execute(
                """
                UPDATE fbref_control.clearance_session
                SET status = 'failed', closed_at = clock_timestamp()
                WHERE run_id = %s AND status = 'active'
                """,
                (run,),
            )
            sessions_closed = cursor.rowcount
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET status = 'failed', finished_at = clock_timestamp(),
                    updated_at = clock_timestamp()
                WHERE run_id = %s AND status IN ('pending', 'running')
                """,
                (run,),
            )
            final_status = (
                "failed"
                if locked["status"] in {"pending", "running", "failed"}
                else str(locked["status"])
            )
            return {
                "run_id": run,
                "status": final_status,
                "aborted": True,
                "reservations_settled": reservations_settled,
                "attempts_failed": attempts_failed,
                "targets_failed": targets_failed,
                "targets_released": targets_released,
                "sessions_closed": sessions_closed,
            }

    def claim_targets(
        self,
        run_id: object,
        worker_id: object,
        *,
        limit: int = 25,
        lease_seconds: int = 300,
        page_kinds: Optional[Sequence[str]] = None,
        refresh_policies: Optional[Sequence[str]] = None,
    ) -> list[TargetLease]:
        """Claim a bounded shard with PostgreSQL ``SKIP LOCKED`` semantics."""
        run = _uuid(run_id, "run_id")
        worker = _text(worker_id, "worker_id")
        normalized_limit = int(limit)
        if not 1 <= normalized_limit <= 25:
            raise ValueError("limit must be between 1 and 25")
        normalized_lease = int(lease_seconds)
        if normalized_lease <= 0:
            raise ValueError("lease_seconds must be positive")
        kinds = None
        if page_kinds is not None:
            kinds = sorted({_text(kind, "page_kind") for kind in page_kinds})
            if not kinds:
                return []
        policies = None
        if refresh_policies is not None:
            policies = sorted(
                {_text(policy, "refresh_policy") for policy in refresh_policies}
            )
            if not policies:
                return []

        leases = []
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status, metadata FROM fbref_control.crawl_run
                WHERE run_id = %s FOR UPDATE
                """,
                (run,),
            )
            crawl_run = _fetchone(cursor)
            if crawl_run is None or crawl_run["status"] != "running":
                return []
            run_metadata = _json_mapping(
                crawl_run.get("metadata") or {}, "crawl run metadata"
            )
            if "raw_fetch_attempt_snapshot" in run_metadata:
                return []
            self._reap_expired(
                cursor,
                run_ids=(run,),
                run_rows_locked=True,
            )
            # Explicit acceptance must fetch its whole frozen cohort in one
            # wave, independently of work outside that bounded experiment.
            frozen_acceptance = (
                run_metadata.get("acceptance_profile") is True
                and run_metadata.get("execution_mode") == "acceptance_nonpublishing"
                and bool(run_metadata.get("acceptance_cohort"))
            )
            # A resumed enrichment cohort cannot hide newly due match/schedule
            # work outside it. Hand back unleased enrichment before admission;
            # retry/backoff and the frontier identity remain untouched.
            run_candidate_sql = (
                "        SELECT candidate_target.target_id\n"
                "        FROM fbref_control.run_target AS candidate_target\n"
                "        WHERE candidate_target.run_id = %s\n"
                "          AND candidate_target.status IN ('pending', 'retry')"
            )
            use_run_summary = self._summary_rollup_ready(
                cursor,
                candidate_subquery_sql=run_candidate_sql,
                candidate_params=(run,),
            )
            urgent_candidate_sql = """
                  SELECT f.target_id FROM fbref_control.page_frontier f
                  WHERE f.page_kind IN ('match', 'schedule')
                    AND f.refresh_policy <> 'historical_once'
                    AND (f.state IN ('queued', 'retry') OR
                         (f.state = 'fetched' AND f.next_fetch_at IS NOT NULL))
                    AND (f.next_fetch_at IS NULL OR f.next_fetch_at <= clock_timestamp())
                    AND (f.retry_after IS NULL OR f.retry_after <= clock_timestamp())
                """
            run_handback = True
            if use_run_summary:
                if frozen_acceptance:
                    run_handback = False
                else:
                    cursor.execute(
                        "SELECT target_id FROM fbref_control.page_scope_summary "
                        "WHERE target_id IN ("
                        "SELECT t.target_id FROM fbref_control.run_target AS t "
                        "JOIN fbref_control.page_frontier AS p USING (target_id) "
                        "WHERE t.run_id = %s AND t.status IN ('pending', 'retry') "
                        "AND p.state IN ('queued', 'retry') "
                        "AND p.page_kind IN ('season', 'season_stats', 'squad') "
                        "AND p.refresh_policy <> 'historical_once'"
                        ") LIMIT 1",
                        (run,),
                    )
                    run_handback = _fetchone(cursor) is not None
            if run_handback:
                handback_cte = (
                    _summary_scope_cte_for_candidates(urgent_candidate_sql)
                    if use_run_summary and self._summary_rollup_ready(cursor)
                    else _frontier_scope_cte_for_candidates(urgent_candidate_sql)
                )
                cursor.execute(
                    handback_cte + """
                UPDATE fbref_control.run_target AS target
                SET status = 'skipped', updated_at = clock_timestamp()
                FROM fbref_control.page_frontier AS page
                WHERE target.run_id = %s AND target.target_id = page.target_id
                  AND NOT %s
                  AND target.status IN ('pending', 'retry')
                  AND page.state IN ('queued', 'retry')
                  AND page.page_kind IN ('season', 'season_stats', 'squad')
                  AND page.refresh_policy <> 'historical_once'
                  AND EXISTS (
                    SELECT 1 FROM scope_candidates urgent
                    JOIN scope_rollup scope USING (target_id)
                    WHERE COALESCE(scope.has_current_ownership, false)
                      AND NOT COALESCE(scope.competition_missing, true)
                      AND NOT COALESCE(scope.has_female, false)
                      AND NOT COALESCE(scope.has_unknown, true)
                      AND NOT COALESCE(scope.inactive_competition, true)
                      AND NOT COALESCE(scope.invalid_season, true)
                      AND NOT EXISTS (
                        SELECT 1 FROM fbref_control.run_target member
                        JOIN fbref_control.crawl_run owner USING (run_id)
                        WHERE member.target_id = urgent.target_id
                          AND (member.run_id = %s OR (
                            member.status IN ('pending', 'leased', 'retry')
                            AND owner.status IN ('pending', 'running')
                          ))
                      )
                  )
                """, (run, frozen_acceptance, run),
                )
            claim_scope_cte = (
                _summary_scope_cte_for_candidates(run_candidate_sql)
                if use_run_summary
                else _frontier_scope_cte_for_candidates(run_candidate_sql)
            )
            cursor.execute(
                claim_scope_cte
                + f"""
                , claim_order AS (
                  SELECT member.target_id,
                    (page.page_kind IN ('season', 'season_stats', 'squad')
                      AND page.refresh_policy <> 'historical_once') AS enrichment,
                    row_number() OVER (
                      PARTITION BY (page.page_kind IN ('season', 'season_stats', 'squad')
                        AND page.refresh_policy <> 'historical_once')
                      ORDER BY member.ordinal
                    ) AS kind_ordinal
                  FROM fbref_control.run_target member
                  JOIN fbref_control.page_frontier page USING (target_id)
                  WHERE member.run_id = '{run}'
                    AND member.status IN ('pending', 'retry')
                    AND page.state IN ('queued', 'retry')
                    AND (page.retry_after IS NULL OR page.retry_after <= clock_timestamp())
                    AND (page.next_fetch_at IS NULL OR page.next_fetch_at <= clock_timestamp())
                )
                SELECT target.target_id, target.logical_refresh_id,
                       frontier.canonical_url, frontier.page_kind,
                       frontier.source_ids, frontier.lease_epoch
                FROM fbref_control.run_target AS target
                JOIN fbref_control.crawl_run AS run
                  ON run.run_id = target.run_id
                JOIN fbref_control.page_frontier AS frontier
                  ON frontier.target_id = target.target_id
                JOIN scope_candidates AS claim_candidate
                  ON claim_candidate.target_id = target.target_id
                LEFT JOIN scope_rollup AS scope
                  ON scope.target_id = frontier.target_id
                JOIN claim_order ON claim_order.target_id = target.target_id
                WHERE ({frozen_acceptance} OR NOT claim_order.enrichment OR claim_order.kind_ordinal <= {normalized_limit // 4}
                  OR NOT EXISTS (SELECT 1 FROM claim_order urgent WHERE NOT urgent.enrichment))
                  AND target.run_id = %s AND run.status = 'running'
                  AND target.status IN ('pending', 'retry')
                  AND frontier.state IN ('queued', 'retry')
                  AND (%s::text[] IS NULL
                       OR frontier.page_kind = ANY(%s::text[]))
                  AND (%s::text[] IS NULL
                       OR frontier.refresh_policy = ANY(%s::text[]))
                  AND (
                    frontier.page_kind = 'competition_index'
                    OR (
                      scope.scope_count > 0
                      AND NOT COALESCE(scope.competition_missing, true)
                      AND NOT COALESCE(scope.has_female, false)
                      AND NOT COALESCE(scope.has_unknown, true)
                      AND NOT COALESCE(scope.inactive_competition, true)
                      AND NOT COALESCE(scope.invalid_season, true)
                      AND (
                        COALESCE(scope.has_competition_scope, false)
                        OR COALESCE(scope.has_current_season, false)
                        OR frontier.refresh_policy = 'historical_once'
                      )
                    )
                  )
                  AND (frontier.page_kind <> 'squad' OR frontier.canonical_url !~ '/(matchlogs|goallogs|history|wages)(/|$)')
                  AND (frontier.next_fetch_at IS NULL
                       OR frontier.next_fetch_at <= clock_timestamp())
                  AND (frontier.retry_after IS NULL
                       OR frontier.retry_after <= clock_timestamp())
                ORDER BY CASE
                    WHEN frontier.refresh_policy = 'historical_once' THEN 0
                    WHEN frontier.page_kind IN ('match', 'schedule') THEN 0
                    WHEN frontier.page_kind IN ('season', 'season_stats', 'squad') THEN 2
                    ELSE 1 END,
                    CASE WHEN frontier.refresh_policy = 'historical_once' THEN frontier.priority ELSE 0 END DESC,
                    target.ordinal
                LIMIT %s
                FOR UPDATE OF frontier SKIP LOCKED
                """,
                (
                    run,
                    run,
                    kinds,
                    kinds,
                    policies,
                    policies,
                    normalized_limit,
                ),
            )
            candidates = _fetchall(cursor)
            for candidate in candidates:
                token = str(uuid.uuid4())
                attempt_id = str(uuid.uuid4())
                epoch = int(candidate["lease_epoch"]) + 1
                refresh = str(candidate["logical_refresh_id"])
                target_id = str(candidate["target_id"])
                cursor.execute(
                    """
                    UPDATE fbref_control.page_frontier
                    SET state = 'leased', claim_token = %s,
                        lease_epoch = %s, lease_run_id = %s,
                        lease_refresh_id = %s, leased_by = %s,
                        lease_expires_at = clock_timestamp()
                            + (%s * interval '1 second'),
                        retry_after = NULL, updated_at = clock_timestamp()
                    WHERE target_id = %s
                    RETURNING lease_expires_at
                    """,
                    (
                        token,
                        epoch,
                        run,
                        refresh,
                        worker,
                        normalized_lease,
                        target_id,
                    ),
                )
                expiry = _fetchone(cursor)
                cursor.execute(
                    """
                    UPDATE fbref_control.run_target
                    SET status = 'leased', updated_at = clock_timestamp()
                    WHERE run_id = %s AND target_id = %s
                      AND logical_refresh_id = %s
                      AND status IN ('pending', 'retry')
                    """,
                    (run, target_id, refresh),
                )
                if cursor.rowcount != 1 or expiry is None:
                    raise StateConflict(f"Could not claim target {target_id}")
                cursor.execute(
                    """
                    SELECT COALESCE(max(attempt_number), 0) + 1 AS number
                    FROM fbref_control.fetch_attempt
                    WHERE logical_refresh_id = %s
                    """,
                    (refresh,),
                )
                attempt_number = int(_fetchone(cursor)["number"])
                cursor.execute(
                    """
                    INSERT INTO fbref_control.fetch_attempt (
                        attempt_id, run_id, target_id, logical_refresh_id,
                        attempt_number, claim_token, lease_epoch, status
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, 'claimed')
                    """,
                    (
                        attempt_id,
                        run,
                        target_id,
                        refresh,
                        attempt_number,
                        token,
                        epoch,
                    ),
                )
                source_ids = candidate["source_ids"]
                if isinstance(source_ids, str):
                    source_ids = json.loads(source_ids)
                leases.append(
                    TargetLease(
                        attempt_id=attempt_id,
                        run_id=run,
                        target_id=target_id,
                        logical_refresh_id=refresh,
                        canonical_url=str(candidate["canonical_url"]),
                        page_kind=str(candidate["page_kind"]),
                        source_ids=dict(source_ids),
                        claim_token=token,
                        lease_epoch=epoch,
                        attempt_number=attempt_number,
                        leased_by=worker,
                        lease_expires_at=expiry["lease_expires_at"],
                    )
                )
        return leases

    def bind_reservation(
        self,
        lease: TargetLease,
        reservation_id: object,
    ) -> None:
        """Attach the pre-request budget reservation to its fenced attempt."""
        reservation = _uuid(reservation_id, "reservation_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status FROM fbref_control.crawl_run
                WHERE run_id = %s FOR UPDATE
                """,
                (lease.run_id,),
            )
            run = _fetchone(cursor)
            if run is None or run["status"] != "running":
                raise LeaseLost(f"Run lease lost for {lease.target_id}")
            cursor.execute(
                """
                SELECT target_id FROM fbref_control.page_frontier
                WHERE target_id = %s AND state = 'leased'
                  AND claim_token = %s AND lease_epoch = %s
                  AND lease_run_id = %s AND lease_refresh_id = %s
                FOR UPDATE
                """,
                (
                    lease.target_id,
                    lease.claim_token,
                    lease.lease_epoch,
                    lease.run_id,
                    lease.logical_refresh_id,
                ),
            )
            if _fetchone(cursor) is None:
                raise LeaseLost(f"Lease lost for {lease.target_id}")
            cursor.execute(
                """
                SELECT logical_refresh_id
                FROM fbref_control.budget_reservation
                WHERE reservation_id = %s AND run_id = %s
                  AND logical_refresh_id = %s AND status = 'reserved'
                FOR UPDATE
                """,
                (
                    reservation,
                    lease.run_id,
                    lease.logical_refresh_id,
                ),
            )
            if _fetchone(cursor) is None:
                raise LeaseLost(
                    f"Budget reservation lost for {lease.target_id}"
                )
            cursor.execute(
                """
                UPDATE fbref_control.fetch_attempt
                SET reservation_id = %s
                WHERE attempt_id = %s AND claim_token = %s
                  AND lease_epoch = %s AND status = 'claimed'
                  AND run_id = %s AND target_id = %s
                  AND logical_refresh_id = %s
                """,
                (
                    reservation,
                    lease.attempt_id,
                    lease.claim_token,
                    lease.lease_epoch,
                    lease.run_id,
                    lease.target_id,
                    lease.logical_refresh_id,
                ),
            )
            if cursor.rowcount != 1:
                raise LeaseLost(f"Could not bind reservation to {lease.target_id}")

    def heartbeat(self, lease: TargetLease, *, lease_seconds: int = 300) -> datetime:
        """Extend only the exact live token/epoch; stale workers fail closed."""
        extension = int(lease_seconds)
        if extension <= 0:
            raise ValueError("lease_seconds must be positive")
        with self._transaction() as cursor:
            cursor.execute(
                """
                UPDATE fbref_control.page_frontier
                SET lease_expires_at = clock_timestamp()
                        + (%s * interval '1 second'),
                    updated_at = clock_timestamp()
                WHERE target_id = %s AND state = 'leased'
                  AND claim_token = %s AND lease_epoch = %s
                  AND lease_run_id = %s
                  AND lease_expires_at > clock_timestamp()
                RETURNING lease_expires_at
                """,
                (
                    extension,
                    lease.target_id,
                    lease.claim_token,
                    lease.lease_epoch,
                    lease.run_id,
                ),
            )
            row = _fetchone(cursor)
            if row is None:
                raise LeaseLost(f"Lease lost for {lease.target_id}")
            cursor.execute(
                """
                UPDATE fbref_control.fetch_attempt
                SET heartbeat_at = clock_timestamp()
                WHERE attempt_id = %s AND status = 'claimed'
                  AND claim_token = %s AND lease_epoch = %s
                """,
                (lease.attempt_id, lease.claim_token, lease.lease_epoch),
            )
            if cursor.rowcount != 1:
                raise LeaseLost(f"Attempt lease lost for {lease.target_id}")
            return row["lease_expires_at"]

    def complete_fetch(
        self,
        lease: TargetLease,
        *,
        http_status: int,
        content_hash: Optional[str],
        raw_manifest_key: Optional[str],
        decoded_bytes: int,
        compressed_bytes: int,
        wire_bytes: int,
        provider_billed_bytes: Optional[int] = None,
        http_request_count: int = 1,
        http_status_history: Optional[Sequence[int]] = None,
        etag: Optional[str] = None,
        last_modified: Optional[str] = None,
        transport_version: Optional[str] = None,
        session_version: Optional[str] = None,
        latency_ms: Optional[int] = None,
        recovered_from_attempt_id: Optional[object] = None,
        next_fetch_at: Optional[datetime] = None,
    ) -> None:
        """Commit fetch evidence only while the exact fenced lease is live."""
        status = int(http_status)
        decoded = _non_negative(decoded_bytes, "decoded_bytes")
        compressed = _non_negative(compressed_bytes, "compressed_bytes")
        wire = _non_negative(wire_bytes, "wire_bytes")
        billed = (
            None
            if provider_billed_bytes is None
            else _non_negative(provider_billed_bytes, "provider_billed_bytes")
        )
        latency = (
            None if latency_ms is None else _non_negative(latency_ms, "latency_ms")
        )
        request_count = _non_negative(
            http_request_count, "http_request_count"
        )
        status_history = tuple(
            int(item)
            for item in (
                (status,) if http_status_history is None else http_status_history
            )
        )
        if len(status_history) > request_count:
            raise ValueError("HTTP status history exceeds request count")
        if any(item < 100 or item > 599 for item in status_history):
            raise ValueError("HTTP status history contains an invalid status")
        recovered_attempt = (
            None
            if recovered_from_attempt_id is None
            else _uuid(recovered_from_attempt_id, "recovered_from_attempt_id")
        )
        if not 200 <= status < 400:
            raise ValueError("A successful fetch requires a 2xx/3xx HTTP status")
        if not content_hash or not raw_manifest_key:
            raise ValueError("A successful fetch requires raw content and manifest")
        with self._transaction() as cursor:
            cursor.execute(
                """
                UPDATE fbref_control.page_frontier
                SET state = 'fetched', next_fetch_at = %s,
                    last_fetched_at = clock_timestamp(),
                    last_http_status = %s,
                    last_content_hash = COALESCE(%s, last_content_hash),
                    last_etag = COALESCE(%s, last_etag),
                    last_modified = COALESCE(%s, last_modified),
                    last_error_class = NULL, last_error_message = NULL,
                    claim_token = NULL, lease_run_id = NULL,
                    lease_refresh_id = NULL, leased_by = NULL,
                    lease_expires_at = NULL, retry_after = NULL,
                    updated_at = clock_timestamp()
                WHERE target_id = %s AND state = 'leased'
                  AND claim_token = %s AND lease_epoch = %s
                  AND lease_run_id = %s AND lease_refresh_id = %s
                  AND lease_expires_at > clock_timestamp()
                RETURNING target_id
                """,
                (
                    next_fetch_at,
                    status,
                    content_hash,
                    etag,
                    last_modified,
                    lease.target_id,
                    lease.claim_token,
                    lease.lease_epoch,
                    lease.run_id,
                    lease.logical_refresh_id,
                ),
            )
            if _fetchone(cursor) is None:
                raise LeaseLost(f"Lease lost for {lease.target_id}")
            cursor.execute(
                """
                UPDATE fbref_control.run_target
                SET status = 'succeeded', updated_at = clock_timestamp()
                WHERE run_id = %s AND target_id = %s
                  AND logical_refresh_id = %s AND status = 'leased'
                """,
                (lease.run_id, lease.target_id, lease.logical_refresh_id),
            )
            if cursor.rowcount != 1:
                raise LeaseLost(f"Run target lease lost for {lease.target_id}")
            cursor.execute(
                """
                UPDATE fbref_control.fetch_attempt
                SET status = 'succeeded', http_status = %s,
                    content_hash = %s, raw_manifest_key = %s,
                    decoded_bytes = %s, compressed_bytes = %s,
                    wire_bytes = %s, provider_billed_bytes = %s,
                    http_request_count = %s, http_status_history = %s,
                    etag = %s, last_modified = %s,
                    transport_version = %s, session_version = %s,
                    latency_ms = %s, heartbeat_at = clock_timestamp(),
                    finished_at = clock_timestamp()
                WHERE attempt_id = %s AND status = 'claimed'
                  AND claim_token = %s AND lease_epoch = %s
                """,
                (
                    status,
                    content_hash,
                    raw_manifest_key,
                    0 if recovered_attempt else decoded,
                    0 if recovered_attempt else compressed,
                    0 if recovered_attempt else wire,
                    None if recovered_attempt else billed,
                    0 if recovered_attempt else request_count,
                    [] if recovered_attempt else list(status_history),
                    etag,
                    last_modified,
                    (
                        "raw-recovery"
                        if recovered_attempt
                        else transport_version
                    ),
                    None if recovered_attempt else session_version,
                    0 if recovered_attempt else latency,
                    lease.attempt_id,
                    lease.claim_token,
                    lease.lease_epoch,
                ),
            )
            if cursor.rowcount != 1:
                raise LeaseLost(f"Attempt lease lost for {lease.target_id}")
            if recovered_attempt is not None:
                source_reservation = make_budget_reservation_id(
                    recovered_attempt
                )
                cursor.execute(
                    """
                    UPDATE fbref_control.fetch_attempt
                    SET reservation_id = COALESCE(
                            reservation_id,
                            (SELECT reservation_id
                             FROM fbref_control.budget_reservation
                             WHERE reservation_id = %s)
                        ),
                        http_status = %s, content_hash = %s,
                        raw_manifest_key = %s, decoded_bytes = %s,
                        compressed_bytes = %s, wire_bytes = %s,
                        provider_billed_bytes = %s,
                        http_request_count = %s, http_status_history = %s,
                        etag = %s,
                        last_modified = %s, transport_version = %s,
                        session_version = %s, latency_ms = %s
                    WHERE attempt_id = %s AND attempt_id <> %s
                      AND run_id = %s AND logical_refresh_id = %s
                    """,
                    (
                        source_reservation,
                        status,
                        content_hash,
                        raw_manifest_key,
                        decoded,
                        compressed,
                        wire,
                        billed,
                        request_count,
                        list(status_history),
                        etag,
                        last_modified,
                        transport_version,
                        session_version,
                        latency,
                        recovered_attempt,
                        lease.attempt_id,
                        lease.run_id,
                        lease.logical_refresh_id,
                    ),
                )
                if cursor.rowcount != 1:
                    raise StateConflict(
                        f"Raw recovery source attempt {recovered_attempt} "
                        "is missing or belongs to another refresh"
                    )

    def finish_fetch(self, lease: TargetLease, **evidence: Any) -> None:
        """Compatibility name used by orchestration for successful completion."""
        self.complete_fetch(lease, **evidence)

    def requeue_unfetched_targets(self, leases: Sequence[TargetLease]) -> int:
        """Return still-leased targets to the queue, untouched by this run.

        Used when the run stops at its budget: these targets were never fetched,
        so they carry no source-failure evidence, must not back off, and must
        stay claimable by the next run.  Their claimed attempt is nevertheless
        closed as ``cancelled`` so no terminal run leaks an active attempt.
        """
        requeued = 0
        with self._transaction() as cursor:
            for lease in leases:
                cursor.execute(
                    """
                    UPDATE fbref_control.page_frontier
                    SET state = 'queued', claim_token = NULL,
                        lease_run_id = NULL, lease_refresh_id = NULL,
                        leased_by = NULL, lease_expires_at = NULL,
                        updated_at = clock_timestamp()
                    WHERE target_id = %s AND state = 'leased'
                      AND claim_token = %s AND lease_epoch = %s
                      AND lease_run_id = %s AND lease_refresh_id = %s
                    RETURNING target_id
                    """,
                    (
                        lease.target_id,
                        lease.claim_token,
                        lease.lease_epoch,
                        lease.run_id,
                        lease.logical_refresh_id,
                    ),
                )
                if _fetchone(cursor) is None:
                    continue
                cursor.execute(
                    """
                    UPDATE fbref_control.run_target
                    SET status = 'skipped', updated_at = clock_timestamp()
                    WHERE run_id = %s AND target_id = %s
                      AND logical_refresh_id = %s AND status = 'leased'
                    """,
                    (lease.run_id, lease.target_id, lease.logical_refresh_id),
                )
                if cursor.rowcount != 1:
                    raise LeaseLost(
                        f"Run target lease lost for {lease.target_id}"
                    )
                cursor.execute(
                    """
                    UPDATE fbref_control.fetch_attempt
                    SET status = 'cancelled',
                        error_class = 'UnfetchedRequeue',
                        error_message =
                            'Target returned before network activity',
                        heartbeat_at = clock_timestamp(),
                        finished_at = clock_timestamp()
                    WHERE attempt_id = %s AND status = 'claimed'
                      AND claim_token = %s AND lease_epoch = %s
                      AND run_id = %s AND target_id = %s
                      AND logical_refresh_id = %s
                    """,
                    (
                        lease.attempt_id,
                        lease.claim_token,
                        lease.lease_epoch,
                        lease.run_id,
                        lease.target_id,
                        lease.logical_refresh_id,
                    ),
                )
                if cursor.rowcount != 1:
                    raise LeaseLost(
                        f"Attempt lease lost for {lease.target_id}"
                    )
                requeued += 1
        return requeued

    def fail_fetch(
        self,
        lease: TargetLease,
        *,
        error_class: object,
        error_message: object,
        retry_delay_seconds: int = 60,
        permanent: bool = False,
        requeue: bool = False,
        http_status: Optional[int] = None,
        wire_bytes: int = 0,
        provider_billed_bytes: Optional[int] = None,
        http_request_count: int = 0,
        http_status_history: Optional[Sequence[int]] = None,
        latency_ms: Optional[int] = None,
        transport_version: Optional[str] = None,
        session_version: Optional[str] = None,
    ) -> None:
        """Record a classified failure and either back off or dead-letter it."""
        retry_delay = _non_negative(retry_delay_seconds, "retry_delay_seconds")
        wire = _non_negative(wire_bytes, "wire_bytes")
        billed = (
            None
            if provider_billed_bytes is None
            else _non_negative(provider_billed_bytes, "provider_billed_bytes")
        )
        latency = (
            None if latency_ms is None else _non_negative(latency_ms, "latency_ms")
        )
        request_count = _non_negative(
            http_request_count, "http_request_count"
        )
        status_history = tuple(
            int(item) for item in (http_status_history or ())
        )
        if len(status_history) > request_count:
            raise ValueError("HTTP status history exceeds request count")
        if any(item < 100 or item > 599 for item in status_history):
            raise ValueError("HTTP status history contains an invalid status")
        transport = (
            None
            if transport_version is None
            else _text(transport_version, "transport_version")
        )
        session = (
            None
            if session_version is None
            else _text(session_version, "session_version")
        )
        if requeue:
            # The attempt is real evidence and is recorded, but the page itself
            # was never judged — the failure was ours (a clearance the source
            # stopped honouring). It must stay immediately claimable, and this
            # run must not count it as an unfinished target.
            frontier_state, target_state = "queued", "skipped"
        elif permanent:
            frontier_state, target_state = "dead", "failed"
        else:
            frontier_state, target_state = "retry", "retry"
        normalized_class = _text(error_class, "error_class")
        normalized_message = _text(error_message, "error_message")[:4000]
        with self._transaction() as cursor:
            cursor.execute(
                """
                UPDATE fbref_control.page_frontier
                SET state = %s,
                    retry_after = CASE WHEN %s THEN NULL ELSE
                        clock_timestamp() + (%s * interval '1 second') END,
                    last_http_status = %s, last_error_class = %s,
                    last_error_message = %s,
                    claim_token = NULL, lease_run_id = NULL,
                    lease_refresh_id = NULL, leased_by = NULL,
                    lease_expires_at = NULL, updated_at = clock_timestamp()
                WHERE target_id = %s AND state = 'leased'
                  AND claim_token = %s AND lease_epoch = %s
                  AND lease_run_id = %s AND lease_refresh_id = %s
                  AND lease_expires_at > clock_timestamp()
                RETURNING target_id
                """,
                (
                    frontier_state,
                    permanent or requeue,
                    retry_delay,
                    http_status,
                    normalized_class,
                    normalized_message,
                    lease.target_id,
                    lease.claim_token,
                    lease.lease_epoch,
                    lease.run_id,
                    lease.logical_refresh_id,
                ),
            )
            if _fetchone(cursor) is None:
                raise LeaseLost(f"Lease lost for {lease.target_id}")
            cursor.execute(
                """
                UPDATE fbref_control.run_target
                SET status = %s, updated_at = clock_timestamp()
                WHERE run_id = %s AND target_id = %s
                  AND logical_refresh_id = %s AND status = 'leased'
                """,
                (
                    target_state,
                    lease.run_id,
                    lease.target_id,
                    lease.logical_refresh_id,
                ),
            )
            if cursor.rowcount != 1:
                raise LeaseLost(f"Run target lease lost for {lease.target_id}")
            cursor.execute(
                """
                UPDATE fbref_control.fetch_attempt
                SET status = 'failed', http_status = %s, wire_bytes = %s,
                    provider_billed_bytes = %s,
                    http_request_count = %s, http_status_history = %s,
                    error_class = %s,
                    error_message = %s, latency_ms = %s,
                    transport_version = %s, session_version = %s,
                    heartbeat_at = clock_timestamp(),
                    finished_at = clock_timestamp()
                WHERE attempt_id = %s AND status = 'claimed'
                  AND claim_token = %s AND lease_epoch = %s
                """,
                (
                    http_status,
                    wire,
                    billed,
                    request_count,
                    list(status_history),
                    normalized_class,
                    normalized_message,
                    latency,
                    transport,
                    session,
                    lease.attempt_id,
                    lease.claim_token,
                    lease.lease_epoch,
                ),
            )
            if cursor.rowcount != 1:
                raise LeaseLost(f"Attempt lease lost for {lease.target_id}")

    def retry_session_fetch(
        self,
        lease: TargetLease,
        *,
        error_class: object,
        error_message: object,
        http_status: Optional[int] = None,
        wire_bytes: int = 0,
        provider_billed_bytes: Optional[int] = None,
        http_request_count: int = 0,
        http_status_history: Optional[Sequence[int]] = None,
        latency_ms: Optional[int] = None,
        transport_version: Optional[str] = None,
        session_version: Optional[str] = None,
    ) -> None:
        """Close a bad session attempt and retry its target in this run.

        Budget reservation settlement is intentionally caller-owned: the
        runner has the authoritative request/byte counters.  The transition
        is immediate and preserves the immutable run target and logical
        refresh identity; ``claim_targets`` creates a fresh fenced attempt.
        """
        self.fail_fetch(
            lease,
            error_class=error_class,
            error_message=error_message,
            retry_delay_seconds=0,
            permanent=False,
            requeue=False,
            http_status=http_status,
            wire_bytes=wire_bytes,
            provider_billed_bytes=provider_billed_bytes,
            http_request_count=http_request_count,
            http_status_history=http_status_history,
            latency_ms=latency_ms,
            transport_version=transport_version,
            session_version=session_version,
        )

    @staticmethod
    def _normalize_dataset_manifest_entry(
        entry: Mapping[str, Any],
    ) -> tuple[
        tuple[str, str, str, str],
        str,
        tuple[str, str, str],
        int,
        Optional[str],
        Optional[str],
        Optional[str],
        bool,
    ]:
        identity = (
            _text(entry["target_id"], "target_id"),
            _text(entry["content_hash"], "content_hash"),
            _text(entry["parser_version"], "parser_version"),
            _text(entry["dataset"], "dataset"),
        )
        normalized_availability = str(entry["availability"]).strip().lower()
        statuses = (
            str(entry["parse_status"]).strip().lower(),
            str(entry["persistence_status"]).strip().lower(),
            str(entry["validation_status"]).strip().lower(),
        )
        if normalized_availability not in _AVAILABILITY_STATES:
            raise ValueError(f"Unknown availability state: {entry['availability']}")
        if any(status not in _DATASET_STATES for status in statuses):
            raise ValueError("Unknown dataset completion state")
        rows = _non_negative(entry.get("row_count", 0), "row_count")
        completed = all(status in {"succeeded", "skipped"} for status in statuses)
        return (
            identity,
            normalized_availability,
            statuses,
            rows,
            entry.get("manifest_key"),
            entry.get("error_class"),
            entry.get("error_message"),
            completed,
        )

    def record_dataset_manifest_batch(
        self,
        entries: Sequence[Mapping[str, Any]],
    ) -> None:
        """Upsert multiple dataset manifests in one sorted transaction."""
        if not entries:
            return
        normalized = [
            self._normalize_dataset_manifest_entry(entry) for entry in entries
        ]
        sorted_keys = sorted({item[0] for item in normalized})
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT target_id, content_hash, parser_version, dataset,
                       availability, parse_status, persistence_status,
                       validation_status, row_count, manifest_key
                FROM fbref_control.dataset_manifest
                WHERE (target_id, content_hash, parser_version, dataset) IN (
                    SELECT * FROM unnest(
                        %s::text[], %s::text[], %s::text[], %s::text[]
                    )
                )
                ORDER BY target_id, content_hash, parser_version, dataset
                FOR UPDATE
                """,
                (
                    [key[0] for key in sorted_keys],
                    [key[1] for key in sorted_keys],
                    [key[2] for key in sorted_keys],
                    [key[3] for key in sorted_keys],
                ),
            )
            existing_by_key = {
                (
                    str(row["target_id"]),
                    str(row["content_hash"]),
                    str(row["parser_version"]),
                    str(row["dataset"]),
                ): row
                for row in _fetchall(cursor)
            }
            pending_upserts: dict[tuple[str, str, str, str], tuple] = {}
            for item in normalized:
                (
                    identity,
                    normalized_availability,
                    statuses,
                    rows,
                    manifest_key,
                    error_class,
                    error_message,
                    completed,
                ) = item
                existing = existing_by_key.get(identity)
                if existing is not None and all(
                    existing[name] in {"succeeded", "skipped"}
                    for name in (
                        "parse_status",
                        "persistence_status",
                        "validation_status",
                    )
                ):
                    requested = (
                        normalized_availability,
                        *statuses,
                        rows,
                        manifest_key,
                    )
                    installed = (
                        existing["availability"],
                        existing["parse_status"],
                        existing["persistence_status"],
                        existing["validation_status"],
                        int(existing["row_count"]),
                        existing["manifest_key"],
                    )
                    if requested != installed:
                        raise StateConflict(
                            "A completed dataset manifest is immutable: "
                            f"{identity[3]} of {identity[0]} "
                            f"({identity[2]}) installed={installed!r} "
                            f"requested={requested!r}"
                        )
                    continue
                pending_upserts[identity] = item
                if completed:
                    existing_by_key[identity] = {
                        "availability": normalized_availability,
                        "parse_status": statuses[0],
                        "persistence_status": statuses[1],
                        "validation_status": statuses[2],
                        "row_count": rows,
                        "manifest_key": manifest_key,
                    }
            if not pending_upserts:
                return
            ordered = [pending_upserts[key] for key in sorted(pending_upserts)]
            cursor.execute(
                """
                INSERT INTO fbref_control.dataset_manifest (
                    target_id, content_hash, parser_version, dataset,
                    availability, parse_status, persistence_status,
                    validation_status, row_count, manifest_key,
                    error_class, error_message, completed_at
                )
                SELECT item.target_id, item.content_hash, item.parser_version,
                       item.dataset, item.availability, item.parse_status,
                       item.persistence_status, item.validation_status,
                       item.row_count, item.manifest_key,
                       item.error_class, item.error_message,
                       CASE WHEN item.completed THEN clock_timestamp() ELSE NULL END
                FROM unnest(
                    %s::text[], %s::text[], %s::text[], %s::text[],
                    %s::text[], %s::text[], %s::text[], %s::text[],
                    %s::bigint[], %s::text[], %s::text[], %s::text[],
                    %s::boolean[]
                ) AS item(
                    target_id, content_hash, parser_version, dataset,
                    availability, parse_status, persistence_status,
                    validation_status, row_count, manifest_key,
                    error_class, error_message, completed
                )
                ON CONFLICT (
                    target_id, content_hash, parser_version, dataset
                ) DO UPDATE SET
                    availability = EXCLUDED.availability,
                    parse_status = EXCLUDED.parse_status,
                    persistence_status = EXCLUDED.persistence_status,
                    validation_status = EXCLUDED.validation_status,
                    row_count = EXCLUDED.row_count,
                    manifest_key = EXCLUDED.manifest_key,
                    error_class = EXCLUDED.error_class,
                    error_message = EXCLUDED.error_message,
                    completed_at = EXCLUDED.completed_at,
                    updated_at = clock_timestamp()
                """,
                (
                    [item[0][0] for item in ordered],
                    [item[0][1] for item in ordered],
                    [item[0][2] for item in ordered],
                    [item[0][3] for item in ordered],
                    [item[1] for item in ordered],
                    [item[2][0] for item in ordered],
                    [item[2][1] for item in ordered],
                    [item[2][2] for item in ordered],
                    [item[3] for item in ordered],
                    [item[4] for item in ordered],
                    [item[5] for item in ordered],
                    [item[6] for item in ordered],
                    [item[7] for item in ordered],
                ),
            )

    def record_dataset_manifest(
        self,
        *,
        target_id: object,
        content_hash: object,
        parser_version: object,
        dataset: object,
        availability: str,
        parse_status: str,
        persistence_status: str,
        validation_status: str,
        row_count: int = 0,
        manifest_key: Optional[str] = None,
        error_class: Optional[str] = None,
        error_message: Optional[str] = None,
    ) -> None:
        """Upsert the independent parse/persist/validation state for a dataset."""
        (
            identity,
            normalized_availability,
            statuses,
            rows,
            manifest_key,
            error_class,
            error_message,
            completed,
        ) = self._normalize_dataset_manifest_entry(
            {
                "target_id": target_id,
                "content_hash": content_hash,
                "parser_version": parser_version,
                "dataset": dataset,
                "availability": availability,
                "parse_status": parse_status,
                "persistence_status": persistence_status,
                "validation_status": validation_status,
                "row_count": row_count,
                "manifest_key": manifest_key,
                "error_class": error_class,
                "error_message": error_message,
            }
        )
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT availability, parse_status, persistence_status,
                       validation_status, row_count, manifest_key
                FROM fbref_control.dataset_manifest
                WHERE target_id = %s AND content_hash = %s
                  AND parser_version = %s AND dataset = %s
                FOR UPDATE
                """,
                identity,
            )
            existing = _fetchone(cursor)
            if existing is not None and all(
                existing[name] in {"succeeded", "skipped"}
                for name in (
                    "parse_status",
                    "persistence_status",
                    "validation_status",
                )
            ):
                requested = (
                    normalized_availability,
                    *statuses,
                    rows,
                    manifest_key,
                )
                installed = (
                    existing["availability"],
                    existing["parse_status"],
                    existing["persistence_status"],
                    existing["validation_status"],
                    int(existing["row_count"]),
                    existing["manifest_key"],
                )
                if requested != installed:
                    raise StateConflict(
                        "A completed dataset manifest is immutable: "
                        f"{identity[3]} of {identity[0]} "
                        f"({identity[2]}) installed={installed!r} "
                        f"requested={requested!r}"
                    )
                return
            cursor.execute(
                """
                INSERT INTO fbref_control.dataset_manifest (
                    target_id, content_hash, parser_version, dataset,
                    availability, parse_status, persistence_status,
                    validation_status, row_count, manifest_key,
                    error_class, error_message, completed_at
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    CASE WHEN %s THEN clock_timestamp() ELSE NULL END
                )
                ON CONFLICT (
                    target_id, content_hash, parser_version, dataset
                ) DO UPDATE SET
                    availability = EXCLUDED.availability,
                    parse_status = EXCLUDED.parse_status,
                    persistence_status = EXCLUDED.persistence_status,
                    validation_status = EXCLUDED.validation_status,
                    row_count = EXCLUDED.row_count,
                    manifest_key = EXCLUDED.manifest_key,
                    error_class = EXCLUDED.error_class,
                    error_message = EXCLUDED.error_message,
                    completed_at = EXCLUDED.completed_at,
                    updated_at = clock_timestamp()
                """,
                (
                    *identity,
                    normalized_availability,
                    *statuses,
                    rows,
                    manifest_key,
                    error_class,
                    error_message,
                    completed,
                ),
            )

    def open_clearance_session(
        self,
        *,
        domain: object,
        session_version: object,
        expires_at: datetime,
        run_id: Optional[object] = None,
        session_id: Optional[object] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> str:
        session = _uuid(session_id or uuid.uuid4(), "session_id")
        run = None if run_id is None else _uuid(run_id, "run_id")
        with self._transaction() as cursor:
            if run is not None:
                # Run-first is the global lock order for paid FBref work.
                # Without this fence, abort_run could scan/close sessions,
                # commit `failed`, and a concurrent opener could insert a new
                # active session immediately afterward through the FK.
                cursor.execute(
                    """
                    SELECT status FROM fbref_control.crawl_run
                    WHERE run_id = %s
                    FOR UPDATE
                    """,
                    (run,),
                )
                locked_run = _fetchone(cursor)
                if locked_run is None or locked_run["status"] != "running":
                    installed_status = (
                        "missing"
                        if locked_run is None
                        else str(locked_run["status"])
                    )
                    raise StateConflict(
                        f"Run {run} must be running before opening a "
                        f"clearance session (status={installed_status})"
                    )
            cursor.execute(
                """
                INSERT INTO fbref_control.clearance_session (
                    session_id, run_id, domain, session_version,
                    expires_at, metadata
                ) VALUES (%s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (session_id) DO NOTHING
                """,
                (
                    session,
                    run,
                    _text(domain, "domain").lower(),
                    _text(session_version, "session_version"),
                    expires_at,
                    _json(metadata),
                ),
            )
            cursor.execute(
                """
                SELECT run_id, domain, session_version, expires_at
                FROM fbref_control.clearance_session
                WHERE session_id = %s
                """,
                (session,),
            )
            row = _fetchone(cursor)
            actual_run = None if row is None or row["run_id"] is None else str(row["run_id"])
            if row is None or (
                actual_run,
                row["domain"],
                row["session_version"],
                row["expires_at"],
            ) != (
                run,
                _text(domain, "domain").lower(),
                _text(session_version, "session_version"),
                expires_at,
            ):
                raise StateConflict(f"session_id {session} has different evidence")
        return session

    def settle_clearance_session_page(
        self,
        session_id: object,
        reservation_id: object,
        *,
        attempt_id: object,
        requests_used: int,
        provider_billed_bytes: int,
        browser_bootstrap_attempts: int = 0,
        browser_bootstrap_requests: int = 0,
        browser_document_bytes: int = 0,
        browser_asset_bytes: int = 0,
        browser_unobserved_bytes: int = 0,
        http_requests: int = 0,
        http_wire_bytes: int = 0,
        decoded_html_bytes: int = 0,
        compressed_raw_bytes: int = 0,
    ) -> dict:
        """Install page evidence and settle its budget exactly once."""

        session = _uuid(session_id, "session_id")
        reservation = _uuid(reservation_id, "reservation_id")
        attempt = _uuid(attempt_id, "attempt_id")
        values = {
            "requests_used": _non_negative(requests_used, "requests_used"),
            "browser_bootstrap_attempts": _non_negative(
                browser_bootstrap_attempts, "browser_bootstrap_attempts"
            ),
            "browser_bootstrap_requests": _non_negative(
                browser_bootstrap_requests, "browser_bootstrap_requests"
            ),
            "browser_document_bytes": _non_negative(
                browser_document_bytes, "browser_document_bytes"
            ),
            "browser_asset_bytes": _non_negative(
                browser_asset_bytes, "browser_asset_bytes"
            ),
            "browser_unobserved_bytes": _non_negative(
                browser_unobserved_bytes, "browser_unobserved_bytes"
            ),
            "http_requests": _non_negative(http_requests, "http_requests"),
            "http_wire_bytes": _non_negative(
                http_wire_bytes, "http_wire_bytes"
            ),
            "decoded_html_bytes": _non_negative(
                decoded_html_bytes, "decoded_html_bytes"
            ),
            "compressed_raw_bytes": _non_negative(
                compressed_raw_bytes, "compressed_raw_bytes"
            ),
            "provider_billed_bytes": _non_negative(
                provider_billed_bytes, "provider_billed_bytes"
            ),
        }
        if values["requests_used"] != (
            values["browser_bootstrap_requests"] + values["http_requests"]
        ):
            raise ValueError(
                "requests_used must equal browser plus HTTP requests"
            )
        immutable = {
            "session_id": session,
            "reservation_id": reservation,
            "attempt_id": attempt,
            **values,
        }
        digest = _evidence_sha256(immutable)

        with self._transaction() as cursor:
            # Discover only; every mutation below follows the global lock order.
            cursor.execute(
                """
                SELECT run_id
                FROM fbref_control.budget_reservation
                WHERE reservation_id = %s
                """,
                (reservation,),
            )
            discovered = _fetchone(cursor)
            if discovered is None:
                raise StateConflict(f"Unknown budget reservation {reservation}")
            run = str(discovered["run_id"])
            cursor.execute(
                """
                SELECT * FROM fbref_control.crawl_run
                WHERE run_id = %s FOR UPDATE
                """,
                (run,),
            )
            crawl_run = _fetchone(cursor)
            if crawl_run is None:
                raise StateConflict(f"Unknown run {run}")
            cursor.execute(
                """
                SELECT * FROM fbref_control.budget_reservation
                WHERE reservation_id = %s FOR UPDATE
                """,
                (reservation,),
            )
            budget_row = _fetchone(cursor)
            if budget_row is None or str(budget_row["run_id"]) != run:
                raise StateConflict(
                    f"Reservation {reservation} changed owning run"
                )
            cursor.execute(
                """
                SELECT * FROM fbref_control.clearance_session
                WHERE session_id = %s FOR UPDATE
                """,
                (session,),
            )
            clearance = _fetchone(cursor)
            if clearance is None or str(clearance.get("run_id")) != run:
                raise StateConflict(
                    f"Clearance session {session} belongs to another run"
                )
            cursor.execute(
                """
                SELECT *
                FROM fbref_control.clearance_session_tail_reservation
                WHERE session_id = %s FOR UPDATE
                """,
                (session,),
            )
            tail = _fetchone(cursor)
            if tail is None or str(tail["run_id"]) != run:
                raise StateConflict(
                    f"Clearance session {session} has no tail reservation"
                )

            cursor.execute(
                """
                SELECT reservation_id, session_id, run_id, attempt_id,
                       evidence_sha256
                FROM fbref_control.clearance_session_page_accounting
                WHERE reservation_id = %s OR attempt_id = %s
                ORDER BY reservation_id
                FOR UPDATE
                """,
                (reservation, attempt),
            )
            installed_rows = _fetchall(cursor)
            if installed_rows:
                if len(installed_rows) != 1:
                    raise StateConflict("Persistent page evidence is duplicated")
                installed = installed_rows[0]
                if (
                    str(installed["reservation_id"]) != reservation
                    or str(installed["session_id"]) != session
                    or str(installed["run_id"]) != run
                    or str(installed["attempt_id"]) != attempt
                    or str(installed["evidence_sha256"]) != digest
                    or str(budget_row["status"]) != "settled"
                    or int(budget_row["requests_used"]) != values["requests_used"]
                    or int(budget_row["bytes_used"])
                    != values["provider_billed_bytes"]
                ):
                    raise StateConflict(
                        f"Reservation {reservation} was settled differently"
                    )
                page_over_reservation = (
                    values["requests_used"]
                    > int(budget_row["requests_reserved"])
                    or values["provider_billed_bytes"]
                    > int(budget_row["bytes_reserved"])
                )
                return {
                    **immutable,
                    "run_id": run,
                    "evidence_sha256": digest,
                    "idempotent": True,
                    "budget_exceeded": bool(crawl_run["budget_exceeded"]),
                    "budget_exceeded_before_page": None,
                    "budget_exceeded_by_page": False,
                    "page_over_reservation": page_over_reservation,
                }

            if clearance["status"] != "active" or tail["status"] != "reserved":
                raise StateConflict(
                    f"Clearance session {session} is not open for page settlement"
                )
            if budget_row["status"] != "reserved":
                raise StateConflict(
                    f"Reservation {reservation} has no page evidence"
                )
            budget_exceeded_before_page = bool(
                crawl_run["budget_exceeded"]
            )
            page_over_reservation = (
                values["requests_used"]
                > int(budget_row["requests_reserved"])
                or values["provider_billed_bytes"]
                > int(budget_row["bytes_reserved"])
            )
            cursor.execute(
                """
                SELECT run_id, reservation_id
                FROM fbref_control.fetch_attempt
                WHERE attempt_id = %s
                """,
                (attempt,),
            )
            attempt_row = _fetchone(cursor)
            if (
                attempt_row is None
                or str(attempt_row["run_id"]) != run
                or str(attempt_row.get("reservation_id")) != reservation
            ):
                raise StateConflict(
                    f"Attempt {attempt} is not bound to reservation {reservation}"
                )

            cursor.execute(
                """
                INSERT INTO fbref_control.clearance_session_page_accounting (
                    reservation_id, session_id, run_id, attempt_id,
                    requests_used, browser_bootstrap_attempts,
                    browser_bootstrap_requests, browser_document_bytes,
                    browser_asset_bytes, browser_unobserved_bytes,
                    http_requests, http_wire_bytes, decoded_html_bytes,
                    compressed_raw_bytes, provider_billed_bytes,
                    evidence_sha256
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s
                )
                """,
                (
                    reservation,
                    session,
                    run,
                    attempt,
                    values["requests_used"],
                    values["browser_bootstrap_attempts"],
                    values["browser_bootstrap_requests"],
                    values["browser_document_bytes"],
                    values["browser_asset_bytes"],
                    values["browser_unobserved_bytes"],
                    values["http_requests"],
                    values["http_wire_bytes"],
                    values["decoded_html_bytes"],
                    values["compressed_raw_bytes"],
                    values["provider_billed_bytes"],
                    digest,
                ),
            )
            cursor.execute(
                """
                UPDATE fbref_control.budget_reservation
                SET status = 'settled', requests_used = %s, bytes_used = %s,
                    settled_at = clock_timestamp()
                WHERE reservation_id = %s AND status = 'reserved'
                """,
                (
                    values["requests_used"],
                    values["provider_billed_bytes"],
                    reservation,
                ),
            )
            if cursor.rowcount != 1:
                raise StateConflict(
                    f"Reservation {reservation} lost page settlement race"
                )
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET requests_reserved = requests_reserved - %s,
                    bytes_reserved = bytes_reserved - %s,
                    requests_used = requests_used + %s,
                    bytes_used = bytes_used + %s,
                    budget_exceeded = budget_exceeded
                        OR requests_used + %s > request_limit
                        OR bytes_used + %s > byte_limit,
                    updated_at = clock_timestamp()
                WHERE run_id = %s
                  AND requests_reserved >= %s
                  AND bytes_reserved >= %s
                RETURNING budget_exceeded
                """,
                (
                    int(budget_row["requests_reserved"]),
                    int(budget_row["bytes_reserved"]),
                    values["requests_used"],
                    values["provider_billed_bytes"],
                    values["requests_used"],
                    values["provider_billed_bytes"],
                    run,
                    int(budget_row["requests_reserved"]),
                    int(budget_row["bytes_reserved"]),
                ),
            )
            run_after = _fetchone(cursor)
            if run_after is None:
                raise StateConflict(f"Run {run} disappeared during settlement")
            cursor.execute(
                """
                UPDATE fbref_control.clearance_session
                SET browser_bootstrap_attempts =
                        browser_bootstrap_attempts + %s,
                    browser_bootstrap_requests =
                        browser_bootstrap_requests + %s,
                    browser_document_bytes = browser_document_bytes + %s,
                    browser_asset_bytes = browser_asset_bytes + %s,
                    browser_unobserved_bytes =
                        browser_unobserved_bytes + %s,
                    http_requests = http_requests + %s,
                    http_wire_bytes = http_wire_bytes + %s,
                    decoded_html_bytes = decoded_html_bytes + %s,
                    compressed_raw_bytes = compressed_raw_bytes + %s
                WHERE session_id = %s AND status = 'active'
                """,
                (
                    values["browser_bootstrap_attempts"],
                    values["browser_bootstrap_requests"],
                    values["browser_document_bytes"],
                    values["browser_asset_bytes"],
                    values["browser_unobserved_bytes"],
                    values["http_requests"],
                    values["http_wire_bytes"],
                    values["decoded_html_bytes"],
                    values["compressed_raw_bytes"],
                    session,
                ),
            )
            if cursor.rowcount != 1:
                raise StateConflict(
                    f"Clearance session {session} lost page settlement race"
                )
            budget_exceeded_after_page = bool(
                run_after["budget_exceeded"]
            )
            return {
                **immutable,
                "run_id": run,
                "evidence_sha256": digest,
                "idempotent": False,
                "budget_exceeded": budget_exceeded_after_page,
                "budget_exceeded_before_page": (
                    budget_exceeded_before_page
                ),
                "budget_exceeded_by_page": (
                    not budget_exceeded_before_page
                    and budget_exceeded_after_page
                ),
                "page_over_reservation": page_over_reservation,
            }

    def record_session_metrics(
        self,
        session_id: object,
        *,
        browser_bootstrap_attempts: int = 0,
        browser_bootstrap_requests: int = 0,
        browser_document_bytes: int = 0,
        browser_asset_bytes: int = 0,
        browser_unobserved_bytes: int = 0,
        http_requests: int = 0,
        http_wire_bytes: int = 0,
        decoded_html_bytes: int = 0,
        compressed_raw_bytes: int = 0,
        provider_billed_bytes: Optional[int] = None,
    ) -> dict:
        """Increment disjoint byte counters; billing stays NULL when unknown."""
        session = _uuid(session_id, "session_id")
        values = tuple(
            _non_negative(value, name)
            for value, name in (
                (browser_bootstrap_attempts, "browser_bootstrap_attempts"),
                (browser_bootstrap_requests, "browser_bootstrap_requests"),
                (browser_document_bytes, "browser_document_bytes"),
                (browser_asset_bytes, "browser_asset_bytes"),
                (browser_unobserved_bytes, "browser_unobserved_bytes"),
                (http_requests, "http_requests"),
                (http_wire_bytes, "http_wire_bytes"),
                (decoded_html_bytes, "decoded_html_bytes"),
                (compressed_raw_bytes, "compressed_raw_bytes"),
            )
        )
        billed = (
            None
            if provider_billed_bytes is None
            else _non_negative(provider_billed_bytes, "provider_billed_bytes")
        )
        with self._transaction() as cursor:
            cursor.execute(
                """
                UPDATE fbref_control.clearance_session
                SET browser_bootstrap_attempts =
                        browser_bootstrap_attempts + %s,
                    browser_bootstrap_requests =
                        browser_bootstrap_requests + %s,
                    browser_document_bytes = browser_document_bytes + %s,
                    browser_asset_bytes = browser_asset_bytes + %s,
                    browser_unobserved_bytes = browser_unobserved_bytes + %s,
                    http_requests = http_requests + %s,
                    http_wire_bytes = http_wire_bytes + %s,
                    decoded_html_bytes = decoded_html_bytes + %s,
                    compressed_raw_bytes = compressed_raw_bytes + %s,
                    provider_billed_bytes = CASE
                        WHEN %s IS NULL THEN provider_billed_bytes
                        ELSE COALESCE(provider_billed_bytes, 0) + %s
                    END
                WHERE session_id = %s AND status = 'active'
                RETURNING *
                """,
                (*values, billed, billed, session),
            )
            row = _fetchone(cursor)
            if row is None:
                raise StateConflict(f"Clearance session {session} is not active")
            return row

    def settle_clearance_session_tail(
        self,
        session_id: object,
        receipt: object,
    ) -> dict:
        """Install one strict-close receipt and settle its exact tail once."""

        session = _uuid(session_id, "session_id")
        names = (
            "session_id",
            "meter",
            "baseline_provider_bytes",
            "page_provider_bytes",
            "authoritative_provider_bytes",
            "tail_provider_bytes",
        )
        if isinstance(receipt, Mapping):
            supplied = {name: receipt.get(name) for name in names}
        else:
            supplied = {name: getattr(receipt, name, None) for name in names}
        if _uuid(supplied["session_id"], "receipt.session_id") != session:
            raise StateConflict("Persistent receipt belongs to another session")
        if str(supplied["meter"] or "") != "proxy_filter_provider_path_v2":
            raise StateConflict("Persistent receipt has an unsupported meter")
        values = {
            name: _non_negative(supplied[name], name)
            for name in names[2:]
        }
        if values["authoritative_provider_bytes"] != (
            values["page_provider_bytes"] + values["tail_provider_bytes"]
        ):
            raise StateConflict("Persistent receipt byte equation is invalid")
        immutable = {
            "session_id": session,
            "meter": "proxy_filter_provider_path_v2",
            **values,
        }
        digest = _evidence_sha256(immutable)

        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT run_id, reservation_id
                FROM fbref_control.clearance_session_tail_reservation
                WHERE session_id = %s
                """,
                (session,),
            )
            discovered = _fetchone(cursor)
            if discovered is None:
                raise StateConflict(
                    f"Clearance session {session} has no tail reservation"
                )
            run = str(discovered["run_id"])
            reservation = str(discovered["reservation_id"])
            cursor.execute(
                """
                SELECT * FROM fbref_control.crawl_run
                WHERE run_id = %s FOR UPDATE
                """,
                (run,),
            )
            crawl_run = _fetchone(cursor)
            if crawl_run is None:
                raise StateConflict(f"Unknown run {run}")
            cursor.execute(
                """
                SELECT * FROM fbref_control.budget_reservation
                WHERE reservation_id = %s FOR UPDATE
                """,
                (reservation,),
            )
            budget_row = _fetchone(cursor)
            cursor.execute(
                """
                SELECT * FROM fbref_control.clearance_session
                WHERE session_id = %s FOR UPDATE
                """,
                (session,),
            )
            clearance = _fetchone(cursor)
            cursor.execute(
                """
                SELECT *
                FROM fbref_control.clearance_session_tail_reservation
                WHERE session_id = %s FOR UPDATE
                """,
                (session,),
            )
            tail = _fetchone(cursor)
            if (
                budget_row is None
                or clearance is None
                or tail is None
                or str(budget_row["run_id"]) != run
                or str(clearance.get("run_id")) != run
                or str(tail["run_id"]) != run
                or str(tail["reservation_id"]) != reservation
            ):
                raise StateConflict(
                    f"Clearance session {session} tail ownership changed"
                )
            cursor.execute(
                """
                SELECT reservation_id, provider_billed_bytes
                FROM fbref_control.clearance_session_page_accounting
                WHERE session_id = %s
                ORDER BY reservation_id
                FOR UPDATE
                """,
                (session,),
            )
            pages = _fetchall(cursor)
            durable_page_sum = sum(
                int(row["provider_billed_bytes"]) for row in pages
            )
            if durable_page_sum != values["page_provider_bytes"]:
                raise StateConflict(
                    "Persistent receipt page sum differs from durable evidence"
                )
            if int(tail["baseline_provider_bytes"]) != values[
                "baseline_provider_bytes"
            ]:
                raise StateConflict(
                    "Persistent receipt baseline differs from reservation"
                )

            if tail["status"] == "settled":
                if (
                    budget_row["status"] != "settled"
                    or int(budget_row["requests_used"]) != 0
                    or int(budget_row["bytes_used"])
                    != values["tail_provider_bytes"]
                    or int(tail["page_provider_bytes"])
                    != values["page_provider_bytes"]
                    or int(tail["authoritative_provider_bytes"])
                    != values["authoritative_provider_bytes"]
                    or int(tail["tail_provider_bytes"])
                    != values["tail_provider_bytes"]
                    or str(tail["settlement_sha256"]) != digest
                    or int(clearance["provider_billed_bytes"])
                    != values["authoritative_provider_bytes"]
                ):
                    raise StateConflict(
                        f"Clearance session {session} tail was settled differently"
                    )
                tail_over_reservation = (
                    values["tail_provider_bytes"]
                    > int(budget_row["bytes_reserved"])
                )
                return {
                    **immutable,
                    "run_id": run,
                    "reservation_id": reservation,
                    "settlement_sha256": digest,
                    "idempotent": True,
                    "budget_exceeded_before_tail": None,
                    "budget_exceeded_by_tail": False,
                    "tail_over_reservation": tail_over_reservation,
                    "terminal": (
                        bool(crawl_run["budget_exceeded"])
                        or tail_over_reservation
                    ),
                }
            if tail["status"] != "reserved":
                raise StateConflict(
                    f"Clearance session {session} tail is not settleable"
                )
            if clearance["status"] != "active":
                raise StateConflict(
                    f"Clearance session {session} closed before exact settlement"
                )
            if budget_row["status"] != "reserved":
                raise StateConflict(
                    f"Tail reservation {reservation} was settled without evidence"
                )

            budget_exceeded_before_tail = bool(
                crawl_run["budget_exceeded"]
            )
            tail_over_reservation = (
                values["tail_provider_bytes"]
                > int(budget_row["bytes_reserved"])
            )
            cursor.execute(
                """
                UPDATE fbref_control.budget_reservation
                SET status = 'settled', requests_used = 0, bytes_used = %s,
                    settled_at = clock_timestamp()
                WHERE reservation_id = %s AND status = 'reserved'
                """,
                (values["tail_provider_bytes"], reservation),
            )
            if cursor.rowcount != 1:
                raise StateConflict(
                    f"Tail reservation {reservation} lost settlement race"
                )
            cursor.execute(
                """
                UPDATE fbref_control.crawl_run
                SET bytes_reserved = bytes_reserved - %s,
                    bytes_used = bytes_used + %s,
                    budget_exceeded = budget_exceeded
                        OR bytes_used + %s > byte_limit,
                    updated_at = clock_timestamp()
                WHERE run_id = %s
                  AND bytes_reserved >= %s
                RETURNING budget_exceeded
                """,
                (
                    int(budget_row["bytes_reserved"]),
                    values["tail_provider_bytes"],
                    values["tail_provider_bytes"],
                    run,
                    int(budget_row["bytes_reserved"]),
                ),
            )
            run_after = _fetchone(cursor)
            if run_after is None:
                raise StateConflict(f"Run {run} disappeared during tail settlement")
            cursor.execute(
                """
                UPDATE fbref_control.clearance_session
                SET provider_billed_bytes = %s
                WHERE session_id = %s AND status = 'active'
                  AND provider_billed_bytes IS NULL
                """,
                (values["authoritative_provider_bytes"], session),
            )
            if cursor.rowcount != 1:
                raise StateConflict(
                    f"Clearance session {session} lost final counter settlement"
                )
            cursor.execute(
                """
                UPDATE fbref_control.clearance_session_tail_reservation
                SET status = 'settled', page_provider_bytes = %s,
                    authoritative_provider_bytes = %s,
                    tail_provider_bytes = %s, settlement_sha256 = %s,
                    settled_at = clock_timestamp()
                WHERE session_id = %s AND status = 'reserved'
                """,
                (
                    values["page_provider_bytes"],
                    values["authoritative_provider_bytes"],
                    values["tail_provider_bytes"],
                    digest,
                    session,
                ),
            )
            if cursor.rowcount != 1:
                raise StateConflict(
                    f"Clearance session {session} lost tail evidence settlement"
                )
            budget_exceeded_after_tail = bool(
                run_after["budget_exceeded"]
            )
            budget_exceeded_by_tail = (
                not budget_exceeded_before_tail
                and budget_exceeded_after_tail
            )
            return {
                **immutable,
                "run_id": run,
                "reservation_id": reservation,
                "settlement_sha256": digest,
                "idempotent": False,
                "budget_exceeded_before_tail": (
                    budget_exceeded_before_tail
                ),
                "budget_exceeded_by_tail": budget_exceeded_by_tail,
                "tail_over_reservation": tail_over_reservation,
                "terminal": (
                    budget_exceeded_after_tail or tail_over_reservation
                ),
            }

    def assert_persistent_metering_reconciled(self, run_id: object) -> dict:
        """Fail unless every persistent session and the run ledger agree."""

        run = _uuid(run_id, "run_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                SELECT status, requests_used, bytes_used,
                       requests_reserved, bytes_reserved, metadata
                FROM fbref_control.crawl_run
                WHERE run_id = %s FOR UPDATE
                """,
                (run,),
            )
            crawl_run = _fetchone(cursor)
            if crawl_run is None:
                raise StateConflict(f"Unknown run {run}")
            metadata = _json_mapping(
                crawl_run.get("metadata") or {}, "crawl run metadata"
            )
            if metadata.get("persistent_http_session") is not True:
                raise StateConflict("Run is not pinned to persistent metering")
            cursor.execute(
                """
                SELECT count(*) AS sessions,
                       count(*) FILTER (WHERE tail.status = 'reserved')
                           AS reserved_tails,
                       count(*) FILTER (WHERE tail.status = 'aborted')
                           AS aborted_tails,
                       count(*) FILTER (WHERE session.status = 'active')
                           AS active_sessions,
                       count(*) FILTER (
                           WHERE tail.session_id IS NULL
                              OR tail.status <> 'settled'
                              OR session.provider_billed_bytes IS NULL
                              OR tail.authoritative_provider_bytes
                                   <> session.provider_billed_bytes
                              OR tail.page_provider_bytes <> COALESCE((
                                  SELECT sum(page.provider_billed_bytes)
                                  FROM fbref_control.clearance_session_page_accounting
                                      AS page
                                  WHERE page.session_id = session.session_id
                              ), 0)
                              OR tail_budget.status <> 'settled'
                              OR tail_budget.requests_used <> 0
                              OR tail_budget.bytes_used
                                   <> tail.tail_provider_bytes
                       ) AS inexact_sessions,
                       COALESCE(sum(
                           CASE WHEN tail.status = 'settled'
                                THEN tail.authoritative_provider_bytes
                                ELSE 0 END
                       ), 0) AS provider_bytes
                FROM fbref_control.clearance_session AS session
                LEFT JOIN fbref_control.clearance_session_tail_reservation AS tail
                  ON tail.session_id = session.session_id
                LEFT JOIN fbref_control.budget_reservation AS tail_budget
                  ON tail_budget.reservation_id = tail.reservation_id
                WHERE session.run_id = %s
                """,
                (run,),
            )
            sessions = _fetchone(cursor) or {}
            if any(
                int(sessions.get(name) or 0)
                for name in (
                    "reserved_tails",
                    "aborted_tails",
                    "active_sessions",
                    "inexact_sessions",
                )
            ):
                raise StateConflict(
                    f"Run {run} has unresolved persistent metering"
                )
            cursor.execute(
                """
                SELECT COALESCE(sum(page.requests_used), 0) AS requests_used,
                       count(*) AS accounted_pages,
                       count(*) FILTER (
                           WHERE budget.status <> 'settled'
                              OR budget.requests_used <> page.requests_used
                              OR budget.bytes_used
                                   <> page.provider_billed_bytes
                       ) AS invalid_page_budgets,
                       (
                           SELECT count(*)
                           FROM fbref_control.budget_reservation AS budget
                           LEFT JOIN
                             fbref_control.clearance_session_tail_reservation AS tail
                             ON tail.reservation_id = budget.reservation_id
                           WHERE budget.run_id = %s
                             AND tail.reservation_id IS NULL
                       ) AS target_reservations
                FROM fbref_control.clearance_session_page_accounting AS page
                JOIN fbref_control.budget_reservation AS budget
                  ON budget.reservation_id = page.reservation_id
                WHERE page.run_id = %s
                """,
                (run, run),
            )
            pages = _fetchone(cursor) or {}
            provider_bytes = int(sessions.get("provider_bytes") or 0)
            requests = int(pages.get("requests_used") or 0)
            accounted = int(pages.get("accounted_pages") or 0)
            invalid_page_budgets = int(
                pages.get("invalid_page_budgets") or 0
            )
            target_reservations = int(pages.get("target_reservations") or 0)
            if (
                provider_bytes != int(crawl_run["bytes_used"])
                or requests != int(crawl_run["requests_used"])
                or int(crawl_run["requests_reserved"]) != 0
                or int(crawl_run["bytes_reserved"]) != 0
                or accounted != target_reservations
                or invalid_page_budgets != 0
            ):
                raise StateConflict(
                    f"Run {run} persistent meter does not reconcile"
                )
            return {
                "run_id": run,
                "sessions": int(sessions.get("sessions") or 0),
                "provider_billed_bytes": provider_bytes,
                "requests_used": requests,
                "pages": accounted,
                "reconciled": True,
            }

    def close_clearance_session(
        self,
        session_id: object,
        *,
        status: str = "closed",
    ) -> None:
        normalized_status = str(status).strip().lower()
        if normalized_status not in {"closed", "expired", "failed"}:
            raise ValueError("Session terminal status is invalid")
        session = _uuid(session_id, "session_id")
        with self._transaction() as cursor:
            cursor.execute(
                """
                UPDATE fbref_control.clearance_session
                SET status = %s, closed_at = clock_timestamp()
                WHERE session_id = %s AND status = 'active'
                """,
                (normalized_status, session),
            )
            if cursor.rowcount != 1:
                cursor.execute(
                    """
                    SELECT status FROM fbref_control.clearance_session
                    WHERE session_id = %s
                    """,
                    (session,),
                )
                row = _fetchone(cursor)
                if row is None or row["status"] != normalized_status:
                    raise StateConflict(f"Session {session} cannot be closed")

    def reserve_domain_slot(
        self,
        domain: object = "fbref.com",
        *,
        interval_seconds: float = DEFAULT_DOMAIN_INTERVAL_SECONDS,
    ) -> ThrottleSlot:
        """Atomically reserve one globally spaced request time for a domain."""
        normalized_domain = _text(domain, "domain").lower()
        interval = float(interval_seconds)
        if interval < MIN_DOMAIN_INTERVAL_SECONDS:
            raise ValueError(
                "interval_seconds must respect the FBref "
                f"{MIN_DOMAIN_INTERVAL_SECONDS:g}-second source minimum"
            )
        token = str(uuid.uuid4())
        with self._transaction() as cursor:
            cursor.execute(
                """
                INSERT INTO fbref_control.domain_throttle (
                    domain, next_request_at, lease_epoch, last_slot_token
                ) VALUES (
                    %s,
                    clock_timestamp() + (%s * interval '1 second'),
                    1,
                    %s
                )
                ON CONFLICT (domain) DO UPDATE SET
                    next_request_at = GREATEST(
                        fbref_control.domain_throttle.next_request_at,
                        clock_timestamp()
                    ) + (%s * interval '1 second'),
                    lease_epoch =
                        fbref_control.domain_throttle.lease_epoch + 1,
                    last_slot_token = EXCLUDED.last_slot_token,
                    updated_at = clock_timestamp()
                RETURNING
                    next_request_at - (%s * interval '1 second')
                        AS scheduled_at,
                    lease_epoch
                """,
                (normalized_domain, interval, token, interval, interval),
            )
            row = _fetchone(cursor)
            if row is None:
                raise ControlStoreError("Domain throttle returned no slot")
            return ThrottleSlot(
                domain=normalized_domain,
                slot_token=token,
                lease_epoch=int(row["lease_epoch"]),
                scheduled_at=row["scheduled_at"],
            )


class _CursorBoundControlStore(ControlStore):
    """Run ordinary control operations inside one caller-owned transaction."""

    def __init__(self, *, base: ControlStore, cursor: Any) -> None:
        super().__init__(
            base.db_uri,
            connection_factory=base._connection_factory,
        )
        self._bound_cursor = cursor

    @contextmanager
    def _transaction(self, existing_cursor: Any = None):
        if existing_cursor not in {None, self._bound_cursor}:
            raise ControlStoreError(
                "bound control transaction cannot change its cursor"
            )
        yield self._bound_cursor

    @contextmanager
    def _registry_scope_transaction(self):
        yield self._bound_cursor


class _CursorBoundReplayControlStore(ControlStore):
    """Map source identities to disposable replay rows on one transaction."""

    def __init__(
        self,
        *,
        base: ControlStore,
        cursor: Any,
        replay_run_id: str,
        source_run_id: str,
        mode: str,
        targets: Sequence[Mapping[str, Any]],
    ) -> None:
        super().__init__(
            base.db_uri, connection_factory=base._connection_factory
        )
        self._bound_cursor = cursor
        self._replay_run_id = replay_run_id
        self._source_run_id = source_run_id
        self._mode = mode
        self._targets = [dict(target) for target in targets]
        self._target_by_source = {
            target["target_id"]: target for target in self._targets
        }
        self._replay_target_by_source = {
            target["target_id"]: make_replay_control_target_id(
                replay_run_id, target["target_id"]
            )
            for target in self._targets
        }
        self._source_target_by_replay = {
            replay_target: source_target
            for source_target, replay_target in (
                self._replay_target_by_source.items()
            )
        }
        self._replay_refresh_by_source = {
            target["logical_refresh_id"]: make_replay_control_refresh_id(
                replay_run_id, target["logical_refresh_id"]
            )
            for target in self._targets
        }
        self._leases: dict[str, ObservationLease] = {}
        self._guarded_targets: set[str] = set()
        self.effects: Optional[dict[str, Any]] = None

    @contextmanager
    def _transaction(self, existing_cursor: Any = None):
        if existing_cursor not in {None, self._bound_cursor}:
            raise ControlStoreError(
                "replay control transaction cannot change its cursor"
            )
        yield self._bound_cursor

    def _source_target(self, target_id: object) -> str:
        target = _text(target_id, "target_id")
        if target not in self._replay_target_by_source:
            raise StateConflict("replay control target is outside its cohort")
        return target

    def _source_refresh(self, logical_refresh_id: object) -> str:
        refresh = _uuid(logical_refresh_id, "logical_refresh_id")
        if refresh not in self._replay_refresh_by_source:
            raise StateConflict(
                "replay control logical refresh is outside its cohort"
            )
        return refresh

    def claim_observation_processing(
        self,
        *,
        logical_refresh_id: object,
        target_id: object,
        content_hash: object,
        parser_version: object,
        typed_parser_version: object,
        stateful_parser_version: object,
        lease_seconds: int = 3600,
    ) -> Optional[ObservationLease]:
        source_target = self._source_target(target_id)
        source_refresh = self._source_refresh(logical_refresh_id)
        descriptor = self._target_by_source[source_target]
        if (
            descriptor["logical_refresh_id"] != source_refresh
            or descriptor["content_hash"]
            != _text(content_hash, "content_hash")
        ):
            raise StateConflict("replay observation differs from its source")
        return super().claim_observation_processing(
            logical_refresh_id=self._replay_refresh_by_source[source_refresh],
            target_id=self._replay_target_by_source[source_target],
            content_hash=content_hash,
            parser_version=parser_version,
            typed_parser_version=typed_parser_version,
            stateful_parser_version=stateful_parser_version,
            lease_seconds=lease_seconds,
        )

    def _claim_all(self) -> None:
        for target in self._targets:
            lease = self.claim_observation_processing(
                logical_refresh_id=target["logical_refresh_id"],
                target_id=target["target_id"],
                content_hash=target["content_hash"],
                parser_version=target["parser_version"],
                typed_parser_version=target["typed_parser_version"],
                stateful_parser_version=target[
                    "stateful_parser_version"
                ],
            )
            if lease is None:
                raise StateConflict(
                    "disposable replay observation could not be claimed"
                )
            self._leases[target["logical_refresh_id"]] = lease

    def observation_lease(
        self, source_logical_refresh_id: object
    ) -> ObservationLease:
        source_refresh = self._source_refresh(source_logical_refresh_id)
        try:
            return self._leases[source_refresh]
        except KeyError as exc:  # pragma: no cover - _claim_all is exhaustive
            raise StateConflict("replay observation lease is missing") from exc

    @contextmanager
    def guard_latest_content(
        self,
        target_id: object,
        content_hash: object,
        logical_refresh_id: object,
    ):
        source_target = self._source_target(target_id)
        source_refresh = self._source_refresh(logical_refresh_id)
        descriptor = self._target_by_source[source_target]
        if descriptor["logical_refresh_id"] != source_refresh:
            raise StateConflict("replay latest guard differs from its source")
        with super().guard_latest_content(
            self._replay_target_by_source[source_target],
            content_hash,
            self._replay_refresh_by_source[source_refresh],
        ) as latest:
            if latest is True:
                self._guarded_targets.add(source_target)
            yield latest

    @contextmanager
    def guard_latest_contents(self, guards):
        raise ControlStoreError(
            "replay control maps identities per target; use guard_latest_content"
        )
        yield  # pragma: no cover

    def record_dataset_manifest_batch(
        self,
        entries: Sequence[Mapping[str, Any]],
    ) -> None:
        if not entries:
            return
        translated = []
        for entry in entries:
            source_target = self._source_target(entry["target_id"])
            item = dict(entry)
            item["target_id"] = self._replay_target_by_source[source_target]
            translated.append(item)
        super().record_dataset_manifest_batch(translated)

    def record_dataset_manifest(
        self,
        *,
        target_id: object,
        content_hash: object,
        parser_version: object,
        dataset: object,
        availability: str,
        parse_status: str,
        persistence_status: str,
        validation_status: str,
        row_count: int = 0,
        manifest_key: Optional[str] = None,
        error_class: Optional[str] = None,
        error_message: Optional[str] = None,
    ) -> None:
        source_target = self._source_target(target_id)
        super().record_dataset_manifest(
            target_id=self._replay_target_by_source[source_target],
            content_hash=content_hash,
            parser_version=parser_version,
            dataset=dataset,
            availability=availability,
            parse_status=parse_status,
            persistence_status=persistence_status,
            validation_status=validation_status,
            row_count=row_count,
            manifest_key=manifest_key,
            error_class=error_class,
            error_message=error_message,
        )

    def _capture_effects(self) -> dict[str, Any]:
        replay_targets = set(self._source_target_by_replay)
        self._bound_cursor.execute(
            """
            SELECT target.ordinal, target.target_id AS replay_target_id,
                   target.logical_refresh_id,
                   target.status AS target_status,
                   frontier.page_kind, frontier.source_ids,
                   frontier.state AS frontier_state,
                   frontier.last_content_hash,
                   observation.content_hash,
                   observation.parser_version,
                   observation.typed_parser_version,
                   observation.stateful_parser_version,
                   observation.status AS observation_status,
                   observation.generic_status, observation.typed_status,
                   observation.stateful_status,
                   observation.validation_status
            FROM fbref_control.run_target AS target
            JOIN fbref_control.page_frontier AS frontier
              ON frontier.target_id = target.target_id
            JOIN fbref_control.observation_processing AS observation
              ON observation.logical_refresh_id = target.logical_refresh_id
            WHERE target.run_id = %s
            ORDER BY target.ordinal, target.target_id
            """,
            (self._replay_run_id,),
        )
        rows = _fetchall(self._bound_cursor)
        if len(rows) != len(self._targets) or {
            str(row["replay_target_id"]) for row in rows
        } != replay_targets:
            raise StateConflict("replay target effects are incomplete")
        targets = []
        for row in rows:
            replay_target = str(row["replay_target_id"])
            source_target = self._source_target_by_replay[replay_target]
            descriptor = self._target_by_source[source_target]
            target_status = str(row["target_status"])
            targets.append(
                {
                    "ordinal": int(row["ordinal"]),
                    "target_id": source_target,
                    "replay_target_id": replay_target,
                    "source_logical_refresh_id": descriptor[
                        "logical_refresh_id"
                    ],
                    "logical_refresh_id": str(row["logical_refresh_id"]),
                    "status": target_status,
                    "target_status": target_status,
                    "page_kind": str(row["page_kind"]),
                    "source_ids": _json_mapping(
                        row.get("source_ids") or {}, "replay source_ids"
                    ),
                    "frontier_state": str(row["frontier_state"]),
                    "last_content_hash": str(row["last_content_hash"]),
                    "content_hash": str(row["content_hash"]),
                    "parser_version": str(row["parser_version"]),
                    "typed_parser_version": str(
                        row["typed_parser_version"]
                    ),
                    "stateful_parser_version": str(
                        row["stateful_parser_version"]
                    ),
                    "observation_status": str(row["observation_status"]),
                    "generic_status": str(row["generic_status"]),
                    "typed_status": str(row["typed_status"]),
                    "stateful_status": str(row["stateful_status"]),
                    "validation_status": str(row["validation_status"]),
                    "evidence_class": descriptor["evidence_class"],
                    "latest_guarded": source_target
                    in self._guarded_targets,
                }
            )
        self._bound_cursor.execute(
            """
            SELECT manifest.target_id AS replay_target_id,
                   manifest.content_hash, manifest.parser_version,
                   manifest.dataset, manifest.availability,
                   manifest.parse_status, manifest.persistence_status,
                   manifest.validation_status, manifest.row_count,
                   CASE
                     WHEN manifest.availability IN (
                         'empty', 'restricted', 'not_applicable'
                     ) THEN manifest.error_message
                     ELSE NULL
                   END AS empty_reason
            FROM fbref_control.dataset_manifest AS manifest
            WHERE manifest.target_id = ANY(%s)
            ORDER BY manifest.target_id, manifest.parser_version,
                     manifest.dataset
            """,
            (list(replay_targets),),
        )
        datasets = []
        for row in _fetchall(self._bound_cursor):
            replay_target = str(row["replay_target_id"])
            source_target = self._source_target_by_replay[replay_target]
            datasets.append(
                {
                    "ordinal": self._target_by_source[source_target][
                        "ordinal"
                    ],
                    "target_id": source_target,
                    "replay_target_id": replay_target,
                    "content_hash": str(row["content_hash"]),
                    "parser_version": str(row["parser_version"]),
                    "dataset": str(row["dataset"]),
                    "availability": str(row["availability"]),
                    "parse_status": str(row["parse_status"]),
                    "persistence_status": str(
                        row["persistence_status"]
                    ),
                    "validation_status": str(row["validation_status"]),
                    "row_count": int(row["row_count"]),
                    "empty_reason": row.get("empty_reason"),
                }
            )
        return build_replay_control_effects(
            control_run_id=self._replay_run_id,
            source_run_id=self._source_run_id,
            mode=self._mode,
            targets=targets,
            datasets=datasets,
        )
