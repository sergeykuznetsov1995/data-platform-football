"""
Iceberg Maintenance Tasks
=========================

Periodic maintenance for Iceberg tables: expire stale snapshots and remove
orphan files. Without this, delete-then-insert DAGs (e.g. dag_ingest_whoscored)
accumulate thousands of metadata snapshots — the `whoscored_events` warehouse
footprint reached 12K+ files / 26 GB while current data was only 49 MB before
the first sweep.

Trino 482 exposes the Iceberg table properties `delete_after_commit_enabled`
and `max_previous_versions`, but those only bound tracked metadata versions;
they do not expire snapshots or orphaned data files. Periodic sweeps from this
module therefore remain necessary for the complete lifecycle.

IMPORTANT (#266): `expire_snapshots` / `remove_orphan_files` reject any
`retention_threshold` shorter than Trino's configured minimum
(`iceberg.expire_snapshots_min_retention` / `..._remove_orphan_files...`,
both default 7d) with `INVALID_PROCEDURE_ARGUMENT`. The daily high-churn DAG
asks for '3d', so without lowering that minimum every expire silently fails
and the sweep becomes a no-op. We lower it PER SESSION (`SET SESSION ...`) at
connection time — scoped to this connection only, no Trino restart, no global
config change. Append-only native tables (for example
`fotmob_ingest_manifest`) also commit many snapshots per run, so the
per-session floor must be well under the requested threshold.

Uses `_get_trino_connection()` from `silver_tasks` (lightweight `import trino`,
avoids heavy `scrapers/__init__.py`).
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
import os
import re
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import (
    Any,
    Callable,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

import trino as trino_lib

from utils.silver_tasks import _get_trino_connection

logger = logging.getLogger(__name__)

DEFAULT_SCHEMAS: Tuple[str, ...] = ("bronze", "silver", "gold")
DEFAULT_RETENTION = "30d"
SOFASCORE_CAPTURE_MANIFEST_RETENTION = "7d"
SOFASCORE_CAPTURE_MANIFEST_SQL = 'iceberg."ops"."sofascore_capture_manifest"'
SOFASCORE_CAPTURE_MANIFEST_SNAPSHOTS_SQL = (
    'iceberg."ops"."sofascore_capture_manifest$snapshots"'
)
SOFASCORE_CAPTURE_MANIFEST_FILES_SQL = (
    'iceberg."ops"."sofascore_capture_manifest$files"'
)
_RETENTION_THRESHOLD_RE = re.compile(r"^[1-9][0-9]*(?:ms|s|m|h|d)$")

# Per-session floor for the expire/orphan retention guards. Set well below any
# `retention_threshold` this module uses (down to '3d' for daily high-churn) so
# the requested threshold is always honored. See #266 — without this the daily
# sweep's '3d' is rejected by Trino's 7d default and every expire no-ops.
SESSION_MIN_RETENTION = "1h"

# High-churn tables — daily DAGs do delete-then-insert, so even a 7-day
# retention leaves >14 stale snapshots between weekly sweeps. The daily DAG
# keeps a longer rollback window for WhoScored than for the other high-churn
# feeds: raw WhoScored payloads are durable, but operators still need enough
# Iceberg history to undo a bad publication without performing a full replay.
WHOSCORED_DAILY_RETENTION = "14d"
OTHER_HIGH_CHURN_DAILY_RETENTION = "3d"

# Live-file compaction is deliberately much tighter than snapshot cleanup.
# Legacy callers retain four path sets / 2 GiB; the nightly executor has a
# separate run budget. Each portion selects at most 1024 files / 512 MiB.
# The selector ranks partitions from Iceberg's ``$files`` metadata, then reads
# at most 1024 paths from one eligible partition. OPTIMIZE is never allowed to
# scan/rewrite a whole table.
COMPACTION_FILE_SIZE_THRESHOLD = "64MB"
COMPACTION_SMALL_FILE_MAX_BYTES = 64 * 1024 * 1024
COMPACTION_DISCOVERY_MAX_FILES = 256
COMPACTION_MAX_FILES_PER_TABLE = 64
COMPACTION_MAX_FILES_PER_PORTION = 1024
COMPACTION_MAX_PARTITIONS_PER_PORTION = 32
COMPACTION_MAX_INPUT_BYTES_PER_TABLE = 512 * 1024 * 1024
COMPACTION_MAX_TABLES_PER_RUN = 4
COMPACTION_MAX_INPUT_BYTES_PER_RUN = 2 * 1024 * 1024 * 1024
COMPACTION_DELETE_FILE_POLICY = "skip_partitions_with_live_delete_files"

WHOSCORED_OPERATIONAL_HIGH_CHURN: Tuple[str, ...] = (
    # Terminal backfill DQ atomically replaces one population partition and
    # prunes expired partitions. Snapshot/orphan maintenance is still required
    # to reclaim the replaced/deleted Iceberg files.
    "whoscored_backfill_dq_population",
)

WHOSCORED_HIGH_CHURN: Tuple[str, ...] = (
    # All 27 business datasets, five commit manifests, and durable operational
    # relations. Mapped writers can create many snapshots even when payloads
    # are append-only.
    "whoscored_competitions",
    "whoscored_seasons",
    "whoscored_stages",
    "whoscored_schedule",
    "whoscored_match_incidents",
    "whoscored_match_bets",
    "whoscored_stage_standings",
    "whoscored_stage_forms",
    "whoscored_stage_streaks",
    "whoscored_stage_performance",
    "whoscored_team_stage_stats",
    "whoscored_player_stage_stats",
    "whoscored_referee_stage_stats",
    "whoscored_matches",
    "whoscored_events",
    "whoscored_lineups",
    "whoscored_substitutions",
    "whoscored_formations",
    "whoscored_team_match_stats",
    "whoscored_player_match_stats",
    "whoscored_preview_lineups",
    "whoscored_missing_players",
    "whoscored_preview_sections",
    "whoscored_player_profile_versions",
    "whoscored_player_stage_participations",
    "whoscored_player_characteristics",
    "whoscored_event_type_dictionary",
    "whoscored_catalog_manifest",
    "whoscored_scope_ingest_manifest",
    "whoscored_match_ingest_manifest",
    "whoscored_preview_ingest_manifest",
    "whoscored_profile_ingest_manifest",
    *WHOSCORED_OPERATIONAL_HIGH_CHURN,
)

# #930 source-native FotMob is append-only and publishes through manifest-gated
# current views. Every physical write table therefore accumulates Iceberg files
# and snapshots even when its logical row count is stable. Keep this exact list
# aligned with scrapers.fotmob.repository.TABLE_PARTITIONS; views are excluded.
FOTMOB_NATIVE_HIGH_CHURN: Tuple[str, ...] = (
    "fotmob_competitions",
    "fotmob_competition_scope_observations",
    "fotmob_competition_seasons",
    "fotmob_competition_season_history",
    "fotmob_season_stages",
    "fotmob_matches",
    "fotmob_standings",
    "fotmob_leaderboard_categories",
    "fotmob_leaderboards",
    "fotmob_match_payloads",
    "fotmob_heatmap_assets",
    "fotmob_heatmap_points",
    "fotmob_heatmap_player_identities",
    "fotmob_team_snapshots",
    "fotmob_squad_snapshots",
    "fotmob_player_snapshots",
    "fotmob_transfer_events",
    "fotmob_playoff_brackets",
    "fotmob_season_teams",
    "fotmob_field_inventory",
    "fotmob_ingest_manifest",
)

HIGH_CHURN_BRONZE: Tuple[str, ...] = (
    *WHOSCORED_HIGH_CHURN,
    "fbref_schedule",
    "fbref_page_manifest",
    "fbref_table_inventory",
    "fbref_table_cells",
    "fbref_dataset_availability",
    "fbref_match_events",
    "fbref_match_player_stats",
    "fbref_match_team_stats",
    "fbref_match_managers",
    "fbref_match_officials",
    "fbref_match_keeper_stats",
    "fbref_lineups",
    "fbref_match_meta",
    "fbref_squad_roster",
    "fbref_standings",
    "fbref_player_stats",
    "fbref_team_stats",
    "fbref_player_shooting",
    "fbref_team_shooting",
    "fbref_player_playingtime",
    "fbref_team_playingtime",
    "fbref_player_misc",
    "fbref_team_misc",
    "fbref_keeper_keeper",
    "fbref_target_scope",
    "understat_shots",
    "understat_player_match_stats",
    "understat_players",
    "understat_schedule",
    "understat_team_match_stats",
    "matchhistory_results",  # #307: was matchhistory_games (legacy table dropped)
    *FOTMOB_NATIVE_HIGH_CHURN,
    "fotmob_c1_inputs",
    "sofascore_schedule",
    "sofascore_events",
    "sofascore_incidents",
    "sofascore_event_participants",
    "sofascore_match_capture_status",
    "sofascore_league_table",
    "sofascore_lineups",
    "sofascore_venue",
    "sofascore_player_ratings",
    "sofascore_player_universe",
    "sofascore_player_profile",
    "sofascore_player_season_stats",
    "sofascore_event_player_stats",
    "sofascore_match_stats",
    "espn_match",
    "espn_match_events",
    "espn_match_lineup",
    "espn_team_stats",
    "transfermarkt_market_value_points",
    "transfermarkt_transfer_events",
    "transfermarkt_player_injury_history_observations",
    "transfermarkt_achievement_observations",
    "transfermarkt_player_absence_history_observations",
    "transfermarkt_national_career_aggregate_observations",
    "transfermarkt_player_representation_observations",
)

NON_WHOSCORED_HIGH_CHURN: Tuple[str, ...] = tuple(
    table for table in HIGH_CHURN_BRONZE if table not in WHOSCORED_HIGH_CHURN
)

FBREF_GENERIC_STAGE_BASES: Tuple[str, ...] = (
    "fbref_page_manifest",
    "fbref_table_inventory",
    "fbref_table_cells",
)
FBREF_PUBLICATION_STAGE_BASES: Tuple[str, ...] = ("fbref_target_scope",)
_FBREF_GENERIC_SEMANTIC_COLUMNS: Mapping[str, Tuple[str, ...]] = {
    "fbref_page_manifest": (
        "target_id", "canonical_url", "page_kind", "content_hash",
        "parser_version", "parse_status", "persist_status",
        "validation_status", "table_count", "cell_count", "errors_json",
    ),
    "fbref_table_inventory": (
        "target_id", "page_kind", "content_hash", "parser_version",
        "table_instance_id", "source_table_id", "table_id",
        "source_location", "source_ordinal", "availability",
        "schema_signature", "content_signature", "duplicate_of", "caption",
        "row_count", "reason",
    ),
    "fbref_table_cells": (
        "target_id", "page_kind", "content_hash", "parser_version",
        "table_instance_id", "table_id", "row_id", "source_row_index",
        "cell_id", "cell_index", "data_stat", "raw_header_path",
        "raw_value", "entity_ids",
    ),
}
FBREF_STAGE_MIN_AGE = timedelta(hours=24)
_FBREF_ANY_STAGE_RE = re.compile(r"^fbref_[a-z0-9_]+__stg_[a-z0-9_]+$")
# Typed writers own this exact suffix contract. Unlike generic stages, its
# digest is intentionally opaque, so the janitor reports it but cannot infer a
# logical refresh or prove it redundant.
_FBREF_TYPED_STAGE_RE = re.compile(
    r"^(?P<base>fbref_[a-z0-9_]+)__stg_fbref_"
    r"[0-9a-f]{16}_[0-9a-f]{12}$"
)
_FBREF_STAGE_RE = re.compile(
    r"^(?P<base>fbref_page_manifest|fbref_table_inventory|fbref_table_cells)"
    r"__stg_lr_(?P<refresh>[0-9a-f]{32})_[ctm]$"
)
_FBREF_BATCH_STAGE_RE = re.compile(
    r"^(?P<base>fbref_page_manifest|fbref_table_inventory|fbref_table_cells)"
    r"__stg_batch_(?P<batch>[0-9a-f]{16})_[ctm]$"
)
_FBREF_LEGACY_STAGE_RE = re.compile(
    r"^(?P<base>fbref_page_manifest|fbref_table_inventory|fbref_table_cells)"
    r"__stg_(?P<a>[0-9a-f]{8})_(?P<b>[0-9a-f]{4})_"
    r"(?P<c>[0-9a-f]{4})_(?P<d>[0-9a-f]{4})_"
    r"(?P<e>[0-9a-f]{12})_[0-9a-f]{12}_[ctm]$"
)


@dataclass(frozen=True)
class FBrefStagingTableClassification:
    """Public, fail-closed description of an FBref staging table name."""

    family: str
    owner_kind: str
    live_table: str | None = None
    logical_refresh_id: str | None = None


def _fbref_stage_identity(table: str) -> tuple[str, str] | None:
    """Return ``(live_table, logical_refresh_id)`` for allowlisted names."""

    matched = _FBREF_STAGE_RE.fullmatch(table)
    if matched:
        return matched.group("base"), str(uuid.UUID(hex=matched.group("refresh")))
    legacy = _FBREF_LEGACY_STAGE_RE.fullmatch(table)
    if legacy:
        refresh = "-".join(
            legacy.group(name) for name in ("a", "b", "c", "d", "e")
        )
        return legacy.group("base"), str(uuid.UUID(refresh))
    return None


def classify_fbref_staging_table(
    table: str,
) -> FBrefStagingTableClassification:
    """Classify known stage contracts without inventing observation owners."""

    base, separator, _suffix = table.partition("__stg_")
    if not separator or not _FBREF_ANY_STAGE_RE.fullmatch(table):
        return FBrefStagingTableClassification("unknown", "unknown")

    batch = _FBREF_BATCH_STAGE_RE.fullmatch(table)
    if batch:
        return FBrefStagingTableClassification(
            family="generic",
            owner_kind="batch",
            live_table=batch.group("base"),
        )

    identity = _fbref_stage_identity(table)
    if identity is not None:
        live, logical_refresh_id = identity
        return FBrefStagingTableClassification(
            family="generic",
            owner_kind="observation",
            live_table=live,
            logical_refresh_id=logical_refresh_id,
        )
    if base in FBREF_GENERIC_STAGE_BASES:
        return FBrefStagingTableClassification(
            family="generic", owner_kind="unknown", live_table=base
        )

    typed = _FBREF_TYPED_STAGE_RE.fullmatch(table)
    if typed:
        return FBrefStagingTableClassification(
            family="typed",
            owner_kind="processing_run",
            live_table=typed.group("base"),
        )
    if base in FBREF_PUBLICATION_STAGE_BASES:
        return FBrefStagingTableClassification(
            family="publication_scope",
            owner_kind="control_run",
            live_table=base,
        )
    return FBrefStagingTableClassification(
        family="unknown", owner_kind="unknown", live_table=base
    )


def _fbref_stage_family(table: str) -> tuple[str, str | None]:
    """Classify every syntactically valid FBref stage without trusting it."""

    classification = classify_fbref_staging_table(table)
    if classification.owner_kind == "batch":
        return "batch", classification.live_table
    return classification.family, classification.live_table


def _fetch_scalar(conn, sql: str):
    cursor = conn.cursor()
    try:
        cursor.execute(sql)
        rows = cursor.fetchall()
        return None if not rows else rows[0][0]
    finally:
        cursor.close()


def _fbref_stage_created_at(conn, table: str) -> datetime:
    value = _fetch_scalar(
        conn,
        "SELECT max(committed_at) "
        f'FROM iceberg.bronze."{table}$snapshots"',
    )
    if not isinstance(value, datetime):
        raise RuntimeError(f"stage {table} has no Iceberg snapshot timestamp")
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _fbref_stage_row_count(conn, table: str) -> int:
    return int(
        _fetch_scalar(
            conn, f'SELECT count(*) FROM iceberg.bronze."{table}"'
        )
        or 0
    )


def _fbref_stage_owner_evidence(
    conn, table: str, *, column: str = "run_id"
) -> dict[str, Any]:
    if column not in {"run_id", "_batch_id", "control_run_id"}:
        raise ValueError(f"unsupported FBref stage owner column: {column}")
    cursor = conn.cursor()
    try:
        cursor.execute(
            f'SELECT "{column}", count(*) FROM '
            f'iceberg.bronze."{table}" GROUP BY "{column}"'
        )
        rows = cursor.fetchall()
    finally:
        cursor.close()
    return {
        "row_count": sum(int(row[1] or 0) for row in rows),
        "null_owner_rows": sum(
            int(row[1] or 0) for row in rows if row[0] is None
        ),
        "run_ids": tuple(
            sorted(str(row[0]) for row in rows if row[0] is not None)
        ),
    }


def _terminal_processing_runs(
    run_ids: tuple[str, ...],
    run_lookup: Callable[[str], Mapping[str, Any] | None],
) -> tuple[bool, list[dict[str, Any]]]:
    """Validate stage row owners independently from the source observation.

    A replay intentionally writes source raw under the replay processing run,
    so matching these ids to the logical refresh's source run would reject a
    healthy retained stage.  Every id must instead resolve to its own terminal
    control run.
    """

    evidence: list[dict[str, Any]] = []
    valid = True
    for run_id in run_ids:
        try:
            normalized = str(uuid.UUID(run_id))
            run = run_lookup(normalized)
        except (AttributeError, TypeError, ValueError):
            run = None
            normalized = run_id
        status = str((run or {}).get("status") or "").casefold()
        terminal = status in {"succeeded", "failed", "cancelled"}
        evidence.append(
            {
                "run_id": normalized,
                "status": status or None,
                "terminal": terminal,
                "known": run is not None,
            }
        )
        valid = valid and run is not None and terminal
    return valid, evidence


def _fbref_stage_semantic_delta(conn, stage: str, live: str) -> int:
    columns = _FBREF_GENERIC_SEMANTIC_COLUMNS.get(live)
    if not columns:
        raise RuntimeError(f"no semantic column contract for {live}")
    projection = ", ".join(f'"{column}"' for column in columns)
    value = _fetch_scalar(
        conn,
        "SELECT count(*) FROM ("
        f'SELECT {projection} FROM iceberg.bronze."{stage}" '
        "EXCEPT "
        f'SELECT {projection} FROM iceberg.bronze."{live}"'
        ") AS missing_from_live",
    )
    return int(value or 0)


def _drop_fbref_stage(conn, table: str) -> None:
    cursor = conn.cursor()
    try:
        cursor.execute(f'DROP TABLE iceberg.bronze."{table}"')
        cursor.fetchall()
    finally:
        cursor.close()


def janitor_fbref_generic_stages(
    *,
    conn=None,
    owner_lookup: Callable[[str], Mapping[str, Any] | None],
    run_lookup: Callable[[str], Mapping[str, Any] | None],
    before_drop: Callable[[str, str], None] | None = None,
    apply: bool = False,
    now: datetime | None = None,
    min_age: timedelta = FBREF_STAGE_MIN_AGE,
) -> dict[str, Any]:
    """Audit or remove only redundant, terminal, attributable FBref stages.

    ``owner_lookup`` resolves the source observation while ``run_lookup``
    resolves the (possibly different) replay/processing run stored in stage
    rows.  Both callbacks keep Trino policy independently testable.  Only the
    three generic families have a semantic equality contract; all other FBref
    stages are inventoried with recovery evidence and remain protected.
    """

    if min_age < FBREF_STAGE_MIN_AGE:
        raise ValueError("FBref stage janitor min_age must be at least 24 hours")
    if apply and before_drop is None:
        raise ValueError("apply mode requires a destructive before_drop fence")
    own_connection = conn is None
    # Bounded per-query cap for this janitor session only — never in the
    # shared _connect, which every other maintenance call site uses, and
    # never on a caller-supplied connection (no cap leak). The connection
    # is closed in the finally below, so the session setting dies with it.
    # The heavy stage-vs-live semantic probes on fbref_table_cells exceed
    # the 100GB spill limit after ~50 minutes; the cap makes them classify
    # as inspection_failed in ~2 minutes so an attempt finishes bounded
    # (9 such stages on 14.11). Validate BEFORE connecting so a bad config
    # fails without holding a connection.
    cap = os.environ.get("FBREF_STAGE_JANITOR_QUERY_CAP", "120s")
    cap_enabled = cap.strip().casefold() not in {"0", "off", ""}
    if own_connection and cap_enabled and re.fullmatch(
        r"\d+(?:\.\d+)?(?:s|ms|min)", cap.strip()
    ) is None:
        raise ValueError(
            "FBREF_STAGE_JANITOR_QUERY_CAP must be a Trino duration like "
            f"'120s', got {cap!r}"
        )
    connection = conn or _connect()
    if own_connection and cap_enabled:
        cursor = connection.cursor()
        try:
            cursor.execute(
                "SET SESSION query_max_execution_time = '%s'" % cap.strip()
            )
            cursor.fetchall()
        finally:
            cursor.close()
    observed_at = now or datetime.now(timezone.utc)
    if observed_at.tzinfo is None:
        raise ValueError("janitor now must be timezone-aware")
    observed_at = observed_at.astimezone(timezone.utc)
    decisions: list[dict[str, Any]] = []
    try:
        stage_names = sorted(
            table
            for table in _list_tables(connection, "bronze")
            if table.startswith("fbref_") and "__stg_" in table
        )
        for stage in stage_names:
            decision: dict[str, Any] = {
                "stage": stage,
                "action": "protected",
                "reason": "unknown",
            }
            family, family_live = _fbref_stage_family(stage)
            decision["stage_family"] = family
            if family_live is not None:
                decision["live_table"] = family_live
            if family != "generic":
                try:
                    created_at = _fbref_stage_created_at(connection, stage)
                    decision["created_at"] = created_at.isoformat()
                    decision["stage_row_count"] = _fbref_stage_row_count(
                        connection, stage
                    )
                    owner_column = {
                        "batch": "run_id",
                        "typed": "_batch_id",
                        "publication_scope": "control_run_id",
                    }.get(family)
                    if owner_column is not None:
                        owner_evidence = _fbref_stage_owner_evidence(
                            connection, stage, column=owner_column
                        )
                        stage_run_ids = tuple(owner_evidence["run_ids"])
                        decision["stage_run_ids"] = list(stage_run_ids)
                        decision["null_processing_owner_rows"] = int(
                            owner_evidence["null_owner_rows"]
                        )
                        owners_valid, processing_runs = _terminal_processing_runs(
                            stage_run_ids, run_lookup
                        )
                        decision["processing_runs"] = processing_runs
                        decision["processing_runs_terminal"] = owners_valid
                    if family == "batch":
                        decision["age_guard_satisfied"] = (
                            observed_at - created_at >= min_age
                        )
                        decision["reason"] = (
                            "batch_stage_requires_recovery_review"
                        )
                        decision["recovery_action"] = (
                            "inspect every processing run represented in the "
                            "retained batch; no single observation owns it"
                        )
                    elif family == "typed":
                        decision["reason"] = (
                            "typed_stage_requires_recovery_review"
                        )
                        decision["recovery_action"] = (
                            "inspect retained rows and the processing run; "
                            "typed semantic equivalence is not proven"
                        )
                    elif family == "publication_scope":
                        decision["reason"] = (
                            "publication_scope_stage_requires_recovery_review"
                        )
                        decision["recovery_action"] = (
                            "compare scope_hash/count with the immutable live "
                            "generation before manual cleanup"
                        )
                    else:
                        decision["reason"] = "unsupported_fbref_stage"
                        decision["recovery_action"] = (
                            "identify the writer and prove recovery or "
                            "redundancy before manual cleanup"
                        )
                except Exception as exc:
                    decision.update(
                        reason="inspection_failed",
                        error_class=type(exc).__name__,
                        error=str(exc)[:500],
                    )
                decisions.append(decision)
                continue
            identity = _fbref_stage_identity(stage)
            if identity is None:
                decision["reason"] = "unrecognized_generic_stage"
                decisions.append(decision)
                continue
            live, logical_refresh_id = identity
            decision.update(
                live_table=live, logical_refresh_id=logical_refresh_id
            )
            try:
                created_at = _fbref_stage_created_at(connection, stage)
                decision["created_at"] = created_at.isoformat()
                decision["stage_row_count"] = _fbref_stage_row_count(
                    connection, stage
                )
                if observed_at - created_at < min_age:
                    decision["reason"] = "younger_than_min_age"
                    decisions.append(decision)
                    continue

                owner = owner_lookup(logical_refresh_id)
                if not owner:
                    decision["reason"] = "unknown_control_owner"
                    decisions.append(decision)
                    continue
                decision["owner_run_id"] = str(owner.get("run_id") or "")
                active_flags = (
                    "active_fetch_lease",
                    "active_budget_reservation",
                    "active_observation_processing",
                    "active_publication_lock",
                )
                terminal = bool(
                    owner.get(
                        "terminal",
                        str(owner.get("run_status") or "")
                        in {"succeeded", "failed", "cancelled"},
                    )
                )
                if not terminal:
                    decision["reason"] = "owner_run_not_terminal"
                    decisions.append(decision)
                    continue
                active = [name for name in active_flags if bool(owner.get(name))]
                if active:
                    decision["reason"] = "active_control_state"
                    decision["active_flags"] = active
                    decisions.append(decision)
                    continue

                owner_evidence = _fbref_stage_owner_evidence(
                    connection, stage, column="run_id"
                )
                stage_run_ids = tuple(owner_evidence["run_ids"])
                decision["stage_run_ids"] = list(stage_run_ids)
                null_owner_rows = int(owner_evidence["null_owner_rows"])
                decision["null_processing_owner_rows"] = null_owner_rows
                if (
                    int(owner_evidence["row_count"])
                    != int(decision["stage_row_count"])
                    or (
                        int(decision["stage_row_count"]) > 0
                        and (null_owner_rows > 0 or not stage_run_ids)
                    )
                ):
                    decision["reason"] = "processing_owner_missing"
                    decisions.append(decision)
                    continue
                owners_valid, processing_runs = _terminal_processing_runs(
                    stage_run_ids, run_lookup
                )
                decision["processing_runs"] = processing_runs
                if not owners_valid:
                    decision["reason"] = "processing_run_not_terminal"
                    decisions.append(decision)
                    continue
                semantic_delta = _fbref_stage_semantic_delta(
                    connection, stage, live
                )
                decision["semantic_delta_rows"] = semantic_delta
                if semantic_delta:
                    decision["reason"] = "semantic_delta_present"
                    decisions.append(decision)
                    continue

                if not apply:
                    decision.update(action="eligible", reason="redundant_terminal")
                    decisions.append(decision)
                    continue

                # Re-check mutable control evidence and semantic equality as
                # close as possible to DROP. The publication lock held by the
                # maintenance wrapper fences new Bronze publication as well.
                owner_recheck = owner_lookup(logical_refresh_id)
                owner_evidence_recheck = _fbref_stage_owner_evidence(
                    connection, stage, column="run_id"
                )
                rechecked_ids = tuple(owner_evidence_recheck["run_ids"])
                rechecked_valid, _ = _terminal_processing_runs(
                    rechecked_ids, run_lookup
                )
                if (
                    owner_recheck != owner
                    or owner_evidence_recheck != owner_evidence
                    or rechecked_ids != stage_run_ids
                    or not rechecked_valid
                    or _fbref_stage_semantic_delta(connection, stage, live)
                ):
                    decision["reason"] = "eligibility_changed_before_drop"
                    decisions.append(decision)
                    continue
                assert before_drop is not None
                before_drop(stage, logical_refresh_id)
                _drop_fbref_stage(connection, stage)
                decision.update(action="dropped", reason="redundant_terminal")
                decisions.append(decision)
            except Exception as exc:
                decision.update(
                    action="protected",
                    reason="inspection_failed",
                    error_class=type(exc).__name__,
                    error=str(exc)[:500],
                )
                decisions.append(decision)
    finally:
        if own_connection:
            try:
                connection.close()
            except Exception:
                pass

    counts = {
        action: sum(item["action"] == action for item in decisions)
        for action in ("protected", "eligible", "dropped")
    }
    attention_reasons = {
        "unrecognized_generic_stage",
        "unsupported_fbref_stage",
        "batch_stage_requires_recovery_review",
        "typed_stage_requires_recovery_review",
        "publication_scope_stage_requires_recovery_review",
        "unknown_control_owner",
        "owner_run_not_terminal",
        "processing_owner_missing",
        "processing_run_not_terminal",
        "semantic_delta_present",
        "eligibility_changed_before_drop",
        "inspection_failed",
    }
    attention_required = sum(
        item["reason"] in attention_reasons for item in decisions
    )
    return {
        "mode": "apply" if apply else "audit",
        "minimum_age_hours": int(min_age.total_seconds() // 3600),
        "stage_count": len(decisions),
        **{f"{key}_count": value for key, value in counts.items()},
        "attention_required_count": attention_required,
        "decisions": decisions,
    }


def maintain_fbref_generic_stages(*, mode: str | None = None) -> dict[str, Any]:
    """Run the janitor under a zero-budget FBref publication generation."""

    from scrapers.fbref.control import ControlStore

    normalized_mode = str(
        mode or os.environ.get("FBREF_STAGE_JANITOR_MODE", "audit")
    ).strip().casefold()
    if normalized_mode not in {"audit", "apply"}:
        raise ValueError("FBREF_STAGE_JANITOR_MODE must be audit or apply")
    control = ControlStore.from_env()
    run_id = control.create_run(
        "maintenance",
        request_limit=0,
        byte_limit=0,
        metadata={"dag_id": "dag_iceberg_maintenance_daily", "network": False},
    )
    control.start_run(run_id)
    acquired = False
    succeeded = False
    try:
        control.acquire_publication_lock(
            run_id,
            dag_id="dag_iceberg_maintenance_daily",
            ttl_seconds=60 * 60,
        )
        acquired = True

        def destructive_fence(stage: str, logical_refresh_id: str) -> None:
            # Renew and assert from the database clock directly before every
            # DROP.  The stage/refresh values are logged so an operator can
            # correlate a failed fence without relaxing the fail-closed rule.
            logger.info(
                "Fencing FBref stage drop: stage=%s refresh=%s",
                stage,
                logical_refresh_id,
            )
            control.renew_publication_lock(
                run_id,
                source="fbref",
                ttl_seconds=60 * 60,
            )
            control.assert_publication_lock_owner(run_id, source="fbref")

        result = janitor_fbref_generic_stages(
            owner_lookup=control.get_observation_cleanup_evidence,
            run_lookup=control.get_run,
            before_drop=destructive_fence,
            apply=normalized_mode == "apply",
        )
        attention_required = int(
            result.get("attention_required_count") or 0
        )
        audit_only_backlog = (
            int(result.get("eligible_count") or 0)
            if normalized_mode == "audit"
            else 0
        )
        if attention_required or audit_only_backlog:
            raise RuntimeError(
                "FBref stage janitor retained stale stages requiring recovery: "
                f"attention={attention_required}, "
                f"audit_only_eligible={audit_only_backlog}"
            )
        succeeded = True
        return {**result, "control_run_id": run_id}
    finally:
        try:
            if acquired:
                control.release_publication_lock(run_id)
        finally:
            control.finish_run(run_id, succeeded=succeeded)

def _set_session_min_retention(conn) -> None:
    """Lower the expire/orphan retention floor for THIS session only (#266).

    Trino rejects `retention_threshold` shorter than the configured minimum
    (default 7d). Scoped `SET SESSION` lets the daily DAG's '3d' (and the
    aggressive cleanup of churn tables) actually run, without a Trino restart
    or a global config change.
    """
    cur = conn.cursor()
    try:
        for prop in (
            "iceberg.expire_snapshots_min_retention",
            "iceberg.remove_orphan_files_min_retention",
        ):
            cur.execute(f"SET SESSION {prop} = '{SESSION_MIN_RETENTION}'")
            cur.fetchall()
    finally:
        cur.close()


def _connect():
    """Open a Trino connection with the session retention floor lowered."""
    conn = _get_trino_connection()
    _set_session_min_retention(conn)
    return conn


def _row_to_stats(cursor) -> dict:
    """Convert one-row procedure output to {col_name: value}.

    Trino's `EXECUTE remove_orphan_files` returns either:
      - a single row with named columns (scanned_files_count, deleted_files_count, ...)
      - or, depending on procedure, a list of (name, value) pairs.
    Read via `cursor.description` to handle both shapes safely.
    """
    rows = cursor.fetchall()
    if not rows:
        return {}
    cols = [d[0] for d in (cursor.description or [])]
    # Shape A: single row, multi-column
    if len(rows) == 1 and len(cols) == len(rows[0]) and len(cols) > 1:
        return {cols[i]: rows[0][i] for i in range(len(cols))}
    # Shape B: list of (name, value) pairs (legacy / different procedures)
    if all(len(r) == 2 for r in rows):
        return {r[0]: r[1] for r in rows}
    # Fallback — return as-is dict by column zero
    return {f"row_{i}": r for i, r in enumerate(rows)}


def _list_tables(conn, schema: str) -> List[str]:
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT table_name FROM iceberg.information_schema.tables "
            f"WHERE table_schema = {_path_sql_literal(schema)} "
            "AND table_type = 'BASE TABLE' ORDER BY table_name"
        )
        rows = cur.fetchall()
    finally:
        cur.close()
    return [r[0] for r in rows]


def cleanup_whoscored_dq_stage_partitions() -> dict:
    """Apply wall-clock retention to frozen-DQ logical partitions.

    Snapshot/orphan maintenance only reclaims files after row deletes; it
    cannot remove an expired partition that remains current.  This scheduled
    entry point therefore complements the backfill's success-time cleanup and
    works even when no backfill has completed recently.
    """

    from dags.scripts.whoscored_frozen_dq import (
        DQ_STAGE_RETENTION_DAYS,
        DQ_STAGE_TABLE,
        cleanup_staged_frozen_populations,
    )

    conn = _connect()
    try:
        if DQ_STAGE_TABLE not in _list_tables(conn, "bronze"):
            return {
                "status": "skipped",
                "reason": "stage_table_missing",
                "partitions_deleted": 0,
            }
        cur = conn.cursor()
        try:
            deleted = cleanup_staged_frozen_populations(
                cur,
                retention_days=DQ_STAGE_RETENTION_DAYS,
            )
        finally:
            cur.close()
    finally:
        conn.close()
    logger.info(
        "WhoScored frozen-DQ retention deleted %d expired partition(s)",
        deleted,
    )
    return {
        "status": "success",
        "retention_days": DQ_STAGE_RETENTION_DAYS,
        "partitions_deleted": deleted,
    }


def _tm_career_table(fq: str) -> str | None:
    # Narrow dispatch: only the four source-global career relations.
    plain = fq.replace('"', '')
    tables = {
        'transfermarkt_market_value_points', 'transfermarkt_transfer_events',
        'transfermarkt_market_value_history', 'transfermarkt_transfers',
    }
    prefix = 'iceberg.bronze.'
    table = plain[len(prefix):] if plain.startswith(prefix) else None
    return table if table in tables else None


def _exec_alter(conn, sql: str) -> dict:
    """Execute ALTER, retaining committing protection for TM career writers."""
    def operation():
        cur = conn.cursor()
        try:
            cur.execute(sql)
            return _row_to_stats(cur)
        finally:
            cur.close()
    match = re.match(r'ALTER TABLE (\S+) ', sql)
    if match and _tm_career_table(match.group(1)):
        try:
            from scrapers.transfermarkt.writer import _execute_committing, shared_writer_lock_ready
        except ImportError:
            # Shared scheduler trees without the TM scraper stack (P0 delivery
            # 15.11: /root/dpf-whoscored-merge has no scrapers/transfermarkt
            # writer) must skip TM-protected maintenance, not fail the sweep.
            logger.warning('TM maintenance skipped: transfermarkt writer not present in this tree')
            return {'maintenance_skipped': True, 'reason': 'shared_tm_writer_lock_required'}
        if not shared_writer_lock_ready():
            logger.warning('TM maintenance skipped: shared host writer lock is not configured')
            return {'maintenance_skipped': True, 'reason': 'shared_tm_writer_lock_required'}
        return _execute_committing(operation)
    return operation()


def _quote_identifier(value: str) -> str:
    """Quote a catalog identifier returned by Trino itself."""

    token = str(value)
    if not token or "\x00" in token:
        raise RuntimeError("Iceberg maintenance received an invalid identifier")
    return '"' + token.replace('"', '""') + '"'


def _sofascore_capture_manifest_stats(conn) -> dict[str, int]:
    """Return fail-closed live/snapshot metrics for the static ops manifest."""

    row_count = _fetch_scalar(
        conn,
        f"SELECT count(*) FROM {SOFASCORE_CAPTURE_MANIFEST_SQL}",
    )
    snapshot_count = _fetch_scalar(
        conn,
        f"SELECT count(*) FROM {SOFASCORE_CAPTURE_MANIFEST_SNAPSHOTS_SQL}",
    )

    cursor = conn.cursor()
    try:
        cursor.execute(
            "SELECT count_if(content = 0), "
            "coalesce(sum(IF(content = 0, file_size_in_bytes, 0)), 0) "
            f"FROM {SOFASCORE_CAPTURE_MANIFEST_FILES_SQL}"
        )
        file_rows = cursor.fetchall()
    finally:
        cursor.close()

    if row_count is None or snapshot_count is None:
        raise RuntimeError("SofaScore capture manifest stats query returned no row")
    if len(file_rows) != 1 or len(file_rows[0]) != 2:
        raise RuntimeError("SofaScore capture manifest file stats are malformed")

    stats = {
        "row_count": int(row_count),
        "snapshot_count": int(snapshot_count),
        "live_data_file_count": int(file_rows[0][0] or 0),
        "live_data_file_bytes": int(file_rows[0][1] or 0),
    }
    if any(value < 0 for value in stats.values()):
        raise RuntimeError("SofaScore capture manifest stats cannot be negative")
    return stats


def maintain_sofascore_capture_manifest(
    retention_threshold: str = SOFASCORE_CAPTURE_MANIFEST_RETENTION,
) -> dict[str, Any]:
    """Fully compact and expire the SofaScore ops manifest, fail closed.

    This dedicated lifecycle intentionally never invokes
    ``remove_orphan_files``: concurrent SofaScore writers may still own files
    that are not yet referenced by committed Iceberg metadata.
    """

    if (
        not isinstance(retention_threshold, str)
        or not _RETENTION_THRESHOLD_RE.fullmatch(retention_threshold)
    ):
        raise ValueError("retention_threshold must be a positive Trino duration")

    from scrapers.sofascore.writer_lock import optional_manifest_writer_lock

    # The default 7d retention satisfies Trino's global floor, so this task
    # owns a plain connection and never changes the orphan cleanup session.
    conn = _get_trino_connection()
    try:
        before = _sofascore_capture_manifest_stats(conn)
        logger.info("SofaScore capture manifest before lifecycle: %s", before)
        with optional_manifest_writer_lock():
            optimize = _exec_alter(
                conn,
                f"ALTER TABLE {SOFASCORE_CAPTURE_MANIFEST_SQL} EXECUTE optimize",
            )
            expire = _exec_alter(
                conn,
                f"ALTER TABLE {SOFASCORE_CAPTURE_MANIFEST_SQL} "
                "EXECUTE expire_snapshots("
                f"retention_threshold => '{retention_threshold}')",
            )
        after = _sofascore_capture_manifest_stats(conn)
        logger.info("SofaScore capture manifest after lifecycle: %s", after)
        result = {
            "table": "iceberg.ops.sofascore_capture_manifest",
            "retention_threshold": retention_threshold,
            "before": before,
            "optimize": optimize,
            "expire_snapshots": expire,
            "after": after,
        }
        logger.info("SofaScore capture manifest lifecycle: %s", result)
        return result
    finally:
        conn.close()


def _path_sql_literal(value: object) -> str:
    """Render one metadata-owned file path as an injection-safe SQL literal."""

    if not isinstance(value, str) or not value or len(value) > 8192:
        raise RuntimeError("Iceberg compaction returned an invalid file path")
    if any(ord(char) < 32 for char in value):
        raise RuntimeError("Iceberg compaction file path contains a control character")
    return "'" + value.replace("'", "''") + "'"


@dataclass(frozen=True)
class _CompactionProbeResult:
    """Bounded paths plus partitions excluded by the delete-file contract."""

    candidates: tuple[tuple[str, int], ...]
    skipped_delete_partitions: int
    next_partition_cursor: Optional[str] = None


@dataclass(frozen=True)
class _DeletePartitionCandidate:
    """One partition (or unpartitioned table) carrying live delete files."""

    partition_key: Optional[str]
    file_count: int
    total_bytes: int
    column_types: dict[str, str]
    next_partition_cursor: Optional[str]
    partitioned: bool = True
    delete_paths: tuple[str, ...] = ()


_PARTITION_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _is_table_not_found_error(exc: BaseException) -> bool:
    text = str(exc)
    return "TABLE_NOT_FOUND" in text or "does not exist" in text


def _fetch_column_types(conn, *, schema: str, table: str) -> dict[str, str]:
    cur = conn.cursor()
    try:
        cur.execute(
            "SELECT column_name, data_type FROM iceberg.information_schema.columns "
            f"WHERE table_schema = {_path_sql_literal(schema)} "
            f"AND table_name = {_path_sql_literal(table)}"
        )
        return {str(name): str(dtype).lower() for name, dtype in cur.fetchall()}
    finally:
        cur.close()


def _partition_predicate(
    partition_key: Optional[str],
    column_types: Mapping[str, str],
    *,
    partitioned: bool = True,
) -> str:
    """Render an injection-safe WHERE predicate for one Iceberg partition tuple."""
    if not partitioned:
        return ""
    if partition_key is None:
        raise RuntimeError("Iceberg delete-partition key is missing")
    parsed = json.loads(partition_key)
    if not isinstance(parsed, dict) or not parsed:
        raise RuntimeError("Iceberg delete-partition key is invalid")
    clauses: list[str] = []
    for col, val in parsed.items():
        if not isinstance(col, str) or col not in column_types:
            raise RuntimeError("Iceberg delete-partition column is unknown")
        col_sql = _quote_identifier(col)
        dtype = column_types[col].split("(")[0].strip().lower()
        if val is None:
            clauses.append(f"{col_sql} IS NULL")
        elif dtype in {"varchar", "char"}:
            clauses.append(f"{col_sql} = {_path_sql_literal(str(val))}")
        elif dtype in {"integer", "bigint", "smallint", "tinyint"}:
            if isinstance(val, bool) or not isinstance(val, int):
                raise RuntimeError("Iceberg delete-partition integer value is invalid")
            clauses.append(f"{col_sql} = {val}")
        elif dtype == "boolean":
            if not isinstance(val, bool):
                raise RuntimeError("Iceberg delete-partition boolean value is invalid")
            clauses.append(f"{col_sql} = {'TRUE' if val else 'FALSE'}")
        elif dtype == "date":
            text = str(val)
            if not _PARTITION_DATE_RE.fullmatch(text):
                raise RuntimeError("Iceberg delete-partition date value is invalid")
            clauses.append(f"{col_sql} = DATE '{text}'")
        else:
            raise RuntimeError(f"Unsupported partition column type: {dtype}")
    return " AND ".join(clauses)


def _probe_delete_partition_candidates(
    conn,
    *,
    schema: str,
    table: str,
    max_input_bytes: int,
    max_files: int = COMPACTION_MAX_FILES_PER_PORTION,
    partition_cursor: Optional[str] = None,
    excluded_partitions: Sequence[str] = (),
) -> Optional[_DeletePartitionCandidate]:
    """Select one bounded partition with live delete files using a cyclic cursor."""
    if type(max_files) is not int or not 2 <= max_files <= COMPACTION_MAX_FILES_PER_PORTION:
        raise ValueError("max_files exceeds the portion bound")
    if type(max_input_bytes) is not int or max_input_bytes <= 0:
        raise ValueError("max_input_bytes must be a positive integer")
    if isinstance(excluded_partitions, (str, bytes)):
        raise ValueError("excluded_partitions must be a sequence of partition keys")
    excluded_keys = tuple(excluded_partitions)
    excluded_literals = [_path_sql_literal(p) for p in excluded_keys]
    budget = min(max_input_bytes, COMPACTION_MAX_INPUT_BYTES_PER_TABLE)
    if budget <= 0:
        return None
    exclude_sql = (
        f" AND partition_key NOT IN ({','.join(excluded_literals)})"
        if excluded_literals
        else ""
    )
    schema_sql = _quote_identifier(schema)
    files_sql = _quote_identifier(f"{table}$files")
    cursor_sql = _path_sql_literal(partition_cursor) if partition_cursor is not None else "''"
    partitioned = True
    cur = conn.cursor()
    try:
        try:
            cur.execute(
                f"""
                WITH partition_inventory AS (
                    SELECT
                        json_format(CAST(partition AS JSON)) AS partition_key,
                        count(*) AS file_count,
                        count_if(content = 0) AS data_count,
                        count_if(content IS DISTINCT FROM 0) AS delete_count,
                        min(IF(content = 0, data_sequence_number, NULL)) AS min_data_seq,
                        max(IF(content IS DISTINCT FROM 0, data_sequence_number, NULL)) AS max_delete_seq,
                        bool_or(content = 0 AND data_sequence_number IS NULL) AS has_null_data_seq,
                        bool_or(content IS DISTINCT FROM 0 AND data_sequence_number IS NULL) AS has_null_delete_seq,
                        coalesce(sum(file_size_in_bytes), 0) AS total_bytes
                    FROM iceberg.{schema_sql}.{files_sql}
                    GROUP BY partition
                )
                SELECT partition_key, file_count, total_bytes
                FROM partition_inventory
                WHERE data_count > 0
                  AND delete_count > 0
                  AND (
                      has_null_data_seq
                      OR has_null_delete_seq
                      OR min_data_seq IS NULL
                      OR max_delete_seq IS NULL
                      OR max_delete_seq >= min_data_seq
                  )
                  AND file_count >= 2
                  AND file_count <= {max_files}
                  AND total_bytes > 0
                  AND total_bytes <= {budget}{exclude_sql}
                ORDER BY CASE WHEN data_count >= 2 THEN 0 ELSE 1 END,
                         CASE WHEN partition_key > {cursor_sql} THEN 0 ELSE 1 END,
                         partition_key
                LIMIT 1
                """
            )
            rows = cur.fetchall()
        except Exception as exc:
            if not _is_missing_partition_column_error(exc):
                raise
            if "__unpartitioned__" in excluded_keys:
                return None
            partitioned = False
            cur.execute(
                f"""
                SELECT
                    CAST(NULL AS varchar) AS partition_key,
                    count(*) AS file_count,
                    coalesce(sum(file_size_in_bytes), 0) AS total_bytes
                FROM iceberg.{schema_sql}.{files_sql}
                HAVING count_if(content = 0) > 0
                   AND count_if(content IS DISTINCT FROM 0) > 0
                   AND (
                       bool_or(content = 0 AND data_sequence_number IS NULL)
                       OR bool_or(content IS DISTINCT FROM 0 AND data_sequence_number IS NULL)
                       OR min(IF(content = 0, data_sequence_number, NULL)) IS NULL
                       OR max(IF(content IS DISTINCT FROM 0, data_sequence_number, NULL)) IS NULL
                       OR max(IF(content IS DISTINCT FROM 0, data_sequence_number, NULL))
                          >= min(IF(content = 0, data_sequence_number, NULL))
                   )
                   AND count(*) >= 2
                   AND count(*) <= {max_files}
                   AND coalesce(sum(file_size_in_bytes), 0) > 0
                   AND coalesce(sum(file_size_in_bytes), 0) <= {budget}
                """
            )
            rows = cur.fetchall()
    finally:
        cur.close()
    if not rows:
        return None
    pkey, fcnt, tbytes = rows[0]
    if type(fcnt) is not int or type(tbytes) is not int or not (2 <= fcnt <= max_files) or not (0 < tbytes <= budget):
        raise RuntimeError("Iceberg delete-partition metadata exceeds its bounds")
    if partitioned:
        if pkey is None:
            return None
        col_types = _fetch_column_types(conn, schema=schema, table=table)
        try:
            _partition_predicate(pkey, col_types, partitioned=True)
        except RuntimeError as exc:
            logger.info(
                "Skipping delete-partition compaction for %s.%s: %s",
                schema,
                table,
                exc,
            )
            return None
        path_query = (
            f"SELECT file_path FROM iceberg.{schema_sql}.{files_sql} "
            "WHERE content IS DISTINCT FROM 0 "
            f"AND json_format(CAST(partition AS JSON)) = {_path_sql_literal(pkey)} "
            f"ORDER BY file_path LIMIT {max_files + 1}"
        )
    else:
        col_types = {}
        path_query = (
            f"SELECT file_path FROM iceberg.{schema_sql}.{files_sql} "
            "WHERE content IS DISTINCT FROM 0 "
            f"ORDER BY file_path LIMIT {max_files + 1}"
        )
    path_cur = conn.cursor()
    try:
        path_cur.execute(path_query)
        delete_rows = path_cur.fetchall()
    finally:
        path_cur.close()
    delete_paths = tuple(row[0] for row in delete_rows)
    if (
        not delete_paths
        or len(delete_paths) > max_files
        or any(not isinstance(path, str) or not path for path in delete_paths)
    ):
        return None
    return _DeletePartitionCandidate(
        partition_key=pkey,
        file_count=fcnt,
        total_bytes=tbytes,
        column_types=col_types,
        next_partition_cursor=pkey if partitioned else None,
        partitioned=partitioned,
        delete_paths=delete_paths,
    )


def _compact_partition_with_deletes(
    conn,
    *,
    schema: str,
    table: str,
    candidate: _DeletePartitionCandidate,
    max_input_bytes: int = COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
    max_files: int = COMPACTION_MAX_FILES_PER_PORTION,
) -> dict:
    """Compact one bounded partition carrying live delete files.

    Trino Iceberg requires a partition WHERE predicate (rather than
    ``"$path" IN (...)``) to rewrite and drop live position/equality delete
    files. Re-check live partition file count and bytes immediately before
    ``optimize`` so concurrent writes cannot breach the bounded envelope.
    """
    predicate = _partition_predicate(
        candidate.partition_key,
        candidate.column_types,
        partitioned=candidate.partitioned,
    )
    if candidate.partitioned and not predicate:
        raise RuntimeError("Iceberg delete-partition predicate is empty")
    schema_sql = _quote_identifier(schema)
    files_sql = _quote_identifier(f"{table}$files")
    where_files = (
        f" WHERE json_format(CAST(partition AS JSON)) = {_path_sql_literal(candidate.partition_key)}"
        if candidate.partitioned
        else ""
    )
    check_cur = conn.cursor()
    try:
        check_cur.execute(
            f"SELECT count(*), coalesce(sum(file_size_in_bytes), 0) "
            f"FROM iceberg.{schema_sql}.{files_sql}{where_files}"
        )
        rows = check_cur.fetchall()
    finally:
        check_cur.close()
    if rows:
        live_files, live_bytes = rows[0]
        file_bound = min(max_files, COMPACTION_MAX_FILES_PER_PORTION, candidate.file_count)
        byte_bound = min(max_input_bytes, COMPACTION_MAX_INPUT_BYTES_PER_TABLE, candidate.total_bytes)
        if (
            type(live_files) is int
            and type(live_bytes) is int
            and (live_files > file_bound or live_bytes > byte_bound)
        ):
            logger.warning(
                "Skipping delete-partition compaction for %s.%s: live bounds (%s files, %s bytes) exceed (%s, %s)",
                schema,
                table,
                live_files,
                live_bytes,
                file_bound,
                byte_bound,
            )
            return {"maintenance_skipped": True, "reason": "delete_partition_exceeded_budget"}
    fq = f"iceberg.{schema_sql}.{_quote_identifier(table)}"
    where_sql = f" WHERE {predicate}" if predicate else ""
    return _exec_alter(
        conn,
        f"ALTER TABLE {fq} EXECUTE optimize("
        f"file_size_threshold => '{COMPACTION_FILE_SIZE_THRESHOLD}'){where_sql}",
    )


def _is_missing_partition_column_error(exc: BaseException) -> bool:
    """True for Trino COLUMN_NOT_FOUND on the ``partition`` metadata column."""

    text = str(exc)
    return "COLUMN_NOT_FOUND" in text and "'partition'" in text


def _run_compaction_probe_query(
    conn,
    *,
    schema_sql: str,
    files_sql: str,
    budget: int,
    partitioned: bool = True,
    partition_offset: int = 0,
    max_files: int = COMPACTION_MAX_FILES_PER_TABLE,
) -> list:
    if partitioned:
        inventory_sql = f"""
            WITH partition_inventory AS (
                SELECT
                    partition,
                    count_if(
                        content = 0
                        AND file_size_in_bytes > 0
                        AND file_size_in_bytes < {COMPACTION_SMALL_FILE_MAX_BYTES}
                    ) AS small_data_files_count,
                    count_if(content IS DISTINCT FROM 0) AS delete_files_count,
                    min(
                        IF(
                            content = 0
                            AND file_size_in_bytes > 0
                            AND file_size_in_bytes < {COMPACTION_SMALL_FILE_MAX_BYTES},
                            file_path,
                            NULL
                        )
                    ) AS first_small_file_path
                FROM iceberg.{schema_sql}.{files_sql}
                GROUP BY partition
            ),
            candidate_partition AS (
                SELECT partition
                FROM partition_inventory
                WHERE small_data_files_count >= 2
                  AND delete_files_count = 0
                ORDER BY partition
                OFFSET {partition_offset}
                LIMIT 1
            ),
            candidate_files AS (
                SELECT f.file_path, f.file_size_in_bytes
                FROM iceberg.{schema_sql}.{files_sql} f
                JOIN candidate_partition p
                  ON f.partition IS NOT DISTINCT FROM p.partition
                WHERE f.content = 0
                  AND f.file_size_in_bytes > 0
                  AND f.file_size_in_bytes < {COMPACTION_SMALL_FILE_MAX_BYTES}
                ORDER BY f.file_path
                LIMIT {max(COMPACTION_DISCOVERY_MAX_FILES, max_files)}
            ),"""
    else:
        # Unpartitioned table: ``$files`` has no ``partition`` column, the
        # whole table is the single candidate under identical predicates.
        inventory_sql = f"""
            WITH partition_inventory AS (
                SELECT
                    count_if(
                        content = 0
                        AND file_size_in_bytes > 0
                        AND file_size_in_bytes < {COMPACTION_SMALL_FILE_MAX_BYTES}
                    ) AS small_data_files_count,
                    count_if(content IS DISTINCT FROM 0) AS delete_files_count
                FROM iceberg.{schema_sql}.{files_sql}
            ),
            candidate_partition AS (
                SELECT 1 AS whole_table
                FROM partition_inventory
                WHERE small_data_files_count >= 2
                  AND delete_files_count = 0
                LIMIT 1
            ),
            candidate_files AS (
                SELECT f.file_path, f.file_size_in_bytes
                FROM iceberg.{schema_sql}.{files_sql} f
                CROSS JOIN candidate_partition
                WHERE f.content = 0
                  AND f.file_size_in_bytes > 0
                  AND f.file_size_in_bytes < {COMPACTION_SMALL_FILE_MAX_BYTES}
                ORDER BY f.file_path
                LIMIT {max(COMPACTION_DISCOVERY_MAX_FILES, max_files)}
            ),"""
    cur = conn.cursor()
    try:
        cur.execute(
            inventory_sql
            + f"""
            bounded_files AS (
                SELECT
                    file_path,
                    file_size_in_bytes,
                    row_number() OVER (ORDER BY file_path) AS file_rank,
                    sum(file_size_in_bytes) OVER (
                        ORDER BY file_path
                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    ) AS running_bytes
                FROM candidate_files
            ),
            selected_files AS (
                SELECT file_path, file_size_in_bytes, file_rank
                FROM bounded_files
                WHERE file_rank <= {max_files}
                  AND running_bytes <= {budget}
            ),
            delete_file_summary AS (
                SELECT count_if(delete_files_count > 0)
                    AS skipped_delete_partitions
                FROM partition_inventory
            )
            SELECT
                selected.file_path,
                selected.file_size_in_bytes,
                summary.skipped_delete_partitions
            FROM selected_files selected
            CROSS JOIN delete_file_summary summary
            UNION ALL
            SELECT NULL, NULL, summary.skipped_delete_partitions
            FROM delete_file_summary summary
            WHERE NOT EXISTS (SELECT 1 FROM selected_files)
            ORDER BY file_path NULLS LAST
            """
        )
        return cur.fetchall()
    finally:
        cur.close()


def _run_multi_partition_probe(conn, *, schema_sql, files_sql, budget, max_files,
                               partition_cursor, partitioned=True,
                               max_partitions=COMPACTION_MAX_PARTITIONS_PER_PORTION):
    # JSON gives the complete Iceberg partition tuple a stable, serializable key.
    key = "json_format(CAST(partition AS JSON))" if partitioned else "'[]'"
    cursor_sql = _path_sql_literal(partition_cursor) if partition_cursor is not None else "''"
    cur = conn.cursor()
    try:
        cur.execute(f"""
            WITH inventory AS (
                SELECT file_path, file_size_in_bytes, content,
                       {key} AS partition_key
                FROM iceberg.{schema_sql}.{files_sql}
            ),
            partition_inventory AS (
                SELECT partition_key,
                       count_if(content = 0 AND file_size_in_bytes > 0
                           AND file_size_in_bytes < {COMPACTION_SMALL_FILE_MAX_BYTES}) AS small_count,
                       count_if(content IS DISTINCT FROM 0) AS delete_count
                FROM inventory GROUP BY partition_key
            ),
            eligible_partitions AS (
                SELECT partition_key,
                       CASE WHEN partition_key > {cursor_sql} THEN 0 ELSE 1 END AS turn,
                       row_number() OVER (
                           ORDER BY CASE WHEN partition_key > {cursor_sql} THEN 0 ELSE 1 END,
                                    partition_key
                       ) AS partition_rank
                FROM partition_inventory
                WHERE small_count >= 2 AND delete_count = 0
            ),
            candidate_files AS (
                SELECT f.file_path, f.file_size_in_bytes, f.partition_key, p.turn
                FROM inventory f JOIN eligible_partitions p
                    ON f.partition_key = p.partition_key
                WHERE p.partition_rank <= {max_partitions}
                  AND f.content = 0 AND f.file_size_in_bytes > 0
                  AND f.file_size_in_bytes < {COMPACTION_SMALL_FILE_MAX_BYTES}
                ORDER BY p.turn, f.partition_key, f.file_path
                LIMIT {max(COMPACTION_DISCOVERY_MAX_FILES, max_files)}
            ),
            bounded_files AS (
                SELECT *, row_number() OVER (
                           ORDER BY turn, partition_key, file_path) AS file_rank,
                       sum(file_size_in_bytes) OVER (
                           ORDER BY turn, partition_key, file_path
                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_bytes
                FROM candidate_files
            ),
            within_budget AS (
                SELECT * FROM bounded_files
                WHERE file_rank <= {max_files} AND running_bytes <= {budget}
            ),
            grouped_files AS (
                SELECT *, count(*) OVER (PARTITION BY partition_key) AS selected_count
                FROM within_budget
            ),
            selected_files AS (
                SELECT * FROM grouped_files WHERE selected_count >= 2
            ),
            summary AS (
                SELECT (SELECT coalesce(count_if(delete_count > 0), 0)
                        FROM partition_inventory) AS skipped,
                       (SELECT partition_key FROM selected_files
                        ORDER BY file_rank DESC LIMIT 1) AS next_cursor
            )
            SELECT f.file_path, f.file_size_in_bytes, s.skipped,
                   f.partition_key, s.next_cursor
            FROM selected_files f CROSS JOIN summary s
            UNION ALL
            SELECT NULL, NULL, skipped, NULL, next_cursor FROM summary
            WHERE NOT EXISTS (SELECT 1 FROM selected_files)
        """)
        return cur.fetchall()
    finally:
        cur.close()


def _compaction_candidates(
    conn,
    *,
    schema: str,
    table: str,
    max_input_bytes: int,
    partition_offset: int = 0,
    max_files: int = COMPACTION_MAX_FILES_PER_TABLE,
    multi_partition: bool = False,
    partition_cursor: Optional[str] = None,
    max_partitions: int = COMPACTION_MAX_PARTITIONS_PER_PORTION,
) -> _CompactionProbeResult:
    """Return a bounded exact-path set from clean small-file partitions.

    The exact ``count_if`` predicate avoids permanently skipping partitions
    that contain both large and small files. Repeated portions use an offset
    in the ordered partition metadata for legacy maintenance callers. Bronze
    opts into a cyclic key cursor and selects across multiple partitions.
    Metadata is read again before every rewrite.

    Any partition containing a live position/equality delete file is excluded.
    Otherwise OPTIMIZE could read bytes that are absent from the data-file-only
    budget, and exact-path subset rewrites can leave active delete files behind.
    The skipped partition count is returned for operational visibility rather
    than silently undercounting that workload. A bounded discovery window
    reaches the ranking CTE. Both the file and byte
    limits are enforced in SQL and revalidated in Python before a path can
    reach ``OPTIMIZE``.
    """

    if type(max_files) is not int or not 2 <= max_files <= COMPACTION_MAX_FILES_PER_PORTION:
        raise ValueError("max_files exceeds the portion bound")
    if type(max_partitions) is not int or not 1 <= max_partitions <= COMPACTION_MAX_PARTITIONS_PER_PORTION:
        raise ValueError("max_partitions exceeds the portion bound")
    if type(partition_offset) is not int or partition_offset < 0:
        raise ValueError("partition_offset must be a non-negative integer")
    if type(max_input_bytes) is not int or max_input_bytes <= 0:
        raise ValueError("max_input_bytes must be a positive integer")
    budget = min(max_input_bytes, COMPACTION_MAX_INPUT_BYTES_PER_TABLE)
    if budget <= 0:
        return _CompactionProbeResult((), 0)
    schema_sql = _quote_identifier(schema)
    files_sql = _quote_identifier(f"{table}$files")
    if partition_cursor is not None:
        _path_sql_literal(partition_cursor)
    probe_query = (
        _run_multi_partition_probe if multi_partition else _run_compaction_probe_query
    )
    position = (
        {"partition_cursor": partition_cursor, "max_partitions": max_partitions}
        if multi_partition
        else {"partition_offset": partition_offset}
    )
    try:
        rows = probe_query(
            conn,
            schema_sql=schema_sql,
            files_sql=files_sql,
            budget=budget,
            **position,
            max_files=max_files,
        )
    except Exception as exc:
        if not _is_missing_partition_column_error(exc):
            raise
        # #1054: an unpartitioned Iceberg table exposes no ``partition``
        # column in ``$files``, so the partition-ranked probe fails with
        # COLUMN_NOT_FOUND. The whole table is then the single candidate:
        # same bounded predicates and delete-file contract, no grouping.
        rows = probe_query(
            conn,
            schema_sql=schema_sql,
            files_sql=files_sql,
            budget=budget,
            partitioned=False,
            **(
                {"partition_cursor": partition_cursor, "max_partitions": max_partitions}
                if multi_partition
                else {}
            ),
            max_files=max_files,
        )

    selected: list[tuple[str, int]] = []
    selected_paths: set[str] = set()
    selected_bytes = 0
    partition_counts = {}
    next_cursor = None
    skipped_delete_partitions: Optional[int] = None
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) != (5 if multi_partition else 3):
            raise RuntimeError("Iceberg compaction metadata row is malformed")
        if multi_partition:
            key, cursor = row[3:]
            if cursor is not None:
                _path_sql_literal(cursor)
            if skipped_delete_partitions is not None and cursor != next_cursor:
                raise RuntimeError("Iceberg compaction partition cursor is inconsistent")
            next_cursor = cursor
            if row[0] is not None:
                _path_sql_literal(key)
                partition_counts[key] = partition_counts.get(key, 0) + 1
        path = row[0]
        size = row[1]
        skipped = row[2]
        if type(skipped) is not int or skipped < 0:
            raise RuntimeError("Iceberg compaction delete-file summary is invalid")
        if (
            skipped_delete_partitions is not None
            and skipped != skipped_delete_partitions
        ):
            raise RuntimeError("Iceberg compaction delete-file summary is inconsistent")
        skipped_delete_partitions = skipped
        if path is None and size is None:
            if len(rows) != 1:
                raise RuntimeError("Iceberg compaction summary row is misplaced")
            continue
        # Validate the path now as well as at SQL rendering time. Metadata must
        # never be able to smuggle SQL through an operational procedure call.
        _path_sql_literal(path)
        if type(size) is not int or not 0 < size < COMPACTION_SMALL_FILE_MAX_BYTES:
            raise RuntimeError("Iceberg compaction metadata file size is invalid")
        if path in selected_paths:
            raise RuntimeError("Iceberg compaction metadata contains duplicate paths")
        selected.append((path, size))
        selected_paths.add(path)
        selected_bytes += size

    if len(selected) > max_files or selected_bytes > budget:
        raise RuntimeError("Iceberg compaction metadata exceeded its SQL bounds")
    if skipped_delete_partitions is None:
        raise RuntimeError("Iceberg compaction delete-file summary is missing")

    if multi_partition and len(partition_counts) > max_partitions:
        raise RuntimeError("Iceberg compaction metadata exceeded its SQL bounds")

    if multi_partition and (
        any(n < 2 for n in partition_counts.values())
        or (selected and next_cursor is None)
    ):
        raise RuntimeError("Iceberg compaction partition selection is invalid")

    # Trino rewrites small files only when at least two selected files belong
    # to the partition. A singleton procedure call would create no progress.
    return _CompactionProbeResult(
        tuple(selected) if len(selected) >= 2 else (),
        skipped_delete_partitions,
        next_cursor,
    )


@dataclass(frozen=True)
class _CompactionTarget:
    """One exact, already-bounded table rewrite candidate."""

    schema: str
    table: str
    display_name: str
    candidates: tuple[tuple[str, int], ...]

    @property
    def input_bytes(self) -> int:
        return sum(size for _path, size in self.candidates)


def _select_compaction_targets(
    candidates: Sequence[_CompactionTarget],
    *,
    rotation: int,
) -> list[_CompactionTarget]:
    """Choose a rotating, globally bounded subset of eligible tables.

    Airflow supplies a logical-run sequence (daily ordinal or weekly ordinal),
    keeping the rotation key stable across retries while moving the starting
    table by one full task allowance on the next scheduled run. Thus a stable
    set of eight perpetually eligible tables is covered in two runs instead of
    starving the latter four behind ``SHOW TABLES`` order.
    """

    if type(rotation) is not int or rotation < 0:
        raise ValueError("compaction_rotation must be a non-negative integer")
    if not candidates:
        return []

    ordered = sorted(candidates, key=lambda item: item.display_name)
    start = (rotation * COMPACTION_MAX_TABLES_PER_RUN) % len(ordered)
    rotated = ordered[start:] + ordered[:start]
    selected: list[_CompactionTarget] = []
    selected_bytes = 0
    for target in rotated:
        if len(selected) >= COMPACTION_MAX_TABLES_PER_RUN:
            break
        if target.input_bytes > COMPACTION_MAX_INPUT_BYTES_PER_TABLE:
            raise RuntimeError("Iceberg compaction target exceeds its table bound")
        if selected_bytes + target.input_bytes > COMPACTION_MAX_INPUT_BYTES_PER_RUN:
            continue
        selected.append(target)
        selected_bytes += target.input_bytes
    return selected


def _compact_exact_files(
    conn,
    *,
    schema: str,
    table: str,
    candidates: Sequence[tuple[str, int]],
    max_files: int = COMPACTION_MAX_FILES_PER_TABLE,
) -> dict:
    """Compact only the validated file paths selected by the bounded probe."""

    if type(max_files) is not int or not 2 <= max_files <= COMPACTION_MAX_FILES_PER_PORTION:
        raise ValueError("max_files exceeds the portion bound")
    if not 2 <= len(candidates) <= max_files:
        raise RuntimeError("Iceberg compaction candidate count is outside its bound")
    total_bytes = 0
    path_literals: list[str] = []
    seen: set[str] = set()
    for path, size in candidates:
        literal = _path_sql_literal(path)
        if (
            path in seen
            or type(size) is not int
            or not 0 < size < COMPACTION_SMALL_FILE_MAX_BYTES
        ):
            raise RuntimeError("Iceberg compaction candidates are invalid")
        seen.add(path)
        total_bytes += size
        path_literals.append(literal)
    if total_bytes > COMPACTION_MAX_INPUT_BYTES_PER_TABLE:
        raise RuntimeError("Iceberg compaction input exceeds its per-table bound")

    fq = f"iceberg.{_quote_identifier(schema)}.{_quote_identifier(table)}"
    return _exec_alter(
        conn,
        f"ALTER TABLE {fq} EXECUTE optimize("
        f"file_size_threshold => '{COMPACTION_FILE_SIZE_THRESHOLD}') "
        'WHERE "$path" IN (' + ",".join(path_literals) + ")",
    )


def _maintain_one(conn, fq: str, retention_threshold: str) -> dict:
    """Keep TM immutable capture snapshots while applying normal other retention."""
    table = _tm_career_table(fq)
    if table:
        try:
            from scrapers.transfermarkt.writer import writer_lock, shared_writer_lock_ready
        except ImportError:
            # See _exec_alter: trees without the TM scraper stack skip instead
            # of failing the weekly sweep.
            logger.warning('TM retention skipped: transfermarkt writer not present in this tree')
            return {'retention_skipped': True, 'reason': 'shared_tm_writer_lock_required',
                'deleted_files_count': 0, 'scanned_files_count': 0}
        if not shared_writer_lock_ready():
            logger.warning('TM retention skipped: shared host writer lock is not configured')
            return {'retention_skipped': True, 'reason': 'shared_tm_writer_lock_required',
                'deleted_files_count': 0, 'scanned_files_count': 0}
        from scrapers.transfermarkt.career_refs import TABLE, LEGACY_TABLES, ANCHORS_TABLE
        native = next((key for key, legacy in LEGACY_TABLES.items() if legacy == table), table)
        snapshot_field = 'legacy_snapshot_id' if table != native else 'snapshot_id'
        with writer_lock():
            try:
                protected = int(_fetch_scalar(conn, f"SELECT COUNT(*) FROM {TABLE} WHERE native_table = '{native}' AND {snapshot_field} IS NOT NULL") or 0)
            except Exception as exc:
                if any(token in str(exc).lower() for token in ('table_not_found', 'table not found', 'does not exist')):
                    protected = 0  # Pre-1399 source has no new immutable pins.
                else:
                    raise  # An unavailable pin registry cannot permit cleanup.
            try:
                protected += int(_fetch_scalar(conn, f"SELECT COUNT(*) FROM {ANCHORS_TABLE} WHERE table_name = '{table}'") or 0)
            except Exception as exc:
                if not any(token in str(exc).lower() for token in ('table_not_found', 'table not found', 'does not exist')):
                    raise
            if protected:
                logger.info('TM retention preserved %s: %d immutable capture receipts', fq, protected)
                return {'retention_skipped': True, 'protected_receipt_count': protected,
                    'deleted_files_count': 0, 'scanned_files_count': 0}
            return _maintain_one_unprotected(conn, fq, retention_threshold)
    return _maintain_one_unprotected(conn, fq, retention_threshold)


def _maintain_one_unprotected(conn, fq: str, retention_threshold: str) -> dict:
    _exec_alter(conn, f"ALTER TABLE {fq} EXECUTE expire_snapshots(retention_threshold => '{retention_threshold}')")
    return _exec_alter(conn, f"ALTER TABLE {fq} EXECUTE remove_orphan_files(retention_threshold => '{retention_threshold}')")


def maintain_iceberg_tables(
    schemas: Tuple[str, ...] = DEFAULT_SCHEMAS,
    retention_threshold: str = DEFAULT_RETENTION,
    table_filter: Optional[Iterable[str]] = None,
    *,
    compact_live_files: bool = False,
    compaction_rotation: Optional[int] = None,
    compaction_schemas: Optional[Iterable[str]] = None,
) -> dict:
    """Run bounded compaction and retention maintenance on Iceberg tables.

    Args:
        schemas: which Iceberg schemas to walk (default bronze/silver/gold).
        retention_threshold: '30d' for weekly, shorter values for the split
            daily high-churn groups.
            Requires `iceberg.{expire-snapshots,remove-orphan-files}.min-retention`
            in `configs/trino/catalog/iceberg.properties` to allow it.
        table_filter: if set, only tables whose short name is in this set
            are processed (used by the daily high-churn DAG).
        compact_live_files: opt in to an exact-path, globally bounded small-file
            rewrite before snapshot/orphan retention. A bare/full-table
            ``OPTIMIZE`` is never issued.
        compaction_schemas: schemas eligible for rewriting; retention still
            processes every requested schema.
        compaction_rotation: logical scheduled-run sequence used to rotate the
            first eligible table fairly. Daily DAGs pass a date ordinal and
            weekly DAGs pass ``ordinal // 7``. Defaults to today's ordinal for
            direct/manual invocations.
    """
    compaction_schema_set = set(compaction_schemas) if compaction_schemas is not None else set(schemas)
    filter_set = set(table_filter) if table_filter is not None else None
    if type(compact_live_files) is not bool:
        raise ValueError("compact_live_files must be a boolean")
    if compaction_rotation is None:
        compaction_rotation = date.today().toordinal()
    if type(compaction_rotation) is not int or compaction_rotation < 0:
        raise ValueError("compaction_rotation must be a non-negative integer")

    conn = _connect()
    total_tables = 0
    total_deleted = 0
    total_scanned = 0
    retention_successes = 0
    retention_errors: List[str] = []
    failure_messages: dict[str, str] = {}
    tables_to_maintain: list[tuple[str, str, str, str]] = []

    compaction_tables_probed = 0
    compaction_tables_eligible = 0
    compaction_tables_selected = 0
    compaction_tables_succeeded = 0
    compaction_delete_partitions_skipped = 0
    compaction_files_selected = 0
    compaction_input_bytes_selected = 0
    compaction_rewritten_data_files = 0
    compaction_added_data_files = 0
    compaction_removed_delete_files = 0
    skipped_staging_tables = 0

    def add_failure(target: str, stage: str, error: object) -> None:
        detail = f"{stage}: {error}"
        previous = failure_messages.get(target)
        failure_messages[target] = (f"{previous}; {detail}" if previous else detail)[
            :600
        ]

    def reconnect() -> None:
        nonlocal conn
        try:
            conn.close()
        except Exception:
            pass
        conn = _connect()

    try:
        # Enumerate first so compaction selection is independent of SHOW TABLES
        # order and retention can still run for every discovered target.
        for schema in schemas:
            try:
                tables = _list_tables(conn, schema)
            except Exception as e:
                display_schema = f"iceberg.{schema}"
                logger.error("Failed to list tables in %s: %s", display_schema, e)
                add_failure(display_schema, "list_tables", e)
                reconnect()
                continue

            for table in tables:
                if filter_set is not None and table not in filter_set:
                    continue
                if filter_set is None and "__stg_" in table:
                    skipped_staging_tables += 1
                    continue
                display_name = f"iceberg.{schema}.{table}"
                sql_name = (
                    f"iceberg.{_quote_identifier(schema)}.{_quote_identifier(table)}"
                )
                tables_to_maintain.append((schema, table, display_name, sql_name))

        total_tables = len(tables_to_maintain)

        if compact_live_files:
            eligible: list[_CompactionTarget] = []
            for schema, table, display_name, _sql_name in tables_to_maintain:
                if schema not in compaction_schema_set:
                    continue
                compaction_tables_probed += 1
                try:
                    probe = _compaction_candidates(
                        conn,
                        schema=schema,
                        table=table,
                        max_input_bytes=COMPACTION_MAX_INPUT_BYTES_PER_TABLE,
                    )
                except trino_lib.exceptions.TrinoConnectionError as e:
                    logger.warning(
                        "Connection lost probing compaction for %s: %s",
                        display_name,
                        e,
                    )
                    add_failure(display_name, "compaction_probe_connection", e)
                    reconnect()
                    continue
                except Exception as e:
                    if "__stg_" in table and _is_table_not_found_error(e):
                        logger.info("Skipping vanished staging table during probe: %s", display_name)
                        continue
                    logger.error("Compaction probe failed on %s: %s", display_name, e)
                    add_failure(display_name, "compaction_probe", e)
                    continue

                compaction_delete_partitions_skipped += probe.skipped_delete_partitions
                if probe.candidates:
                    compaction_tables_eligible += 1
                    eligible.append(
                        _CompactionTarget(
                            schema=schema,
                            table=table,
                            display_name=display_name,
                            candidates=probe.candidates,
                        )
                    )

            selected_targets = _select_compaction_targets(
                eligible,
                rotation=compaction_rotation,
            )
            for target in selected_targets:
                # Charge budgets before executing. A failed procedure attempt
                # must not allow a later table to exceed this task's rewrite
                # envelope.
                compaction_tables_selected += 1
                compaction_files_selected += len(target.candidates)
                compaction_input_bytes_selected += target.input_bytes
                try:
                    stats = _compact_exact_files(
                        conn,
                        schema=target.schema,
                        table=target.table,
                        candidates=target.candidates,
                    )
                    compaction_tables_succeeded += 1
                    compaction_rewritten_data_files += int(
                        stats.get("rewritten_data_files_count", 0) or 0
                    )
                    compaction_added_data_files += int(
                        stats.get("added_data_files_count", 0) or 0
                    )
                    compaction_removed_delete_files += int(
                        stats.get("removed_delete_files_count", 0) or 0
                    )
                except trino_lib.exceptions.TrinoConnectionError as e:
                    logger.warning(
                        "Connection lost compacting %s: %s",
                        target.display_name,
                        e,
                    )
                    add_failure(
                        target.display_name,
                        "compaction_connection",
                        e,
                    )
                    reconnect()
                except Exception as e:
                    logger.error("Compaction failed on %s: %s", target.display_name, e)
                    add_failure(target.display_name, "compaction", e)

        # Retention deliberately follows compaction, but preserves the rollback
        # window: superseded files from this rewrite remain referenced until its
        # snapshot ages past the threshold. This pass only reclaims history that
        # was already old enough. Every table is attempted even if compaction
        # discovery or execution failed.
        for _schema, _table, display_name, sql_name in tables_to_maintain:
            try:
                stats = _maintain_one(conn, sql_name, retention_threshold)
                retention_successes += 1
                deleted = int(stats.get("deleted_files_count", 0) or 0)
                scanned = int(stats.get("scanned_files_count", 0) or 0)
                total_deleted += deleted
                total_scanned += scanned
                if deleted > 0:
                    logger.info(
                        "%s: scanned=%d deleted=%d",
                        display_name,
                        scanned,
                        deleted,
                    )
            except trino_lib.exceptions.TrinoConnectionError as e:
                logger.warning(
                    "Connection lost on %s, reconnecting: %s", display_name, e
                )
                add_failure(display_name, "retention_connection", e)
                retention_errors.append(str(e))
                reconnect()
            except Exception as e:
                if "__stg_" in _table and _is_table_not_found_error(e):
                    logger.info("Skipping vanished staging table during retention: %s", display_name)
                    continue
                logger.error("Maintenance failed on %s: %s", display_name, e)
                add_failure(display_name, "retention", e)
                retention_errors.append(str(e))
    finally:
        try:
            conn.close()
        except Exception:
            pass

    failures: List[Tuple[str, str]] = list(failure_messages.items())
    if compaction_delete_partitions_skipped > 0:
        logger.warning(
            "Iceberg compaction policy %s skipped %d live-delete partition(s)",
            COMPACTION_DELETE_FILE_POLICY,
            compaction_delete_partitions_skipped,
        )
    logger.info(
        "Iceberg maintenance done: tables=%d retained=%d skipped_stg=%d scanned=%d "
        "deleted=%d compacted=%d/%d selected_files=%d selected_bytes=%d "
        "delete_partitions_skipped=%d failures=%d",
        total_tables,
        retention_successes,
        skipped_staging_tables,
        total_scanned,
        total_deleted,
        compaction_tables_succeeded,
        compaction_tables_selected,
        compaction_files_selected,
        compaction_input_bytes_selected,
        compaction_delete_partitions_skipped,
        len(failures),
    )
    for fq, err in failures:
        logger.warning("  FAIL %s: %s", fq, err)

    # #266: a systemic misconfiguration (e.g. min-retention floor above the
    # requested threshold) makes EVERY per-table expire fail while the task
    # still returns "success". Raise when nothing could be processed so the
    # sweep can no longer no-op silently.
    if total_tables > 0 and retention_successes == 0:
        first_error = retention_errors[0] if retention_errors else "unknown error"
        raise RuntimeError(
            f"Iceberg maintenance failed on all {total_tables} tables "
            f"(first retention error: {first_error})"
        )

    return {
        "tables_processed": total_tables,
        "retention_tables_succeeded": retention_successes,
        "files_scanned": total_scanned,
        "files_deleted": total_deleted,
        "compaction_enabled": compact_live_files,
        "compaction_tables_probed": compaction_tables_probed,
        "compaction_tables_eligible": compaction_tables_eligible,
        "compaction_tables_selected": compaction_tables_selected,
        "compaction_tables_succeeded": compaction_tables_succeeded,
        "compaction_delete_file_policy": COMPACTION_DELETE_FILE_POLICY,
        "compaction_delete_partitions_skipped": (compaction_delete_partitions_skipped),
        "compaction_files_selected": compaction_files_selected,
        "compaction_input_bytes_selected": compaction_input_bytes_selected,
        "compaction_rewritten_data_files": compaction_rewritten_data_files,
        "compaction_added_data_files": compaction_added_data_files,
        "compaction_removed_delete_files": compaction_removed_delete_files,
        "failures": failures,
    }
