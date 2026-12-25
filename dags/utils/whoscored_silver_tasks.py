"""Dedicated WhoScored Silver runner, per-partition reconciliation & revision log (#2867, epic #2853).

Built locally on the public primitives of ``utils.silver_core_runner`` under the
``src_whoscored`` Trino principal without modifying sealed ``utils.silver_tasks``
or shared ``utils.silver_core_runner``:

  - Split wave sizes: ``max_partitions_per_batch=1`` for the 3 heavy tables
    (``whoscored_match_events``, ``whoscored_player_match_stats``,
    ``whoscored_team_match_stats``) and ``20`` for the 9 lightweight partitioned
    tables (within the 15-20 requirement).
  - Empty-partition crash safety: ``stage_before_delete=True``, per-partition
    >= 95% completeness guard, and explicit ``build_state`` invalidation *before*
    ``DELETE`` so a crash between ``DELETE`` and ``INSERT`` guarantees rebuild on
    the next run even with ``force_rebuild=False``.
  - Incomplete-manifest protection: auto-drop of vanished (``gone``) partitions
    and full-table reset on schema/template drift are forbidden when the manifest
    signal is incomplete.
  - Compact per-run ``ws2`` latest-batch slice (``iceberg.ops.whoscored_silver_ws2_latest_slice``)
    built once per run from ``whoscored_match_ingest_manifest`` so waves and
    reconciliation join physical ``ws2`` tables directly instead of rescanning
    ``*_current`` views and legacy ``UNION ALL`` branches ~280 times; dirty
    signals hash current ``ws2`` batches via ``CHECKSUM``.
  - Plan B single-partition OOM fallback: divides heavy tables inside
    ``(league, season)`` into 4 disjoint ``MOD(game_id, 4)`` buckets preserving
    100% of rows and columns (also selectable via ``use_game_id_buckets=True``).
  - Per-partition Bronze-vs-Silver reconciliation & DQ (no single global
    ``COUNT(DISTINCT ROW(...))`` over ~450M rows), covering known nuances:
    28 ``ws2`` ``v8`` matches (``match_status IS NULL``), nullable
    ``team_event_id`` on historical ``OffsideGiven`` (#2814), and preserving the
    live ``VIEW iceberg.silver.whoscored_player_profile_current``.
  - Match ``revision_log`` tracking changes to date/start_time, score, status,
    and parser version in ``iceberg.ops.whoscored_match_revision_log``.

Kept free of top-level ``airflow``, ``trino``, and ``scrapers`` imports so
standalone unit tests and offline checks run cleanly.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, Tuple

try:
    from utils import silver_core_runner as runner
except ImportError:  # pragma: no cover - repo-root import fallback
    from dags.utils import silver_core_runner as runner

logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[2]

WHOSCORED_SOURCE = "whoscored"
WHOSCORED_TRINO_USER = "src_whoscored"
WHOSCORED_TRINO_PASSWORD_ENV = "TRINO_SRC_WHOSCORED_PASSWORD"

SILVER_CATALOG = "iceberg"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze"
OPS_SCHEMA = "ops"
SILVER_SCHEMA_FQN = f"{SILVER_CATALOG}.{SILVER_SCHEMA}"
BUILD_STATE_TABLE = f"{SILVER_CATALOG}.{OPS_SCHEMA}.whoscored_silver_build_state"
WS2_LATEST_SLICE_TABLE = f"{SILVER_CATALOG}.{OPS_SCHEMA}.whoscored_silver_ws2_latest_slice"
MATCH_SNAPSHOT_TABLE = f"{SILVER_CATALOG}.{OPS_SCHEMA}.whoscored_match_snapshot"
MATCH_REVISION_LOG_TABLE = f"{SILVER_CATALOG}.{OPS_SCHEMA}.whoscored_match_revision_log"
LIVE_PROFILE_CURRENT_VIEW = "whoscored_player_profile_current"

HEAVY_TABLE_MAX_PARTITIONS_PER_BATCH = 1
LIGHT_TABLE_MAX_PARTITIONS_PER_BATCH = 20
DEFAULT_MAX_PARTITIONS_PER_BATCH = LIGHT_TABLE_MAX_PARTITIONS_PER_BATCH
MAX_PARTITIONS_PER_BATCH_CAP = runner.MAX_PARTITIONS_PER_BATCH_CAP
MIN_COMPLETENESS_RATIO = runner.DEFAULT_MIN_COMPLETENESS_RATIO
PLAN_B_GAME_ID_BUCKETS = 4

HEAVY_SILVER_TABLES: frozenset[str] = frozenset(
    {
        "whoscored_match_events",
        "whoscored_player_match_stats",
        "whoscored_team_match_stats",
    }
)
PLAN_B_ELIGIBLE_TABLES: frozenset[str] = HEAVY_SILVER_TABLES

WS2_CURRENT_TO_PHYSICAL: Dict[str, str] = {
    "whoscored_matches_current": "whoscored_matches",
    "whoscored_formations_current": "whoscored_formations",
    "whoscored_lineups_current": "whoscored_lineups",
    "whoscored_substitutions_current": "whoscored_substitutions",
    "whoscored_events_current": "whoscored_events",
    "whoscored_player_match_stats_current": "whoscored_player_match_stats",
    "whoscored_team_match_stats_current": "whoscored_team_match_stats",
}

WS2_DATASET_KEYS: Dict[str, str] = {
    "whoscored_matches": "matches",
    "whoscored_match_formations": "formations",
    "whoscored_match_lineups": "lineups",
    "whoscored_match_substitutions": "substitutions",
    "whoscored_match_events": "events",
    "whoscored_player_match_stats": "player_match_stats",
    "whoscored_team_match_stats": "team_match_stats",
}

WSP2_DATASET_KEYS: Dict[str, str] = {
    "whoscored_missing_players": "missing_players",
    "whoscored_preview_lineups": "preview_lineups",
    "whoscored_preview_sections": "preview_sections",
}

_SEASON_RE = re.compile(r"^[A-Za-z0-9._/-]{1,32}$")
_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
_QUALIFIED_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*\.[a-zA-Z_][a-zA-Z0-9_]*\.[a-zA-Z_][a-zA-Z0-9_]*$")
_UTC_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?$")
_MEMORY_ERROR = re.compile(
    r"EXCEEDED_LOCAL_MEMORY_LIMIT|EXCEEDED_GLOBAL_MEMORY_LIMIT|exceeded .*memory limit",
    re.I,
)
_DANGEROUS_KEYWORDS = frozenset(
    {
        "DROP",
        "DELETE",
        "INSERT",
        "UPDATE",
        "ALTER",
        "CREATE",
        "TRUNCATE",
        "EXEC",
        "EXECUTE",
        "GRANT",
        "REVOKE",
        "UNION",
        "INTO",
    }
)
_RESERVED_QUOTED_COLS = frozenset(
    {
        "action",
        "minute",
        "source",
        "name",
        "position",
        "period",
        "status",
        "type",
        "filter",
        "field",
        "second",
        "start",
        "end",
        "rank",
        "text",
        "level",
    }
)


@dataclass(frozen=True)
class WhoScoredSilverTable:
    """Declarative specification for one Charter §8 WhoScored Silver table."""

    task_id: str
    spec: runner.SilverTableSpec
    scope: str
    generation: str
    is_anchor: bool = False
    max_batch_cap: int = DEFAULT_MAX_PARTITIONS_PER_BATCH
    varchar_non_empty_key_cols: Tuple[str, ...] = ()

    @property
    def table_name(self) -> str:
        return self.spec.table_name

    @property
    def sql_file(self) -> str:
        return f"dags/sql/silver/{self.spec.sql_file}"

    @property
    def partition_columns(self) -> Tuple[str, ...]:
        return self.spec.partition_columns

    @property
    def natural_key(self) -> Tuple[str, ...]:
        return self.spec.natural_key

    @property
    def bronze_sources(self) -> Tuple[str, ...]:
        return self.spec.signal_sources


@dataclass(frozen=True)
class PartitionedSignalBundle:
    """Full-history per-partition signals paired with manifest completeness status."""

    signals: Dict[Tuple[str, ...], runner.Signal]
    manifest_complete: bool
    incomplete_reason: Optional[str] = None


def _p_spec(
    table_name: str,
    natural_key: Tuple[str, ...],
    signal_sources: Tuple[str, ...],
) -> runner.SilverTableSpec:
    return runner.SilverTableSpec(
        table_name=table_name,
        sql_file=f"{table_name}.sql.j2",
        partition_columns=("league", "season"),
        bronze_partition_columns=("league", "season"),
        natural_key=natural_key,
        signal_sources=signal_sources,
        partition_types={"league": "varchar", "season": "varchar"},
    )


def _u_spec(
    table_name: str,
    natural_key: Tuple[str, ...],
    signal_sources: Tuple[str, ...],
) -> runner.SilverTableSpec:
    return runner.SilverTableSpec(
        table_name=table_name,
        sql_file=f"{table_name}.sql",
        partition_columns=(),
        natural_key=natural_key,
        signal_sources=signal_sources,
    )


# Ordered specification of all 22 WhoScored Silver core tables
# matching configs/medallion/whoscored_silver/core_schema.yaml 1:1.
WHOSCORED_SILVER_TABLES: Tuple[WhoScoredSilverTable, ...] = (
    # Group A — 12 partitioned match/schedule/preview tables (C2, #2862)
    WhoScoredSilverTable(
        task_id="schedule",
        spec=_p_spec(
            "whoscored_schedule",
            ("league", "season", "game_id"),
            ("whoscored_schedule_current",),
        ),
        scope="context",
        generation="wss2",
        is_anchor=True,
        max_batch_cap=LIGHT_TABLE_MAX_PARTITIONS_PER_BATCH,
        varchar_non_empty_key_cols=("league", "season"),
    ),
    WhoScoredSilverTable(
        task_id="matches",
        spec=_p_spec(
            "whoscored_matches",
            ("league", "season", "game_id"),
            (
                "whoscored_matches_current",
                "whoscored_schedule_current",
                "whoscored_match_ingest_manifest",
            ),
        ),
        scope="context",
        generation="ws2",
        is_anchor=True,
        max_batch_cap=LIGHT_TABLE_MAX_PARTITIONS_PER_BATCH,
        varchar_non_empty_key_cols=("league", "season"),
    ),
    WhoScoredSilverTable(
        task_id="match_formations",
        spec=_p_spec(
            "whoscored_match_formations",
            ("league", "season", "game_id", "team_id", "formation_index"),
            ("whoscored_formations_current",),
        ),
        scope="context",
        generation="ws2",
        max_batch_cap=LIGHT_TABLE_MAX_PARTITIONS_PER_BATCH,
        varchar_non_empty_key_cols=("league", "season"),
    ),
    WhoScoredSilverTable(
        task_id="match_lineups",
        spec=_p_spec(
            "whoscored_match_lineups",
            ("league", "season", "game_id", "player_id"),
            ("whoscored_lineups_current",),
        ),
        scope="context",
        generation="ws2",
        max_batch_cap=LIGHT_TABLE_MAX_PARTITIONS_PER_BATCH,
        varchar_non_empty_key_cols=("league", "season"),
    ),
    WhoScoredSilverTable(
        task_id="match_substitutions",
        spec=_p_spec(
            "whoscored_match_substitutions",
            ("league", "season", "game_id", "team_id", "player_id", "expanded_minute", "action"),
            ("whoscored_substitutions_current",),
        ),
        scope="context",
        generation="ws2",
        max_batch_cap=LIGHT_TABLE_MAX_PARTITIONS_PER_BATCH,
        varchar_non_empty_key_cols=("league", "season", "action"),
    ),
    WhoScoredSilverTable(
        task_id="match_events",
        spec=_p_spec(
            "whoscored_match_events",
            ("league", "season", "game_id", "source_event_id"),
            ("whoscored_events_current",),
        ),
        scope="context",
        generation="ws2",
        max_batch_cap=HEAVY_TABLE_MAX_PARTITIONS_PER_BATCH,
        varchar_non_empty_key_cols=("league", "season"),
    ),
    WhoScoredSilverTable(
        task_id="player_match_stats",
        spec=_p_spec(
            "whoscored_player_match_stats",
            ("league", "season", "game_id", "player_id", "metric", "minute"),
            ("whoscored_player_match_stats_current",),
        ),
        scope="context",
        generation="ws2",
        max_batch_cap=HEAVY_TABLE_MAX_PARTITIONS_PER_BATCH,
        varchar_non_empty_key_cols=("league", "season", "metric"),
    ),
    WhoScoredSilverTable(
        task_id="team_match_stats",
        spec=_p_spec(
            "whoscored_team_match_stats",
            ("league", "season", "game_id", "side", "metric", "minute"),
            ("whoscored_team_match_stats_current",),
        ),
        scope="context",
        generation="ws2",
        max_batch_cap=HEAVY_TABLE_MAX_PARTITIONS_PER_BATCH,
        varchar_non_empty_key_cols=("league", "season", "side", "metric"),
    ),
    WhoScoredSilverTable(
        task_id="match_incidents",
        spec=_p_spec(
            "whoscored_match_incidents",
            ("league", "season", "game_id", "source_ordinal"),
            ("whoscored_match_incidents_current",),
        ),
        scope="context",
        generation="wss2",
        max_batch_cap=LIGHT_TABLE_MAX_PARTITIONS_PER_BATCH,
        varchar_non_empty_key_cols=("league", "season"),
    ),
    WhoScoredSilverTable(
        task_id="missing_players",
        spec=_p_spec(
            "whoscored_missing_players",
            ("league", "season", "game_id", "player_id"),
            ("whoscored_missing_players_current",),
        ),
        scope="context",
        generation="wsp2",
        max_batch_cap=LIGHT_TABLE_MAX_PARTITIONS_PER_BATCH,
        varchar_non_empty_key_cols=("league", "season"),
    ),
    WhoScoredSilverTable(
        task_id="preview_lineups",
        spec=_p_spec(
            "whoscored_preview_lineups",
            ("league", "season", "game_id", "side", "player_id"),
            ("whoscored_preview_lineups_current",),
        ),
        scope="context",
        generation="wsp2",
        max_batch_cap=LIGHT_TABLE_MAX_PARTITIONS_PER_BATCH,
        varchar_non_empty_key_cols=("league", "season", "side"),
    ),
    WhoScoredSilverTable(
        task_id="preview_sections",
        spec=_p_spec(
            "whoscored_preview_sections",
            ("league", "season", "game_id", "section_type", "source", "heading"),
            ("whoscored_preview_sections_current",),
        ),
        scope="context",
        generation="wsp2",
        max_batch_cap=LIGHT_TABLE_MAX_PARTITIONS_PER_BATCH,
        # source and heading intentionally normalize NULL/blank to '' sentinel per C1/C2.
        varchar_non_empty_key_cols=("league", "season", "section_type"),
    ),
    # Group B — 10 unpartitioned reference/profile/stage tables (C3, #2863)
    WhoScoredSilverTable(
        task_id="competitions",
        spec=_u_spec(
            "whoscored_competitions",
            ("competition_id",),
            ("whoscored_competitions_current",),
        ),
        scope="global",
        generation="wsc2",
        varchar_non_empty_key_cols=("competition_id",),
    ),
    WhoScoredSilverTable(
        task_id="seasons",
        spec=_u_spec(
            "whoscored_seasons",
            ("competition_id", "source_season_id"),
            ("whoscored_seasons_current",),
        ),
        scope="global",
        generation="wsc2",
        varchar_non_empty_key_cols=("competition_id",),
    ),
    WhoScoredSilverTable(
        task_id="stages",
        spec=_u_spec(
            "whoscored_stages",
            ("stage_id",),
            ("whoscored_stages_current",),
        ),
        scope="global",
        generation="wsc2",
        varchar_non_empty_key_cols=(),
    ),
    WhoScoredSilverTable(
        task_id="event_type_dictionary",
        spec=_u_spec(
            "whoscored_event_type_dictionary",
            ("event_type_code",),
            ("whoscored_event_type_dictionary_current",),
        ),
        scope="global",
        generation="dict",
        varchar_non_empty_key_cols=(),
    ),
    WhoScoredSilverTable(
        task_id="player_profiles",
        spec=_u_spec(
            "whoscored_player_profiles",
            ("player_id",),
            ("whoscored_player_profile_versions",),
        ),
        scope="global",
        generation="wspr2",
        varchar_non_empty_key_cols=(),
    ),
    WhoScoredSilverTable(
        task_id="player_characteristics",
        spec=_u_spec(
            "whoscored_player_characteristics",
            ("player_id", "kind", "name", "position"),
            ("whoscored_player_characteristics_current",),
        ),
        scope="global",
        generation="wspr2",
        # position is BIGINT in core_schema.yaml; only kind and name are VARCHAR.
        varchar_non_empty_key_cols=("kind", "name"),
    ),
    WhoScoredSilverTable(
        task_id="stage_standings",
        spec=_u_spec(
            "whoscored_stage_standings",
            ("league", "season", "stage_id", "table_index", "block_index", "row_index"),
            ("whoscored_stage_standings_current",),
        ),
        scope="context",
        generation="wss2",
        varchar_non_empty_key_cols=("league", "season"),
    ),
    WhoScoredSilverTable(
        task_id="stage_forms",
        spec=_u_spec(
            "whoscored_stage_forms",
            ("league", "season", "stage_id", "table_index", "block_index", "row_index"),
            ("whoscored_stage_forms_current",),
        ),
        scope="context",
        generation="wss2",
        varchar_non_empty_key_cols=("league", "season"),
    ),
    WhoScoredSilverTable(
        task_id="stage_streaks",
        spec=_u_spec(
            "whoscored_stage_streaks",
            ("league", "season", "stage_id", "table_index", "block_index", "row_index"),
            ("whoscored_stage_streaks_current",),
        ),
        scope="context",
        generation="wss2",
        varchar_non_empty_key_cols=("league", "season"),
    ),
    WhoScoredSilverTable(
        task_id="stage_performance",
        spec=_u_spec(
            "whoscored_stage_performance",
            ("league", "season", "stage_id", "table_index", "block_index", "row_index"),
            ("whoscored_stage_performance_current",),
        ),
        scope="context",
        generation="wss2",
        varchar_non_empty_key_cols=("league", "season"),
    ),
)

WHOSCORED_SILVER_TABLES_BY_NAME: Dict[str, WhoScoredSilverTable] = {
    t.table_name: t for t in WHOSCORED_SILVER_TABLES
}
PARTITIONED_SILVER_TABLES: Tuple[WhoScoredSilverTable, ...] = tuple(
    t for t in WHOSCORED_SILVER_TABLES if t.partition_columns
)
UNPARTITIONED_SILVER_TABLES: Tuple[WhoScoredSilverTable, ...] = tuple(
    t for t in WHOSCORED_SILVER_TABLES if not t.partition_columns
)


# ---------------------------------------------------------------------------
# Local helpers (avoid coupling to private functions in silver_core_runner)
# ---------------------------------------------------------------------------


def _sql_str(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _sql_in(values: Sequence[str]) -> str:
    return ", ".join(_sql_str(v) for v in values)


def _quote_col(col: str) -> str:
    _validate_identifier(col, "column")
    return f'"{col}"' if col.lower() in _RESERVED_QUOTED_COLS else col


def _validate_identifier(name: str, context: str = "identifier") -> str:
    if not isinstance(name, str) or not name:
        raise ValueError(f"SQL {context} must be a non-empty string, got {name!r}")
    if not _IDENT_RE.fullmatch(name) or name.upper() in _DANGEROUS_KEYWORDS:
        raise ValueError(f"Invalid SQL {context}: {name!r}")
    return name


def _validate_qualified_table(name: str, context: str = "table") -> str:
    if not isinstance(name, str) or not _QUALIFIED_RE.fullmatch(name):
        raise ValueError(f"Invalid qualified SQL {context}: {name!r}")
    return name


def _format_utc_timestamp_literal(ts: str, *, with_timezone: bool = False) -> str:
    raw = str(ts).strip()
    if not _UTC_TS_RE.fullmatch(raw):
        raise ValueError(f"Invalid UTC timestamp for Bronze watermark: {ts!r}")
    body = raw.replace("T", " ")
    return f"TIMESTAMP '{body} UTC'" if with_timezone else f"TIMESTAMP '{body}'"


def _is_memory_error(exc: BaseException) -> bool:
    return bool(_MEMORY_ERROR.search(str(exc)))


def _is_positional_schema_drift(exc: BaseException) -> bool:
    msg = str(exc)
    return "ICEBERG_COMMIT_ERROR" in msg and "respective positions" in msg


def _run(cur: Any, sql: str) -> List[Tuple[Any, ...]]:
    cur.execute(sql)
    return list(cur.fetchall() or [])


def _raise_task_error(message: str) -> None:
    try:
        from airflow.exceptions import AirflowException
    except ImportError:
        raise RuntimeError(message)
    raise AirflowException(message)


def _table_exists(cur: Any, schema: str, table_name: str) -> bool:
    catalog, schema_name = schema.split(".")
    rows = _run(
        cur,
        "SELECT table_name\n"
        f"FROM {catalog}.information_schema.tables\n"
        f"WHERE table_schema = {_sql_str(schema_name)}\n"
        f"  AND table_name = {_sql_str(table_name)}",
    )
    return bool(rows)


def _create_or_replace_table(
    cur: Any,
    relation: str,
    ctas_sql: str,
    *,
    log: Callable[[str], Any] = logger.info,
) -> None:
    try:
        _run(cur, ctas_sql)
    except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
        if not _is_positional_schema_drift(exc):
            raise
        log(f"{relation}: positional schema drift (#741), dropping and retrying CTAS")
        _run(cur, f"DROP TABLE IF EXISTS {relation}")
        _run(cur, ctas_sql)


def _drop_stage_best_effort(cur: Any, stage_rel: str, *, ignore_all: bool) -> None:
    try:
        _run(cur, f"DROP TABLE IF EXISTS {stage_rel}")
    except runner.SilverAdmissionClosed:
        return
    except Exception as drop_exc:  # noqa: BLE001 - cleanup must not mask original error
        if ignore_all:
            logger.warning("Failed dropping stage table %s during error cleanup: %s", stage_rel, drop_exc)
            return
        raise


def _delete_table_state(
    cur: Any,
    cfg: runner.SilverSourceConfig,
    table_name: str,
    encoded_keys: Optional[Iterable[str]] = None,
) -> None:
    where = f"table_name = {_sql_str(table_name)}"
    if encoded_keys is not None:
        key_list = sorted(set(encoded_keys))
        if not key_list:
            return
        where += f"\n  AND partition_key IN ({', '.join(_sql_str(k) for k in key_list)})"
    _run(cur, f"DELETE FROM {cfg.build_state_table}\nWHERE {where}")


def _read_build_state_rows(
    cur: Any,
    cfg: runner.SilverSourceConfig,
    table_name: str,
    *,
    n_cols: int = 2,
) -> Tuple[Dict[Tuple[str, ...], runner.Signal], Dict[Tuple[str, ...], str]]:
    rows = _run(
        cur,
        "SELECT partition_key, signal_hash, signal_rows, sql_sha\n"
        f"FROM {cfg.build_state_table}\n"
        f"WHERE table_name = {_sql_str(table_name)}",
    )
    state: Dict[Tuple[str, ...], runner.Signal] = {}
    shas_by_key: Dict[Tuple[str, ...], str] = {}
    for raw_key, sig_hash, sig_rows, sha in rows:
        key = runner.decode_partition_key(raw_key, n_cols)
        state[key] = (str(sig_hash), int(sig_rows))
        shas_by_key[key] = str(sha)
    return state, shas_by_key


def _group_partition_counts(
    cur: Any,
    relation: str,
    partition_columns: Sequence[str],
    where: Optional[str] = None,
) -> Tuple[Dict[Tuple[str, ...], int], bool]:
    cols_sql = ", ".join(partition_columns)
    where_sql = f"\nWHERE {where}" if where else ""
    rows = _run(
        cur,
        f"SELECT {cols_sql}, COUNT(*)\nFROM {relation}{where_sql}\nGROUP BY {cols_sql}",
    )
    n_cols = len(partition_columns)
    counts: Dict[Tuple[str, ...], int] = {}
    has_invalid = False
    for row in rows:
        raw_key = row[:n_cols]
        cnt = int(row[n_cols] or 0)
        if any(v is None or str(v) == "" for v in raw_key):
            if cnt > 0:
                has_invalid = True
            continue
        k = tuple(str(v) for v in raw_key)
        counts[k] = counts.get(k, 0) + cnt
    return counts, has_invalid


def _output_matches_table(
    cur: Any,
    cfg: runner.SilverSourceConfig,
    spec: runner.SilverTableSpec,
    empty_select: str,
) -> bool:
    catalog, schema_name = cfg.schema.split(".")
    probe_name = f"{spec.table_name}_schema_probe"
    probe_rel = f"{cfg.schema}.{probe_name}"
    _run(cur, f"DROP TABLE IF EXISTS {probe_rel}")
    succeeded = False
    try:
        _run(
            cur,
            f"CREATE TABLE {probe_rel}\n"
            "WITH (format = 'PARQUET')\n"
            f"AS\n{empty_select}\nWITH NO DATA",
        )
        col_sql = (
            "SELECT column_name, data_type\n"
            f"FROM {catalog}.information_schema.columns\n"
            f"WHERE table_schema = {_sql_str(schema_name)}\n"
            "  AND table_name = {tbl}\n"
            "ORDER BY ordinal_position"
        )
        expected_rows = _run(cur, col_sql.format(tbl=_sql_str(probe_name)))
        actual_rows = _run(cur, col_sql.format(tbl=_sql_str(spec.table_name)))
        succeeded = True
    finally:
        _drop_stage_best_effort(cur, probe_rel, ignore_all=not succeeded)
    if (
        not expected_rows
        or not actual_rows
        or len(expected_rows[0]) < 2
        or len(actual_rows[0]) < 2
    ):
        return True
    expected = [(str(r[0]), re.sub(r"\bvarchar\(\d+\)", "varchar", str(r[1]))) for r in expected_rows]
    actual = [(str(r[0]), re.sub(r"\bvarchar\(\d+\)", "varchar", str(r[1]))) for r in actual_rows]
    return actual == expected


def _canonical_signal_hash(payload: Any) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


# ---------------------------------------------------------------------------
# Parameter validation & fail-closed Trino cursor
# ---------------------------------------------------------------------------


def normalize_leagues(raw: Any) -> Tuple[str, ...]:
    """Validate and deduplicate optional ``leagues`` DagRun parameter."""
    if raw is None or raw == []:
        return ()
    if isinstance(raw, (str, bytes)) or not isinstance(raw, Sequence):
        raise ValueError(f"leagues must be a list/tuple of non-empty strings, got {raw!r}")
    seen: set[str] = set()
    normalized: List[str] = []
    for item in raw:
        if not isinstance(item, str):
            raise ValueError(f"leagues entries must be strings, got {item!r}")
        league = item.strip()
        if (
            not league
            or len(league) > 96
            or any(ord(ch) < 32 or ord(ch) == 127 for ch in league)
            or ";" in league
            or "--" in league
            or "/*" in league
            or "*/" in league
            or "'" in league
        ):
            raise ValueError(f"Invalid league label {item!r}")
        if league not in seen:
            seen.add(league)
            normalized.append(league)
    return tuple(sorted(normalized))


def normalize_seasons(raw: Any) -> Tuple[str, ...]:
    """Validate and deduplicate optional ``seasons`` DagRun parameter."""
    if raw is None or raw == []:
        return ()
    if isinstance(raw, (str, bytes)) or not isinstance(raw, Sequence):
        raise ValueError(f"seasons must be a list/tuple of non-empty strings, got {raw!r}")
    seen: set[str] = set()
    normalized: List[str] = []
    for item in raw:
        if not isinstance(item, str):
            raise ValueError(f"seasons entries must be strings, got {item!r}")
        season = item.strip()
        if not season or not _SEASON_RE.fullmatch(season):
            raise ValueError(
                f"Invalid season {item!r}; expected [A-Za-z0-9._/-]{{1,32}}"
            )
        if season not in seen:
            seen.add(season)
            normalized.append(season)
    return tuple(sorted(normalized))


def normalize_batch_size(raw: Any) -> int:
    """Validate ``max_partitions_per_batch`` (1..MAX_PARTITIONS_PER_BATCH_CAP)."""
    if raw is None:
        return DEFAULT_MAX_PARTITIONS_PER_BATCH
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ValueError(f"max_partitions_per_batch must be an integer, got {raw!r}")
    if not (1 <= raw <= MAX_PARTITIONS_PER_BATCH_CAP):
        raise ValueError(
            f"max_partitions_per_batch must be in 1..{MAX_PARTITIONS_PER_BATCH_CAP}, got {raw}"
        )
    return raw


def normalize_bool_param(raw: Any, name: str) -> bool:
    if raw is None:
        return False
    if not isinstance(raw, bool):
        raise ValueError(f"{name} must be a boolean, got {raw!r}")
    return raw


def _resolve_sql_dir() -> Path:
    repo_dir = REPO_ROOT / "dags" / "sql" / "silver"
    if repo_dir.is_dir():
        return repo_dir
    airflow_dir = Path("/opt/airflow/dags/sql/silver")
    if airflow_dir.is_dir():
        return airflow_dir
    return repo_dir


def _build_source_config(
    max_batch: int = DEFAULT_MAX_PARTITIONS_PER_BATCH,
) -> runner.SilverSourceConfig:
    return runner.SilverSourceConfig(
        source=WHOSCORED_SOURCE,
        sql_dir=_resolve_sql_dir(),
        schema=SILVER_SCHEMA_FQN,
        build_state_table=BUILD_STATE_TABLE,
        max_partitions_per_batch=max_batch,
        min_completeness_ratio=MIN_COMPLETENESS_RATIO,
        stage_before_delete=True,
    )


@contextmanager
def whoscored_trino_cursor(
    *,
    catalog: str = SILVER_CATALOG,
    session_properties: Optional[Mapping[str, str]] = None,
    probe_ttl_seconds: float = 15.0,
    max_foreign_running: int = 5,
    allowed_window_utc: Optional[Tuple[Any, Any]] = None,
    now: Optional[Callable[[], datetime]] = None,
    verify_principal: bool = True,
) -> Iterator[Any]:
    """Open an admitted ``src_whoscored`` Trino cursor via ``silver_core_runner``."""
    with runner.silver_trino_cursor(
        WHOSCORED_SOURCE,
        catalog=catalog,
        session_properties=session_properties,
        probe_ttl_seconds=probe_ttl_seconds,
        max_foreign_running=max_foreign_running,
        allowed_window_utc=allowed_window_utc,
        now=now,
    ) as cur:
        if verify_principal:
            rows = _run(cur, "SELECT current_user")
            principal = str(rows[0][0]).strip() if rows and rows[0] else ""
            if principal != WHOSCORED_TRINO_USER:
                raise RuntimeError(
                    f"Trino principal mismatch: expected {WHOSCORED_TRINO_USER!r}, "
                    f"got {principal!r}"
                )
        yield cur


def _ensure_schemas(cur: Any) -> None:
    _run(cur, f"CREATE SCHEMA IF NOT EXISTS {SILVER_CATALOG}.{SILVER_SCHEMA}")
    _run(cur, f"CREATE SCHEMA IF NOT EXISTS {SILVER_CATALOG}.{OPS_SCHEMA}")


def _dag_run_id_from_context(context: Mapping[str, Any]) -> str:
    dag_run = context.get("dag_run")
    if dag_run is not None and getattr(dag_run, "run_id", None):
        return str(dag_run.run_id)
    if context.get("run_id"):
        return str(context["run_id"])
    return f"manual__{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"


def _resolve_params(
    context: Mapping[str, Any],
) -> Tuple[Tuple[str, ...], Tuple[str, ...], int, bool, bool, bool]:
    params = context.get("params") or {}
    leagues = normalize_leagues(params.get("leagues"))
    seasons = normalize_seasons(params.get("seasons"))
    max_batch = normalize_batch_size(params.get("max_partitions_per_batch"))
    force_rebuild = normalize_bool_param(params.get("force_rebuild"), "force_rebuild")
    allow_shrink = normalize_bool_param(params.get("allow_shrink"), "allow_shrink")
    use_game_id_buckets = normalize_bool_param(
        params.get("use_game_id_buckets"), "use_game_id_buckets"
    )
    return leagues, seasons, max_batch, force_rebuild, allow_shrink, use_game_id_buckets


def _scope_sql_predicate(
    *,
    leagues: Sequence[str] = (),
    seasons: Sequence[str] = (),
    alias: str = "",
) -> str:
    prefix = f"{alias}." if alias else ""
    clauses: List[str] = []
    if leagues:
        clauses.append(f"{prefix}league IN ({_sql_in(leagues)})")
    if seasons:
        clauses.append(f"{prefix}season IN ({_sql_in(seasons)})")
    return " AND ".join(clauses)


def _key_matches_scope(
    key: Tuple[str, str],
    leagues: Sequence[str],
    seasons: Sequence[str],
) -> bool:
    if leagues and key[0] not in leagues:
        return False
    if seasons and key[1] not in seasons:
        return False
    return True


# ---------------------------------------------------------------------------
# Compact per-run ws2 latest-batch slice & SQL rendering
# ---------------------------------------------------------------------------


def build_ws2_latest_slice_sql(
    run_id: str,
    *,
    slice_table: str = WS2_LATEST_SLICE_TABLE,
) -> str:
    """Materialize the compact latest-success ``ws2`` manifest slice once per run."""
    _validate_qualified_table(slice_table, "ws2_slice_table")
    return (
        f"CREATE OR REPLACE TABLE {slice_table}\n"
        "WITH (format = 'PARQUET')\n"
        "AS\n"
        "SELECT\n"
        "    league,\n"
        "    season,\n"
        "    game_id,\n"
        "    batch_id,\n"
        "    state,\n"
        "    raw_uri,\n"
        "    is_opta,\n"
        "    is_final,\n"
        "    dataset_statuses_json,\n"
        "    entity_counts_json,\n"
        "    parser_version,\n"
        "    payload_sha256,\n"
        "    completed_at,\n"
        "    fetched_at,\n"
        "    _ingested_at,\n"
        "    _batch_id,\n"
        f"    {_sql_str(run_id)} AS slice_run_id,\n"
        "    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6) WITH TIME ZONE) AS sliced_at,\n"
        "    TRUE AS is_full_slice\n"
        "FROM (\n"
        "    SELECT\n"
        "        m.*,\n"
        "        ROW_NUMBER() OVER (\n"
        "            PARTITION BY league, season, game_id\n"
        "            ORDER BY\n"
        "                COALESCE(completed_at, fetched_at, _ingested_at) DESC NULLS LAST,\n"
        "                batch_id DESC NULLS LAST,\n"
        "                _batch_id DESC NULLS LAST\n"
        "        ) AS _manifest_rank\n"
        f"    FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.whoscored_match_ingest_manifest m\n"
        "    WHERE state = 'success'\n"
        "      AND batch_id LIKE 'ws2-%'\n"
        "      AND raw_uri IS NOT NULL\n"
        "      AND league IS NOT NULL AND league <> ''\n"
        "      AND season IS NOT NULL AND season <> ''\n"
        "      AND game_id IS NOT NULL\n"
        ") ranked\n"
        "WHERE _manifest_rank = 1"
    )


def prepare_ws2_batch_slice(**context: Any) -> Dict[str, Any]:
    """Airflow task: build the compact ``ws2`` latest-batch slice once per DagRun."""
    run_id = _dag_run_id_from_context(context)
    with whoscored_trino_cursor() as cur:
        _ensure_schemas(cur)
        _create_or_replace_table(cur, WS2_LATEST_SLICE_TABLE, build_ws2_latest_slice_sql(run_id))
        rows = _run(
            cur,
            "SELECT COUNT(*), COUNT(DISTINCT ROW(league, season)) "
            f"FROM {WS2_LATEST_SLICE_TABLE}",
        ) or [(0, 0)]
        game_count = int(rows[0][0] or 0)
        partition_count = int(rows[0][1] or 0)
    logger.info(
        "WhoScored Silver ws2 slice prepared: run_id=%s games=%d partitions=%d",
        run_id,
        game_count,
        partition_count,
    )
    return {
        "slice_table": WS2_LATEST_SLICE_TABLE,
        "run_id": run_id,
        "game_count": game_count,
        "partition_count": partition_count,
    }


def _ensure_ws2_slice_for_run(
    cur: Any,
    run_id: str,
    *,
    slice_table: str = WS2_LATEST_SLICE_TABLE,
) -> None:
    """Reuse this DagRun's ``ws2`` slice if already built; materialize on standalone retry."""
    _validate_qualified_table(slice_table, "ws2_slice_table")
    catalog, schema_name, table_name = slice_table.split(".")
    if _table_exists(cur, f"{catalog}.{schema_name}", table_name):
        rows = _run(
            cur,
            f"SELECT COUNT(*) FROM {slice_table} WHERE slice_run_id = {_sql_str(run_id)}",
        ) or [(0,)]
        if int(rows[0][0] or 0) > 0:
            return
    logger.info(
        "WhoScored Silver ws2 slice missing or stale for run_id=%s; materializing now",
        run_id,
    )
    _create_or_replace_table(cur, slice_table, build_ws2_latest_slice_sql(run_id, slice_table=slice_table))


def game_id_bucket_predicate(
    bucket: int,
    num_buckets: int = PLAN_B_GAME_ID_BUCKETS,
    *,
    col: str = "game_id",
) -> str:
    """Negative-safe disjoint ``MOD(game_id, N)`` predicate for Trino and DuckDB."""
    if isinstance(bucket, bool) or not isinstance(bucket, int):
        raise ValueError(f"bucket must be an integer, got {bucket!r}")
    if isinstance(num_buckets, bool) or not isinstance(num_buckets, int) or num_buckets < 2:
        raise ValueError(f"num_buckets must be an integer >= 2, got {num_buckets!r}")
    if not (0 <= bucket < num_buckets):
        raise ValueError(f"bucket must be in 0..{num_buckets - 1}, got {bucket}")
    _validate_identifier(col, "bucket_column")
    return f"MOD(MOD({col}, {num_buckets}) + {num_buckets}, {num_buckets}) = {bucket}"


def _ws2_joined_subquery(physical_table: str, slice_table: str) -> str:
    _validate_identifier(physical_table, "bronze_table")
    _validate_qualified_table(slice_table, "ws2_slice_table")
    return (
        "(\n"
        "        SELECT d.*\n"
        f"        FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.{physical_table} d\n"
        f"        INNER JOIN {slice_table} ws2_m\n"
        "          ON ws2_m.league = d.league\n"
        "         AND ws2_m.season = d.season\n"
        "         AND ws2_m.game_id = CAST(d.game_id AS BIGINT)\n"
        "         AND ws2_m.batch_id = d._game_batch_id\n"
        "        WHERE d._game_batch_id IS NOT NULL\n"
        "    ) ws2_src"
    )


def rewrite_ws2_sql_to_slice(
    sql: str,
    *,
    ws2_slice_table: str = WS2_LATEST_SLICE_TABLE,
) -> str:
    """Rewrite ``ws2`` ``*_current`` and manifest refs to the compact run slice."""
    _validate_qualified_table(ws2_slice_table, "ws2_slice_table")
    rewritten = sql
    for current_view, physical_table in WS2_CURRENT_TO_PHYSICAL.items():
        pattern = re.compile(
            rf"\bFROM\s+{re.escape(SILVER_CATALOG)}\.{re.escape(BRONZE_SCHEMA)}\.{re.escape(current_view)}\b",
            re.IGNORECASE,
        )
        if pattern.search(rewritten):
            rewritten = pattern.sub(
                f"FROM {_ws2_joined_subquery(physical_table, ws2_slice_table)}",
                rewritten,
            )
    manifest_pattern = re.compile(
        rf"\bFROM\s+{re.escape(SILVER_CATALOG)}\.{re.escape(BRONZE_SCHEMA)}\.whoscored_match_ingest_manifest\b",
        re.IGNORECASE,
    )
    if manifest_pattern.search(rewritten):
        rewritten = manifest_pattern.sub(f"FROM {ws2_slice_table}", rewritten)
    return rewritten


def render_whoscored_silver_sql(
    spec: runner.SilverTableSpec,
    *,
    sql_dir: Optional[Path] = None,
    partition_scope: str = "TRUE",
    ws2_slice_table: Optional[str] = WS2_LATEST_SLICE_TABLE,
    game_bucket: Optional[int] = None,
    num_buckets: int = PLAN_B_GAME_ID_BUCKETS,
    **_: Any,
) -> str:
    """Render one C2 ``.sql.j2`` template or C3 ``.sql`` file, optionally on ``ws2`` slice/bucket."""
    import jinja2

    path = (sql_dir or _resolve_sql_dir()) / spec.sql_file
    if not path.is_file():
        raise FileNotFoundError(f"WhoScored Silver SQL file not found: {path}")
    raw = path.read_text(encoding="utf-8")
    if spec.partition_columns:
        effective_scope = partition_scope
        if game_bucket is not None:
            bpred = game_id_bucket_predicate(game_bucket, num_buckets)
            effective_scope = f"({partition_scope}) AND {bpred}"
        env = jinja2.Environment(undefined=jinja2.StrictUndefined)
        rendered = env.from_string(raw).render(partition_scope=effective_scope).strip()
    else:
        if game_bucket is not None:
            raise ValueError(f"{spec.table_name}: game_bucket is only valid for partitioned tables")
        if "{{" in raw or "}}" in raw:
            raise ValueError(f"{spec.table_name}: unexpected Jinja marker in unpartitioned SQL")
        rendered = raw.strip()
    if rendered.endswith(";"):
        rendered = rendered[:-1].rstrip()
    if not rendered:
        raise ValueError(f"Rendered SQL is empty for {spec.table_name}")
    if ws2_slice_table is not None:
        rendered = rewrite_ws2_sql_to_slice(rendered, ws2_slice_table=ws2_slice_table)
    return rendered


# ---------------------------------------------------------------------------
# Dirty signals & incomplete-manifest detection
# ---------------------------------------------------------------------------


def _entity_count_extract_expr(dataset_key: str, *, table_key: Optional[str] = None) -> str:
    if table_key:
        return (
            "COALESCE("
            f"TRY_CAST(json_extract_scalar(TRY(json_parse(entity_counts_json)), '$.{dataset_key}') AS BIGINT), "
            f"TRY_CAST(json_extract_scalar(TRY(json_parse(entity_counts_json)), '$.{table_key}') AS BIGINT), "
            "0)"
        )
    return (
        "COALESCE("
        f"TRY_CAST(json_extract_scalar(TRY(json_parse(entity_counts_json)), '$.{dataset_key}') AS BIGINT), "
        "0)"
    )


def build_ws2_slice_signal_sql(
    table_meta: WhoScoredSilverTable,
    *,
    ws2_slice_table: str = WS2_LATEST_SLICE_TABLE,
) -> str:
    """Aggregate per-``(league, season)`` dirty signals with ``ws2`` batch hash from slice."""
    _validate_qualified_table(ws2_slice_table, "ws2_slice_table")
    ds_key = WS2_DATASET_KEYS[table_meta.table_name]
    if table_meta.table_name == "whoscored_matches":
        expected_expr = "COUNT(*)"
    else:
        expected_expr = f"SUM({_entity_count_extract_expr(ds_key, table_key=f'whoscored_{ds_key}')})"
    return (
        "SELECT\n"
        "    league,\n"
        "    season,\n"
        "    COUNT(*) AS game_count,\n"
        f"    {expected_expr} AS expected_rows,\n"
        "    COUNT(DISTINCT batch_id) AS batch_count,\n"
        "    CAST(MAX(COALESCE(completed_at, fetched_at, _ingested_at)) AS VARCHAR) AS max_ts,\n"
        "    CAST(MAX(batch_id) AS VARCHAR) AS max_batch_id,\n"
        "    COALESCE(LOWER(TO_HEX(CHECKSUM(CONCAT_WS(\n"
        "        CHR(31),\n"
        "        COALESCE(CAST(game_id AS VARCHAR), '<NULL>'),\n"
        "        COALESCE(batch_id, '<NULL>'),\n"
        "        COALESCE(payload_sha256, '<NULL>'),\n"
        "        COALESCE(parser_version, '<NULL>'),\n"
        "        COALESCE(CAST(is_opta AS VARCHAR), '<NULL>'),\n"
        "        COALESCE(CAST(is_final AS VARCHAR), '<NULL>'),\n"
        "        COALESCE(dataset_statuses_json, '<NULL>')\n"
        "    )))), '') AS ws2_batches_hash,\n"
        "    MIN(CASE WHEN is_full_slice THEN 1 ELSE 0 END) AS all_full_slice\n"
        f"FROM {ws2_slice_table}\n"
        "WHERE league IS NOT NULL AND league <> ''\n"
        "  AND season IS NOT NULL AND season <> ''\n"
        "GROUP BY league, season"
    )


def build_wss2_scope_signal_sql(bronze_table: str) -> str:
    """Aggregate per-``(league, season)`` dirty signals from ``scope_ingest_latest_success``."""
    _validate_identifier(bronze_table, "bronze_table")
    table_key = bronze_table.removesuffix("_current")
    expected_expr = f"SUM({_entity_count_extract_expr(table_key)})"
    return (
        "SELECT\n"
        "    league,\n"
        "    season,\n"
        "    COUNT(*) AS scope_rows,\n"
        f"    {expected_expr} AS expected_rows,\n"
        "    COUNT(DISTINCT batch_id) AS batch_count,\n"
        "    CAST(MAX(COALESCE(completed_at, _ingested_at)) AS VARCHAR) AS max_ts,\n"
        "    CAST(MAX(batch_id) AS VARCHAR) AS max_batch_id,\n"
        "    COALESCE(LOWER(TO_HEX(CHECKSUM(CONCAT_WS(\n"
        "        CHR(31),\n"
        "        COALESCE(entity_group, '<NULL>'),\n"
        "        COALESCE(batch_id, '<NULL>'),\n"
        "        COALESCE(payload_sha256, '<NULL>'),\n"
        "        COALESCE(parser_version, '<NULL>'),\n"
        "        COALESCE(entity_counts_json, '<NULL>')\n"
        "    )))), '') AS scope_batches_hash\n"
        f"FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.whoscored_scope_ingest_latest_success\n"
        "WHERE state = 'success'\n"
        "  AND batch_id IS NOT NULL\n"
        "  AND league IS NOT NULL AND league <> ''\n"
        "  AND season IS NOT NULL AND season <> ''\n"
        f"  AND json_extract_scalar(TRY(json_parse(entity_counts_json)), '$.{table_key}') IS NOT NULL\n"
        "GROUP BY league, season"
    )


def build_wsp2_preview_signal_sql(table_meta: WhoScoredSilverTable) -> str:
    """Aggregate per-``(league, season)`` dirty signals from ``preview_ingest_latest_success``."""
    ds_key = WSP2_DATASET_KEYS[table_meta.table_name]
    expected_expr = f"SUM({_entity_count_extract_expr(ds_key, table_key=f'whoscored_{ds_key}')})"
    return (
        "SELECT\n"
        "    league,\n"
        "    season,\n"
        "    COUNT(*) AS preview_games,\n"
        f"    {expected_expr} AS expected_rows,\n"
        "    COUNT(DISTINCT batch_id) AS batch_count,\n"
        "    CAST(MAX(COALESCE(completed_at, fetched_at, _ingested_at)) AS VARCHAR) AS max_ts,\n"
        "    CAST(MAX(batch_id) AS VARCHAR) AS max_batch_id,\n"
        "    COALESCE(LOWER(TO_HEX(CHECKSUM(CONCAT_WS(\n"
        "        CHR(31),\n"
        "        COALESCE(CAST(game_id AS VARCHAR), '<NULL>'),\n"
        "        COALESCE(batch_id, '<NULL>'),\n"
        "        COALESCE(payload_sha256, '<NULL>'),\n"
        "        COALESCE(parser_version, '<NULL>'),\n"
        "        COALESCE(dataset_statuses_json, '<NULL>')\n"
        "    )))), '') AS wsp2_batches_hash\n"
        f"FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.whoscored_preview_ingest_latest_success\n"
        "WHERE state = 'success'\n"
        "  AND batch_id LIKE 'wsp2-%'\n"
        "  AND raw_uri IS NOT NULL\n"
        "  AND league IS NOT NULL AND league <> ''\n"
        "  AND season IS NOT NULL AND season <> ''\n"
        "GROUP BY league, season"
    )


def build_unpartitioned_signal_sql(table_meta: WhoScoredSilverTable) -> str:
    """Aggregate whole-table v2-only Bronze watermark for a Group B table."""
    bronze_table = table_meta.bronze_sources[0]
    _validate_identifier(bronze_table, "bronze_table")
    if table_meta.generation == "wsc2":
        batch_col = "_catalog_batch_id"
        extra_cond = "WHERE _catalog_batch_id IS NOT NULL"
        extra_agg = ""
    elif table_meta.generation == "wspr2":
        batch_col = "_profile_batch_id"
        if table_meta.table_name == "whoscored_player_profiles":
            extra_cond = "WHERE _profile_batch_id IS NOT NULL AND COALESCE(fetched_at, _ingested_at) IS NOT NULL"
            extra_agg = ",\n    CAST(MAX(fetched_at) AS VARCHAR) AS max_fetched_at"
        else:
            extra_cond = "WHERE _profile_batch_id IS NOT NULL AND _ingested_at IS NOT NULL"
            extra_agg = ""
    elif table_meta.generation == "dict":
        batch_col = "_batch_id"
        extra_cond = "WHERE event_type_code IS NOT NULL"
        extra_agg = ",\n    CAST(MAX(dictionary_sha256) AS VARCHAR) AS max_sha"
    elif table_meta.generation == "wss2":
        batch_col = "_scope_batch_id"
        extra_cond = (
            "WHERE _scope_batch_id IS NOT NULL\n"
            "  AND league IS NOT NULL AND league <> ''\n"
            "  AND season IS NOT NULL AND season <> ''\n"
            "  AND _ingested_at IS NOT NULL"
        )
        extra_agg = ""
    else:  # pragma: no cover
        raise ValueError(f"Unsupported unpartitioned generation: {table_meta.generation!r}")
    return (
        "SELECT\n"
        "    COUNT(*) AS row_count,\n"
        "    CAST(MAX(_ingested_at) AS VARCHAR) AS max_ingested_at,\n"
        f"    CAST(MAX({batch_col}) AS VARCHAR) AS max_batch_id,\n"
        f"    COUNT(DISTINCT {batch_col}) AS batch_count{extra_agg}\n"
        f"FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.{bronze_table}\n"
        f"{extra_cond}"
    )


def fetch_partitioned_signals(
    cur: Any,
    table_meta: WhoScoredSilverTable,
    *,
    ws2_slice_table: str = WS2_LATEST_SLICE_TABLE,
) -> PartitionedSignalBundle:
    """Fetch full-history per-``(league, season)`` signals and manifest completeness."""
    primary_map: Dict[Tuple[str, str], List[Any]] = {}
    manifest_complete = True
    incomplete_reasons: List[str] = []

    if table_meta.generation == "ws2":
        rows = _run(cur, build_ws2_slice_signal_sql(table_meta, ws2_slice_table=ws2_slice_table))
        if not rows:
            manifest_complete = False
            incomplete_reasons.append("empty ws2 latest-batch slice signal")
        for row in rows:
            league, season, game_cnt, exp_rows, batch_cnt, max_ts, max_batch, bhash, full_flag = row
            if league is None or season is None or str(league) == "" or str(season) == "":
                continue
            if int(full_flag or 0) != 1:
                manifest_complete = False
                incomplete_reasons.append("ws2 slice contains non-full manifest flag")
            primary_map[(str(league), str(season))] = [
                int(game_cnt or 0),
                int(exp_rows or 0),
                int(batch_cnt or 0),
                str(max_ts or ""),
                str(max_batch or ""),
                str(bhash or ""),
            ]
        secondary_schedule: Dict[Tuple[str, str], List[Any]] = {}
        if table_meta.table_name == "whoscored_matches":
            sc_rows = _run(cur, build_wss2_scope_signal_sql("whoscored_schedule_current"))
            if primary_map and not sc_rows:
                manifest_complete = False
                incomplete_reasons.append("missing schedule scope manifest signal")
            for row in sc_rows:
                league, season, scope_rows, exp_rows, batch_cnt, max_ts, max_batch, shash = row
                if league is None or season is None or str(league) == "" or str(season) == "":
                    continue
                secondary_schedule[(str(league), str(season))] = [
                    int(scope_rows or 0),
                    int(exp_rows or 0),
                    int(batch_cnt or 0),
                    str(max_ts or ""),
                    str(max_batch or ""),
                    str(shash or ""),
                ]
        signals: Dict[Tuple[str, ...], runner.Signal] = {}
        for key in sorted(primary_map):
            payload: Dict[str, Any] = {"ws2": primary_map[key]}
            if table_meta.table_name == "whoscored_matches":
                payload["schedule_scope"] = secondary_schedule.get(key, [0, 0, 0, "", "", ""])
            sig_hash = _canonical_signal_hash(payload)
            signals[key] = (sig_hash, int(primary_map[key][1]))
        return PartitionedSignalBundle(
            signals=signals,
            manifest_complete=manifest_complete,
            incomplete_reason="; ".join(dict.fromkeys(incomplete_reasons)) or None,
        )

    if table_meta.generation == "wss2":
        rows = _run(cur, build_wss2_scope_signal_sql(table_meta.bronze_sources[0]))
        if not rows:
            manifest_complete = False
            incomplete_reasons.append(f"empty wss2 scope manifest signal for {table_meta.table_name}")
        for row in rows:
            league, season, scope_rows, exp_rows, batch_cnt, max_ts, max_batch, shash = row
            if league is None or season is None or str(league) == "" or str(season) == "":
                continue
            primary_map[(str(league), str(season))] = [
                int(scope_rows or 0),
                int(exp_rows or 0),
                int(batch_cnt or 0),
                str(max_ts or ""),
                str(max_batch or ""),
                str(shash or ""),
            ]
        signals = {
            key: (_canonical_signal_hash({"wss2": primary_map[key]}), int(primary_map[key][1]))
            for key in sorted(primary_map)
        }
        return PartitionedSignalBundle(
            signals=signals,
            manifest_complete=manifest_complete,
            incomplete_reason="; ".join(incomplete_reasons) or None,
        )

    if table_meta.generation == "wsp2":
        rows = _run(cur, build_wsp2_preview_signal_sql(table_meta))
        if not rows:
            manifest_complete = False
            incomplete_reasons.append(f"empty wsp2 preview manifest signal for {table_meta.table_name}")
        for row in rows:
            league, season, p_games, exp_rows, batch_cnt, max_ts, max_batch, phash = row
            if league is None or season is None or str(league) == "" or str(season) == "":
                continue
            primary_map[(str(league), str(season))] = [
                int(p_games or 0),
                int(exp_rows or 0),
                int(batch_cnt or 0),
                str(max_ts or ""),
                str(max_batch or ""),
                str(phash or ""),
            ]
        signals = {
            key: (_canonical_signal_hash({"wsp2": primary_map[key]}), int(primary_map[key][1]))
            for key in sorted(primary_map)
        }
        return PartitionedSignalBundle(
            signals=signals,
            manifest_complete=manifest_complete,
            incomplete_reason="; ".join(incomplete_reasons) or None,
        )

    raise ValueError(f"Unsupported partitioned generation: {table_meta.generation!r}")


def fetch_unpartitioned_signal(
    cur: Any,
    table_meta: WhoScoredSilverTable,
) -> runner.Signal:
    rows = _run(cur, build_unpartitioned_signal_sql(table_meta))
    if not rows:
        return (_canonical_signal_hash([0, "", "", 0]), 0)
    parts = list(rows[0])
    count_int = int(parts[0] or 0)
    payload = [count_int, *(str(p or "") if idx != 3 else int(p or 0) for idx, p in enumerate(parts[1:], 1))]
    return (_canonical_signal_hash(payload), count_int)


# ---------------------------------------------------------------------------
# Local partitioned builder: stage_before_delete + state invalidation before
# DELETE + no auto-drop on incomplete manifest + Plan B MOD(game_id, 4)
# ---------------------------------------------------------------------------


def _stage_single_partition_bucketed(
    cur: Any,
    spec: runner.SilverTableSpec,
    *,
    stage_rel: str,
    render_sql: Callable[..., str],
    partition_key: Tuple[str, str],
    where: str,
    bronze_where: str,
    num_buckets: int = PLAN_B_GAME_ID_BUCKETS,
    log: Callable[[str], Any] = logger.info,
) -> None:
    """Plan B: stage one heavy ``(league, season)`` partition in ``MOD(game_id, N)`` buckets."""
    _run(cur, f"DROP TABLE IF EXISTS {stage_rel}")
    empty_select = runner.wrap_select(
        render_sql(spec, partition_scope="FALSE", partition_keys=()),
        "FALSE",
    )
    _run(
        cur,
        f"CREATE TABLE {stage_rel}\n"
        "WITH (format = 'PARQUET')\n"
        f"AS\n{empty_select}\nWITH NO DATA",
    )
    for bucket in range(num_buckets):
        bucket_select = runner.wrap_select(
            render_sql(
                spec,
                partition_scope=bronze_where,
                partition_keys=(partition_key,),
                game_bucket=bucket,
                num_buckets=num_buckets,
            ),
            where,
        )
        _run(cur, f"INSERT INTO {stage_rel}\n{bucket_select}")
        log(
            f"{spec.table_name}[{partition_key}]: Plan B MOD(game_id, {num_buckets}) "
            f"bucket {bucket + 1}/{num_buckets} staged"
        )


def _build_whoscored_partition_wave(
    cur: Any,
    cfg: runner.SilverSourceConfig,
    spec: runner.SilverTableSpec,
    *,
    render_sql: Callable[..., str],
    wave_keys: List[Tuple[str, str]],
    target_signals: Mapping[Tuple[str, str], runner.Signal],
    state: Dict[Tuple[str, str], runner.Signal],
    shas_by_key: Dict[Tuple[str, str], str],
    sql_sha: str,
    run_id: str,
    allow_shrink: bool = False,
    force_game_id_buckets: bool = False,
    plan_b_used: Optional[List[Tuple[str, str]]] = None,
    log: Callable[[str], Any] = logger.info,
) -> int:
    relation = f"{cfg.schema}.{spec.table_name}"
    stage_rel = f"{relation}_stage"
    where = runner.partitions_where(
        spec.partition_columns, wave_keys, column_types=spec.partition_types
    )
    bronze_where = runner.partitions_where(
        spec.bronze_partition_columns or spec.partition_columns,
        wave_keys,
        column_types=spec.partition_types,
    )
    plan_b_eligible = spec.table_name in PLAN_B_ELIGIBLE_TABLES

    # Pre-build cleanup must fail closed if admission is closed or Trino errors.
    _run(cur, f"DROP TABLE IF EXISTS {stage_rel}")
    try:
        if force_game_id_buckets and len(wave_keys) == 1 and plan_b_eligible:
            _stage_single_partition_bucketed(
                cur,
                spec,
                stage_rel=stage_rel,
                render_sql=render_sql,
                partition_key=wave_keys[0],
                where=where,
                bronze_where=bronze_where,
                log=log,
            )
            if plan_b_used is not None:
                plan_b_used.append(wave_keys[0])
        else:
            select = runner.wrap_select(
                render_sql(spec, partition_scope=bronze_where, partition_keys=tuple(wave_keys)),
                where,
            )
            _run(
                cur,
                f"CREATE TABLE {stage_rel}\nWITH (format = 'PARQUET')\nAS\n{select}",
            )
    except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
        _drop_stage_best_effort(cur, stage_rel, ignore_all=True)
        if not _is_memory_error(exc):
            raise
        if len(wave_keys) > 1:
            half = len(wave_keys) // 2
            log(f"{spec.table_name}: memory limit staging {len(wave_keys)} partitions, splitting in half")
            return (
                _build_whoscored_partition_wave(
                    cur,
                    cfg,
                    spec,
                    render_sql=render_sql,
                    wave_keys=wave_keys[:half],
                    target_signals=target_signals,
                    state=state,
                    shas_by_key=shas_by_key,
                    sql_sha=sql_sha,
                    run_id=run_id,
                    allow_shrink=allow_shrink,
                    force_game_id_buckets=force_game_id_buckets,
                    plan_b_used=plan_b_used,
                    log=log,
                )
                + _build_whoscored_partition_wave(
                    cur,
                    cfg,
                    spec,
                    render_sql=render_sql,
                    wave_keys=wave_keys[half:],
                    target_signals=target_signals,
                    state=state,
                    shas_by_key=shas_by_key,
                    sql_sha=sql_sha,
                    run_id=run_id,
                    allow_shrink=allow_shrink,
                    force_game_id_buckets=force_game_id_buckets,
                    plan_b_used=plan_b_used,
                    log=log,
                )
            )
        if plan_b_eligible and not force_game_id_buckets:
            log(
                f"{spec.table_name}[{wave_keys[0]}]: single-partition OOM during stage; "
                f"activating Plan B MOD(game_id, {PLAN_B_GAME_ID_BUCKETS})"
            )
            bucketed_succeeded = False
            try:
                _stage_single_partition_bucketed(
                    cur,
                    spec,
                    stage_rel=stage_rel,
                    render_sql=render_sql,
                    partition_key=wave_keys[0],
                    where=where,
                    bronze_where=bronze_where,
                    log=log,
                )
                bucketed_succeeded = True
                if plan_b_used is not None:
                    plan_b_used.append(wave_keys[0])
            except BaseException:
                _drop_stage_best_effort(cur, stage_rel, ignore_all=True)
                raise
            if not bucketed_succeeded:  # pragma: no cover
                raise
        else:
            raise

    succeeded = False
    try:
        stage_counts, has_invalid_stage = _group_partition_counts(
            cur, stage_rel, spec.partition_columns
        )
        if has_invalid_stage:
            raise RuntimeError(f"{spec.table_name}: stage leaked NULL or empty partition key")
        unexpected_keys = sorted(set(stage_counts) - set(wave_keys))
        if unexpected_keys:
            raise RuntimeError(
                f"{spec.table_name}: stage leaked out-of-scope partition(s): {unexpected_keys}"
            )

        live_counts, _ = _group_partition_counts(
            cur, relation, spec.partition_columns, where=where
        )
        for k in wave_keys:
            staged_cnt = stage_counts.get(k, 0)
            live_cnt = live_counts.get(k, 0)
            if not allow_shrink:
                if live_cnt > 0:
                    runner.assert_completeness(
                        staged_cnt,
                        live_cnt,
                        min_ratio=cfg.min_completeness_ratio,
                        label=f"{spec.table_name}[{k}]",
                    )
                elif target_signals[k][1] > 0 and staged_cnt == 0:
                    raise RuntimeError(
                        f"{spec.table_name}[{k}]: completeness guard refused empty stage "
                        "for partition with non-zero Bronze signal"
                    )

        def _apply_from_stage(apply_keys: List[Tuple[str, str]]) -> int:
            apply_where = runner.partitions_where(
                spec.partition_columns, apply_keys, column_types=spec.partition_types
            )
            # Invalidate build_state BEFORE DELETE so a crash between DELETE and
            # INSERT forces a guaranteed rebuild on the next run (even without force_rebuild).
            encoded_apply = [runner.encode_partition_key(k) for k in apply_keys]
            _delete_table_state(cur, cfg, spec.table_name, encoded_apply)
            for k in apply_keys:
                state.pop(k, None)
                shas_by_key.pop(k, None)

            try:
                _run(cur, f"DELETE FROM {relation}\nWHERE {apply_where}")
                _run(cur, f"INSERT INTO {relation}\nSELECT * FROM {stage_rel}\nWHERE {apply_where}")
            except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
                if len(apply_keys) == 1 or not _is_memory_error(exc):
                    raise
                half = len(apply_keys) // 2
                log(
                    f"{spec.table_name}: memory limit applying {len(apply_keys)} staged partitions, "
                    "splitting in half"
                )
                return _apply_from_stage(apply_keys[:half]) + _apply_from_stage(apply_keys[half:])

            batch_signals = {k: target_signals[k] for k in apply_keys}
            runner.write_build_state_batch(
                cur,
                cfg,
                spec.table_name,
                batch_signals,
                sql_sha,
                run_id,
                existing_keys=set(),
            )
            state.update(batch_signals)
            for k in apply_keys:
                shas_by_key[k] = sql_sha
            return len(apply_keys)

        rebuilt = _apply_from_stage(wave_keys)
        succeeded = True
        return rebuilt
    finally:
        _drop_stage_best_effort(cur, stage_rel, ignore_all=not succeeded)


def build_whoscored_partitioned_table(
    cur: Any,
    cfg: runner.SilverSourceConfig,
    spec: runner.SilverTableSpec,
    *,
    render_sql: Callable[..., str],
    signal_bundle: PartitionedSignalBundle,
    run_id: str,
    leagues: Sequence[str] = (),
    seasons: Sequence[str] = (),
    force_rebuild: bool = False,
    allow_shrink: bool = False,
    force_game_id_buckets: bool = False,
    log: Callable[[str], Any] = logger.info,
) -> Dict[str, Any]:
    """Build one partitioned WhoScored Silver table with local safety guarantees."""
    if len(spec.partition_columns) != 2:
        raise ValueError(f"{spec.table_name}: expected 2-column partitioned spec")
    normalized_targets: Dict[Tuple[str, str], runner.Signal] = {
        (str(k[0]), str(k[1])): (str(sig[0]), int(sig[1]))
        for k, sig in signal_bundle.signals.items()
    }
    runner.ensure_build_state_table(cur, cfg)
    sql_sha = runner.template_sha(cfg.sql_dir / spec.sql_file)
    relation = f"{cfg.schema}.{spec.table_name}"
    raw_state, raw_shas = _read_build_state_rows(cur, cfg, spec.table_name, n_cols=2)
    state: Dict[Tuple[str, str], runner.Signal] = {(k[0], k[1]): v for k, v in raw_state.items()}
    shas_by_key: Dict[Tuple[str, str], str] = {(k[0], k[1]): v for k, v in raw_shas.items()}
    shas = set(shas_by_key.values())

    has_scope_filter = bool(leagues or seasons)
    if has_scope_filter:
        scope_set = {
            k
            for k in (set(normalized_targets) | set(state))
            if _key_matches_scope(k, leagues, seasons)
        }
        if not scope_set:
            log(
                f"{spec.table_name}: no partitions match requested scope "
                f"leagues={list(leagues)} seasons={list(seasons)}"
            )
            return {
                "rebuilt_units": 0,
                "dropped_gone_partitions": 0,
                "skipped_gone_partitions": 0,
                "plan_b_partitions": [],
                "manifest_complete": signal_bundle.manifest_complete,
            }
    else:
        scope_set = None

    scoped_state = {k for k in state if scope_set is None or k in scope_set}
    scoped_targets = {k for k in normalized_targets if scope_set is None or k in scope_set}
    if scoped_state and not allow_shrink:
        if signal_bundle.manifest_complete:
            runner.assert_completeness(
                len(scoped_targets),
                len(scoped_state),
                min_ratio=cfg.min_completeness_ratio,
                label=spec.table_name,
            )
        elif not scoped_targets:
            raise RuntimeError(
                f"{spec.table_name}: incomplete manifest signal ({signal_bundle.incomplete_reason}); "
                "refusing update with 0 target partitions"
            )

    part_arr = ", ".join(_sql_str(c) for c in spec.partition_columns)
    empty_select = runner.wrap_select(
        render_sql(spec, partition_scope="FALSE", partition_keys=()),
        "FALSE",
    )
    table_exists = _table_exists(cur, cfg.schema, spec.table_name)
    if not table_exists:
        if state:
            _delete_table_state(cur, cfg, spec.table_name)
        state = {}
        shas_by_key = {}
        _run(
            cur,
            f"CREATE TABLE IF NOT EXISTS {relation}\n"
            f"WITH (format = 'PARQUET', partitioning = ARRAY[{part_arr}])\n"
            f"AS\n{empty_select}\nWITH NO DATA",
        )
    elif scope_set is not None:
        if not _output_matches_table(cur, cfg, spec, empty_select):
            raise RuntimeError(
                f"{spec.table_name}: schema drift detected during scoped build; "
                "run an unscoped build to replace table"
            )
    elif not state or (shas - {sql_sha}) or not _output_matches_table(cur, cfg, spec, empty_select):
        if not signal_bundle.manifest_complete:
            raise RuntimeError(
                f"{spec.table_name}: refusing full-table reset on template/schema drift "
                f"because manifest signal is incomplete ({signal_bundle.incomplete_reason})"
            )
        log(f"{spec.table_name}: template/schema changed, replacing table and rebuilding in full")
        if state:
            _delete_table_state(cur, cfg, spec.table_name)
        state = {}
        shas_by_key = {}
        _create_or_replace_table(
            cur,
            relation,
            f"CREATE OR REPLACE TABLE {relation}\n"
            f"WITH (format = 'PARQUET', partitioning = ARRAY[{part_arr}])\n"
            f"AS\n{empty_select}\nWITH NO DATA",
            log=log,
        )

    gone = sorted(
        k
        for k in state
        if (scope_set is None or k in scope_set) and k not in normalized_targets
    )
    dropped_gone = 0
    skipped_gone = 0
    rebuilt = 0
    if gone:
        if not signal_bundle.manifest_complete:
            skipped_gone = len(gone)
            log(
                f"{spec.table_name}: skipping auto-drop of {skipped_gone} vanished partition(s) "
                f"because manifest signal is incomplete ({signal_bundle.incomplete_reason})"
            )
        else:
            for start in range(0, len(gone), cfg.max_partitions_per_batch):
                wave_gone = gone[start : start + cfg.max_partitions_per_batch]
                log(f"{spec.table_name}: dropping {len(wave_gone)} vanished partition(s)")
                where = runner.partitions_where(
                    spec.partition_columns, wave_gone, column_types=spec.partition_types
                )
                _run(cur, f"DELETE FROM {relation}\nWHERE {where}")
                _delete_table_state(
                    cur,
                    cfg,
                    spec.table_name,
                    [runner.encode_partition_key(k) for k in wave_gone],
                )
                for k in wave_gone:
                    state.pop(k, None)
                    shas_by_key.pop(k, None)
                dropped_gone += len(wave_gone)
                rebuilt += len(wave_gone)

    changed = sorted(
        k
        for k, sig in normalized_targets.items()
        if (scope_set is None or k in scope_set)
        and (force_rebuild or state.get(k) != sig or shas_by_key.get(k) != sql_sha)
    )
    plan_b_used: List[Tuple[str, str]] = []
    for start in range(0, len(changed), cfg.max_partitions_per_batch):
        rebuilt += _build_whoscored_partition_wave(
            cur,
            cfg,
            spec,
            render_sql=render_sql,
            wave_keys=changed[start : start + cfg.max_partitions_per_batch],
            target_signals=normalized_targets,
            state=state,
            shas_by_key=shas_by_key,
            sql_sha=sql_sha,
            run_id=run_id,
            allow_shrink=allow_shrink,
            force_game_id_buckets=force_game_id_buckets,
            plan_b_used=plan_b_used,
            log=log,
        )
    return {
        "rebuilt_units": rebuilt,
        "dropped_gone_partitions": dropped_gone,
        "skipped_gone_partitions": skipped_gone,
        "plan_b_partitions": [f"{lg}/{sn}" for lg, sn in plan_b_used],
        "manifest_complete": signal_bundle.manifest_complete,
    }


# ---------------------------------------------------------------------------
# Transform task entrypoint
# ---------------------------------------------------------------------------


def run_whoscored_silver_transform(table_name: str, **context: Any) -> Dict[str, Any]:
    """Build one Charter §8 WhoScored Silver table."""
    if table_name not in WHOSCORED_SILVER_TABLES_BY_NAME:
        raise ValueError(f"Unknown WhoScored Silver table: {table_name!r}")
    table_meta = WHOSCORED_SILVER_TABLES_BY_NAME[table_name]
    leagues, seasons, max_batch, force_rebuild, allow_shrink, use_game_id_buckets = (
        _resolve_params(context)
    )
    run_id = _dag_run_id_from_context(context)
    effective_batch = min(max_batch, table_meta.max_batch_cap)
    cfg = _build_source_config(max_batch=effective_batch)
    render_fn = lambda spec, **kw: render_whoscored_silver_sql(  # noqa: E731
        spec,
        sql_dir=cfg.sql_dir,
        ws2_slice_table=WS2_LATEST_SLICE_TABLE,
        **kw,
    )

    with whoscored_trino_cursor() as cur:
        _ensure_schemas(cur)
        if table_meta.partition_columns:
            if table_meta.generation == "ws2":
                _ensure_ws2_slice_for_run(cur, run_id)
            signal_bundle = fetch_partitioned_signals(cur, table_meta)
            outcome = build_whoscored_partitioned_table(
                cur,
                cfg,
                table_meta.spec,
                render_sql=render_fn,
                signal_bundle=signal_bundle,
                run_id=run_id,
                leagues=leagues,
                seasons=seasons,
                force_rebuild=force_rebuild,
                allow_shrink=allow_shrink,
                force_game_id_buckets=use_game_id_buckets,
                log=logger.info,
            )
            rebuilt_units = int(outcome["rebuilt_units"])
            extra = {
                "dropped_gone_partitions": outcome["dropped_gone_partitions"],
                "skipped_gone_partitions": outcome["skipped_gone_partitions"],
                "plan_b_partitions": outcome["plan_b_partitions"],
                "manifest_complete": outcome["manifest_complete"],
            }
        else:
            current_signal = fetch_unpartitioned_signal(cur, table_meta)
            rebuilt_units = runner.build_unpartitioned_table(
                cur,
                cfg,
                table_meta.spec,
                render_sql=render_fn,
                current_signal=current_signal,
                run_id=run_id,
                force_rebuild=force_rebuild,
                log=logger.info,
            )
            extra = {}

    status = "rebuilt" if rebuilt_units > 0 else "skipped_unchanged"
    logger.info(
        "WhoScored Silver %s: status=%s rebuilt_units=%d batch_cap=%d leagues=%s seasons=%s %s",
        table_name,
        status,
        rebuilt_units,
        effective_batch,
        list(leagues),
        list(seasons),
        extra,
    )
    return {
        "table": f"{SILVER_SCHEMA_FQN}.{table_name}",
        "status": status,
        "rebuilt_units": rebuilt_units,
        "effective_batch_size": effective_batch,
        "leagues": list(leagues),
        "seasons": list(seasons),
        "run_id": run_id,
        **extra,
    }


# ---------------------------------------------------------------------------
# Per-partition Bronze-vs-Silver reconciliation & DQ audit counters
# ---------------------------------------------------------------------------


def _bronze_from_expr(
    bronze_table: str,
    *,
    as_of_utc: Optional[str] = None,
    ws2_slice_table: Optional[str] = None,
) -> str:
    _validate_identifier(bronze_table, "bronze_table")
    if as_of_utc is not None:
        return (
            f"{SILVER_CATALOG}.{BRONZE_SCHEMA}.{bronze_table}"
            f" FOR TIMESTAMP AS OF {_format_utc_timestamp_literal(as_of_utc, with_timezone=True)}"
        )
    if ws2_slice_table is not None and bronze_table in WS2_CURRENT_TO_PHYSICAL:
        return _ws2_joined_subquery(WS2_CURRENT_TO_PHYSICAL[bronze_table], ws2_slice_table)
    return f"{SILVER_CATALOG}.{BRONZE_SCHEMA}.{bronze_table}"


def build_bronze_reconciliation_sql(
    table_name: str,
    *,
    partition_keys: Sequence[Tuple[str, str]] = (),
    ws2_slice_table: Optional[str] = WS2_LATEST_SLICE_TABLE,
    game_bucket: Optional[int] = None,
    num_buckets: int = PLAN_B_GAME_ID_BUCKETS,
    max_ingested_at_utc: Optional[str] = None,
    as_of_utc: Optional[str] = None,
) -> str:
    """Build v2-only Bronze expected distinct-PK count SQL matching C2/C3 1:1.

    For Group A partitioned tables, ``partition_keys`` scopes the query so heavy
    tables are never scanned with a single global ``COUNT(DISTINCT ROW(...))``.
    """
    if table_name not in WHOSCORED_SILVER_TABLES_BY_NAME:
        raise ValueError(f"Unknown WhoScored Silver table: {table_name!r}")
    if as_of_utc is not None and max_ingested_at_utc is not None:
        raise ValueError("Cannot specify both as_of_utc and max_ingested_at_utc")
    meta = WHOSCORED_SILVER_TABLES_BY_NAME[table_name]
    if game_bucket is not None and not meta.partition_columns:
        raise ValueError(f"{table_name}: game_bucket only valid for partitioned tables")

    wm_cond = ""
    if max_ingested_at_utc is not None:
        wm_cond = f"_ingested_at <= {_format_utc_timestamp_literal(max_ingested_at_utc)}"

    def _p_where(extra_conds: Sequence[str] = ()) -> str:
        clauses: List[str] = []
        if partition_keys:
            clauses.append(
                runner.partitions_where(
                    ("league", "season"),
                    partition_keys,
                    column_types={"league": "varchar", "season": "varchar"},
                )
            )
        clauses.extend(("league IS NOT NULL", "league <> ''", "season IS NOT NULL", "season <> ''"))
        if wm_cond:
            clauses.append(wm_cond)
        if game_bucket is not None:
            clauses.append(game_id_bucket_predicate(game_bucket, num_buckets))
        clauses.extend(extra_conds)
        return "\n  AND ".join(clauses)

    def _bfrom(tbl: str) -> str:
        return _bronze_from_expr(tbl, as_of_utc=as_of_utc, ws2_slice_table=ws2_slice_table)

    # ---- Group A (12 partitioned tables) ---------------------------------
    if table_name == "whoscored_schedule":
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, game_id)) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_schedule_current')}\n"
            f"WHERE {_p_where(('_scope_batch_id IS NOT NULL', 'game_id IS NOT NULL'))}"
        )
    if table_name == "whoscored_matches":
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, game_id)) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_matches_current')}\n"
            f"WHERE {_p_where(('_game_batch_id IS NOT NULL', 'game_id IS NOT NULL'))}"
        )
    if table_name == "whoscored_match_formations":
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, game_id, team_id, formation_index)) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_formations_current')}\n"
            f"WHERE {_p_where(('_game_batch_id IS NOT NULL', 'game_id IS NOT NULL', 'team_id IS NOT NULL', 'formation_index IS NOT NULL'))}"
        )
    if table_name == "whoscored_match_lineups":
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, game_id, player_id)) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_lineups_current')}\n"
            f"WHERE {_p_where(('_game_batch_id IS NOT NULL', 'game_id IS NOT NULL', 'player_id IS NOT NULL'))}"
        )
    if table_name == "whoscored_match_substitutions":
        where_sql = _p_where(
            (
                "_game_batch_id IS NOT NULL",
                "game_id IS NOT NULL",
                "team_id IS NOT NULL",
                "player_id IS NOT NULL",
                "expanded_minute IS NOT NULL",
                '"action" IS NOT NULL',
                '"action" <> \'\'',
            )
        )
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, game_id, team_id, player_id, expanded_minute, \"action\")) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_substitutions_current')}\n"
            f"WHERE {where_sql}"
        )
    if table_name == "whoscored_match_events":
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, game_id, source_event_id)) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_events_current')}\n"
            f"WHERE {_p_where(('_game_batch_id IS NOT NULL', 'game_id IS NOT NULL', 'source_event_id IS NOT NULL'))}"
        )
    if table_name == "whoscored_player_match_stats":
        where_sql = _p_where(
            (
                "_game_batch_id IS NOT NULL",
                "game_id IS NOT NULL",
                "player_id IS NOT NULL",
                "category IS NOT NULL",
                "category <> ''",
                '"minute" IS NOT NULL',
            )
        )
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, game_id, player_id, category, \"minute\")) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_player_match_stats_current')}\n"
            f"WHERE {where_sql}"
        )
    if table_name == "whoscored_team_match_stats":
        where_sql = _p_where(
            (
                "_game_batch_id IS NOT NULL",
                "game_id IS NOT NULL",
                "side IS NOT NULL",
                "side <> ''",
            )
        )
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, game_id, side, resolved_metric, resolved_minute)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            "        league,\n"
            "        season,\n"
            "        game_id,\n"
            "        side,\n"
            "        CASE\n"
            "            WHEN NULLIF(TRIM(subcategory), '') IS NOT NULL\n"
            "                THEN category || '.' || TRIM(subcategory) || '.' || COALESCE(TRIM(stat), '')\n"
            "            ELSE category\n"
            "        END AS resolved_metric,\n"
            "        COALESCE(\"minute\", TRY_CAST(NULLIF(TRIM(stat), '') AS BIGINT), -1) AS resolved_minute\n"
            f"    FROM {_bfrom('whoscored_team_match_stats_current')}\n"
            f"    WHERE {where_sql}\n"
            ") s\n"
            "WHERE resolved_metric IS NOT NULL\n"
            "  AND resolved_metric <> ''\n"
            "  AND resolved_minute IS NOT NULL"
        )
    if table_name == "whoscored_match_incidents":
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, game_id, source_ordinal)) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_match_incidents_current')}\n"
            f"WHERE {_p_where(('_scope_batch_id IS NOT NULL', 'game_id IS NOT NULL', 'source_ordinal IS NOT NULL'))}"
        )
    if table_name == "whoscored_missing_players":
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, game_id, player_id)) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_missing_players_current')}\n"
            f"WHERE {_p_where(('_preview_batch_id IS NOT NULL', 'game_id IS NOT NULL', 'player_id IS NOT NULL'))}"
        )
    if table_name == "whoscored_preview_lineups":
        where_sql = _p_where(
            (
                "_preview_batch_id IS NOT NULL",
                "game_id IS NOT NULL",
                "side IS NOT NULL",
                "side <> ''",
                "player_id IS NOT NULL",
            )
        )
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, game_id, side, player_id)) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_preview_lineups_current')}\n"
            f"WHERE {where_sql}"
        )
    if table_name == "whoscored_preview_sections":
        where_sql = _p_where(
            (
                "_preview_batch_id IS NOT NULL",
                "game_id IS NOT NULL",
                "section_type IS NOT NULL",
                "section_type <> ''",
            )
        )
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, game_id, section_type, resolved_source, resolved_heading)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            "        league,\n"
            "        season,\n"
            "        game_id,\n"
            "        section_type,\n"
            "        COALESCE(NULLIF(TRIM(\"source\"), ''), '') AS resolved_source,\n"
            "        COALESCE(NULLIF(TRIM(heading), ''), '') AS resolved_heading\n"
            f"    FROM {_bfrom('whoscored_preview_sections_current')}\n"
            f"    WHERE {where_sql}\n"
            ") s"
        )

    # ---- Group B (10 unpartitioned tables) -------------------------------
    gb_wm = f"\n  AND {wm_cond}" if wm_cond else ""
    if table_name == "whoscored_competitions":
        return (
            "SELECT COUNT(DISTINCT competition_id) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_competitions_current')}\n"
            "WHERE _catalog_batch_id IS NOT NULL\n"
            "  AND competition_id IS NOT NULL\n"
            f"  AND competition_id <> ''{gb_wm}"
        )
    if table_name == "whoscored_seasons":
        return (
            "SELECT COUNT(DISTINCT ROW(competition_id, source_season_id)) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_seasons_current')}\n"
            "WHERE _catalog_batch_id IS NOT NULL\n"
            "  AND competition_id IS NOT NULL\n"
            "  AND competition_id <> ''\n"
            f"  AND source_season_id IS NOT NULL{gb_wm}"
        )
    if table_name == "whoscored_stages":
        return (
            "SELECT COUNT(DISTINCT stage_id) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_stages_current')}\n"
            "WHERE _catalog_batch_id IS NOT NULL\n"
            f"  AND stage_id IS NOT NULL{gb_wm}"
        )
    if table_name == "whoscored_event_type_dictionary":
        return (
            "SELECT COUNT(DISTINCT event_type_code) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_event_type_dictionary_current')}\n"
            f"WHERE event_type_code IS NOT NULL{gb_wm}"
        )
    if table_name == "whoscored_player_profiles":
        return (
            "SELECT COUNT(DISTINCT player_id) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_player_profile_versions')}\n"
            "WHERE _profile_batch_id IS NOT NULL\n"
            "  AND player_id IS NOT NULL\n"
            f"  AND COALESCE(fetched_at, _ingested_at) IS NOT NULL{gb_wm}"
        )
    if table_name == "whoscored_player_characteristics":
        return (
            "SELECT COUNT(DISTINCT ROW(player_id, kind, \"name\", \"position\")) AS expected_rows\n"
            f"FROM {_bfrom('whoscored_player_characteristics_current')}\n"
            "WHERE _profile_batch_id IS NOT NULL\n"
            "  AND player_id IS NOT NULL\n"
            "  AND kind IS NOT NULL AND kind <> ''\n"
            "  AND \"name\" IS NOT NULL AND \"name\" <> ''\n"
            "  AND \"position\" IS NOT NULL\n"
            f"  AND _ingested_at IS NOT NULL{gb_wm}"
        )
    if table_name in (
        "whoscored_stage_standings",
        "whoscored_stage_forms",
        "whoscored_stage_streaks",
        "whoscored_stage_performance",
    ):
        bronze_tbl = meta.bronze_sources[0]
        return (
            "SELECT COUNT(DISTINCT ROW(league, season, stage_id, table_index, block_index, row_index)) AS expected_rows\n"
            f"FROM {_bfrom(bronze_tbl)}\n"
            "WHERE _scope_batch_id IS NOT NULL\n"
            "  AND league IS NOT NULL AND league <> ''\n"
            "  AND season IS NOT NULL AND season <> ''\n"
            "  AND stage_id IS NOT NULL\n"
            "  AND table_index IS NOT NULL\n"
            "  AND block_index IS NOT NULL\n"
            "  AND row_index IS NOT NULL\n"
            f"  AND _ingested_at IS NOT NULL{gb_wm}"
        )

    raise AssertionError(f"Unhandled table in Bronze reconciliation: {table_name}")


def build_silver_table_reconciliation_sql(
    table_meta: WhoScoredSilverTable,
    *,
    partition_keys: Sequence[Tuple[str, str]] = (),
    game_bucket: Optional[int] = None,
    num_buckets: int = PLAN_B_GAME_ID_BUCKETS,
) -> str:
    """Build per-partition (or whole Group B) Silver DQ & parity query."""
    _validate_identifier(table_meta.table_name, "table")
    if game_bucket is not None and not table_meta.partition_columns:
        raise ValueError(f"{table_meta.table_name}: game_bucket only valid for partitioned tables")
    quoted_nk = [_quote_col(c) for c in table_meta.natural_key]
    distinct_expr = (
        f"COUNT(DISTINCT {quoted_nk[0]})"
        if len(quoted_nk) == 1
        else f"COUNT(DISTINCT ROW({', '.join(quoted_nk)}))"
    )
    bad_pk_clauses = [f"{_quote_col(c)} IS NULL" for c in table_meta.natural_key]
    bad_pk_clauses.extend(f"{_quote_col(c)} = ''" for c in table_meta.varchar_non_empty_key_cols)
    bad_pk_cond = " OR ".join(bad_pk_clauses)

    where_clauses: List[str] = []
    if table_meta.partition_columns and partition_keys:
        where_clauses.append(
            runner.partitions_where(
                ("league", "season"),
                partition_keys,
                column_types={"league": "varchar", "season": "varchar"},
            )
        )
    if game_bucket is not None:
        where_clauses.append(game_id_bucket_predicate(game_bucket, num_buckets))
    where_sql = ("\nWHERE " + "\n  AND ".join(where_clauses)) if where_clauses else ""

    return (
        "SELECT\n"
        "    COUNT(*) AS silver_rows,\n"
        f"    {distinct_expr} AS distinct_pk_rows,\n"
        f"    COUNT_IF({bad_pk_cond}) AS bad_pk_rows,\n"
        "    COUNT_IF(_silver_created_at IS NULL) AS null_created_at_rows\n"
        f"FROM {SILVER_SCHEMA_FQN}.{table_meta.table_name}{where_sql}"
    )


def _eval_partition_group_with_oom_fallback(
    cur: Any,
    table_meta: WhoScoredSilverTable,
    keys: Sequence[Tuple[str, str]],
    *,
    ws2_slice_table: Optional[str],
    log: Callable[[str], Any] = logger.warning,
) -> List[Tuple[Tuple[str, str], Tuple[int, int, int, int, int]]]:
    """Return ``[(partition_key, (bronze, silver, distinct_pk, bad_pk, null_created))]``.

    Heavy tables use wave cap 1 and fall back to 4 disjoint ``MOD(game_id, 4)``
    buckets on single-partition OOM.
    """
    if not keys:
        return []
    use_slice = ws2_slice_table if table_meta.generation == "ws2" else None
    try:
        if len(keys) == 1:
            b_rows = _run(
                cur,
                build_bronze_reconciliation_sql(
                    table_meta.table_name,
                    partition_keys=keys,
                    ws2_slice_table=use_slice,
                ),
            ) or [(0,)]
            s_rows = _run(
                cur,
                build_silver_table_reconciliation_sql(table_meta, partition_keys=keys),
            ) or [(0, 0, 0, 0)]
            return [
                (
                    keys[0],
                    (
                        int(b_rows[0][0] or 0),
                        int(s_rows[0][0] or 0),
                        int(s_rows[0][1] or 0),
                        int(s_rows[0][2] or 0),
                        int(s_rows[0][3] or 0),
                    ),
                )
            ]

        # Multi-partition wave for lightweight tables: GROUP BY (league, season)
        where_sql = runner.partitions_where(
            ("league", "season"),
            keys,
            column_types={"league": "varchar", "season": "varchar"},
        )
        b_sql = _grouped_bronze_reconciliation_sql(
            table_meta, partition_keys=keys, ws2_slice_table=use_slice
        )
        s_sql = _grouped_silver_reconciliation_sql(table_meta, where_sql=where_sql)
        b_map = {(str(r[0]), str(r[1])): int(r[2] or 0) for r in _run(cur, b_sql)}
        s_map = {
            (str(r[0]), str(r[1])): (
                int(r[2] or 0),
                int(r[3] or 0),
                int(r[4] or 0),
                int(r[5] or 0),
            )
            for r in _run(cur, s_sql)
        }
        out: List[Tuple[Tuple[str, str], Tuple[int, int, int, int, int]]] = []
        for k in keys:
            s_vals = s_map.get(k, (0, 0, 0, 0))
            out.append((k, (b_map.get(k, 0), *s_vals)))
        return out
    except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
        if not _is_memory_error(exc):
            raise
        if len(keys) > 1:
            half = len(keys) // 2
            log(
                f"{table_meta.table_name}: reconciliation hit memory limit on {len(keys)} partitions, "
                "splitting in half"
            )
            return _eval_partition_group_with_oom_fallback(
                cur, table_meta, keys[:half], ws2_slice_table=ws2_slice_table, log=log
            ) + _eval_partition_group_with_oom_fallback(
                cur, table_meta, keys[half:], ws2_slice_table=ws2_slice_table, log=log
            )
        if table_meta.table_name in PLAN_B_ELIGIBLE_TABLES:
            log(
                f"{table_meta.table_name}[{keys[0]}]: reconciliation hit memory limit; "
                f"falling back to {PLAN_B_GAME_ID_BUCKETS} MOD(game_id, {PLAN_B_GAME_ID_BUCKETS}) buckets"
            )
            totals = [0, 0, 0, 0, 0]
            for bucket in range(PLAN_B_GAME_ID_BUCKETS):
                b_rows = _run(
                    cur,
                    build_bronze_reconciliation_sql(
                        table_meta.table_name,
                        partition_keys=keys,
                        ws2_slice_table=use_slice,
                        game_bucket=bucket,
                    ),
                ) or [(0,)]
                s_rows = _run(
                    cur,
                    build_silver_table_reconciliation_sql(
                        table_meta, partition_keys=keys, game_bucket=bucket
                    ),
                ) or [(0, 0, 0, 0)]
                totals[0] += int(b_rows[0][0] or 0)
                totals[1] += int(s_rows[0][0] or 0)
                totals[2] += int(s_rows[0][1] or 0)
                totals[3] += int(s_rows[0][2] or 0)
                totals[4] += int(s_rows[0][3] or 0)
            pwhere = runner.partitions_where(
                ("league", "season"),
                keys,
                column_types={"league": "varchar", "season": "varchar"},
            )
            null_gid = _run(
                cur,
                "SELECT COUNT(*), COUNT_IF(_silver_created_at IS NULL) "
                f"FROM {SILVER_SCHEMA_FQN}.{table_meta.table_name} "
                f"WHERE {pwhere} AND game_id IS NULL",
            ) or [(0, 0)]
            null_cnt = int(null_gid[0][0] or 0)
            totals[1] += null_cnt
            totals[3] += null_cnt
            totals[4] += int(null_gid[0][1] or 0)
            return [(keys[0], (totals[0], totals[1], totals[2], totals[3], totals[4]))]
        raise


def _grouped_bronze_reconciliation_sql(
    table_meta: WhoScoredSilverTable,
    *,
    partition_keys: Sequence[Tuple[str, str]],
    ws2_slice_table: Optional[str],
) -> str:
    """Per-partition ``GROUP BY league, season`` Bronze expected counts for lightweight tables."""
    t = table_meta.table_name
    where_scope = runner.partitions_where(
        ("league", "season"),
        partition_keys,
        column_types={"league": "varchar", "season": "varchar"},
    )
    bfrom = lambda tbl: _bronze_from_expr(tbl, ws2_slice_table=ws2_slice_table)  # noqa: E731
    if t == "whoscored_schedule":
        return (
            "SELECT league, season, COUNT(DISTINCT game_id) AS expected_rows\n"
            f"FROM {bfrom('whoscored_schedule_current')}\n"
            f"WHERE {where_scope} AND _scope_batch_id IS NOT NULL AND game_id IS NOT NULL\n"
            "GROUP BY league, season"
        )
    if t == "whoscored_matches":
        return (
            "SELECT league, season, COUNT(DISTINCT game_id) AS expected_rows\n"
            f"FROM {bfrom('whoscored_matches_current')}\n"
            f"WHERE {where_scope} AND _game_batch_id IS NOT NULL AND game_id IS NOT NULL\n"
            "GROUP BY league, season"
        )
    if t == "whoscored_match_formations":
        return (
            "SELECT league, season, COUNT(DISTINCT ROW(game_id, team_id, formation_index)) AS expected_rows\n"
            f"FROM {bfrom('whoscored_formations_current')}\n"
            f"WHERE {where_scope} AND _game_batch_id IS NOT NULL AND game_id IS NOT NULL "
            "AND team_id IS NOT NULL AND formation_index IS NOT NULL\n"
            "GROUP BY league, season"
        )
    if t == "whoscored_match_lineups":
        return (
            "SELECT league, season, COUNT(DISTINCT ROW(game_id, player_id)) AS expected_rows\n"
            f"FROM {bfrom('whoscored_lineups_current')}\n"
            f"WHERE {where_scope} AND _game_batch_id IS NOT NULL AND game_id IS NOT NULL "
            "AND player_id IS NOT NULL\n"
            "GROUP BY league, season"
        )
    if t == "whoscored_match_substitutions":
        return (
            "SELECT league, season, COUNT(DISTINCT ROW(game_id, team_id, player_id, expanded_minute, \"action\")) AS expected_rows\n"
            f"FROM {bfrom('whoscored_substitutions_current')}\n"
            f"WHERE {where_scope} AND _game_batch_id IS NOT NULL AND game_id IS NOT NULL "
            "AND team_id IS NOT NULL AND player_id IS NOT NULL AND expanded_minute IS NOT NULL "
            "AND \"action\" IS NOT NULL AND \"action\" <> ''\n"
            "GROUP BY league, season"
        )
    if t == "whoscored_match_incidents":
        return (
            "SELECT league, season, COUNT(DISTINCT ROW(game_id, source_ordinal)) AS expected_rows\n"
            f"FROM {bfrom('whoscored_match_incidents_current')}\n"
            f"WHERE {where_scope} AND _scope_batch_id IS NOT NULL AND game_id IS NOT NULL "
            "AND source_ordinal IS NOT NULL\n"
            "GROUP BY league, season"
        )
    if t == "whoscored_missing_players":
        return (
            "SELECT league, season, COUNT(DISTINCT ROW(game_id, player_id)) AS expected_rows\n"
            f"FROM {bfrom('whoscored_missing_players_current')}\n"
            f"WHERE {where_scope} AND _preview_batch_id IS NOT NULL AND game_id IS NOT NULL "
            "AND player_id IS NOT NULL\n"
            "GROUP BY league, season"
        )
    if t == "whoscored_preview_lineups":
        return (
            "SELECT league, season, COUNT(DISTINCT ROW(game_id, side, player_id)) AS expected_rows\n"
            f"FROM {bfrom('whoscored_preview_lineups_current')}\n"
            f"WHERE {where_scope} AND _preview_batch_id IS NOT NULL AND game_id IS NOT NULL "
            "AND side IS NOT NULL AND side <> '' AND player_id IS NOT NULL\n"
            "GROUP BY league, season"
        )
    if t == "whoscored_preview_sections":
        return (
            "SELECT league, season, COUNT(DISTINCT ROW(game_id, section_type, resolved_source, resolved_heading)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT league, season, game_id, section_type,\n"
            "           COALESCE(NULLIF(TRIM(\"source\"), ''), '') AS resolved_source,\n"
            "           COALESCE(NULLIF(TRIM(heading), ''), '') AS resolved_heading\n"
            f"    FROM {bfrom('whoscored_preview_sections_current')}\n"
            f"    WHERE {where_scope} AND _preview_batch_id IS NOT NULL AND game_id IS NOT NULL "
            "AND section_type IS NOT NULL AND section_type <> ''\n"
            ") s\n"
            "GROUP BY league, season"
        )
    raise ValueError(f"Table {t!r} should use single-partition reconciliation, not grouped wave")


def _grouped_silver_reconciliation_sql(
    table_meta: WhoScoredSilverTable,
    *,
    where_sql: str,
) -> str:
    local_pk = [c for c in table_meta.natural_key if c not in ("league", "season")]
    quoted_local = [_quote_col(c) for c in local_pk]
    distinct_expr = (
        f"COUNT(DISTINCT {quoted_local[0]})"
        if len(quoted_local) == 1
        else f"COUNT(DISTINCT ROW({', '.join(quoted_local)}))"
    )
    bad_pk_clauses = [f"{_quote_col(c)} IS NULL" for c in table_meta.natural_key]
    bad_pk_clauses.extend(f"{_quote_col(c)} = ''" for c in table_meta.varchar_non_empty_key_cols)
    return (
        "SELECT\n"
        "    league,\n"
        "    season,\n"
        "    COUNT(*) AS silver_rows,\n"
        f"    {distinct_expr} AS distinct_pk_rows,\n"
        f"    COUNT_IF({' OR '.join(bad_pk_clauses)}) AS bad_pk_rows,\n"
        "    COUNT_IF(_silver_created_at IS NULL) AS null_created_at_rows\n"
        f"FROM {SILVER_SCHEMA_FQN}.{table_meta.table_name}\n"
        f"WHERE {where_sql}\n"
        "GROUP BY league, season"
    )


def _collect_table_partitions(
    cur: Any,
    table_meta: WhoScoredSilverTable,
    *,
    leagues: Sequence[str],
    seasons: Sequence[str],
) -> List[Tuple[str, str]]:
    scope_cond = _scope_sql_predicate(leagues=leagues, seasons=seasons)
    extra = f" AND {scope_cond}" if scope_cond else ""
    if table_meta.generation == "ws2":
        b_sql = (
            f"SELECT DISTINCT league, season FROM {WS2_LATEST_SLICE_TABLE} "
            f"WHERE league IS NOT NULL AND league <> '' AND season IS NOT NULL AND season <> ''{extra}"
        )
    elif table_meta.generation == "wss2":
        b_sql = (
            f"SELECT DISTINCT league, season FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.{table_meta.bronze_sources[0]} "
            "WHERE _scope_batch_id IS NOT NULL "
            f"AND league IS NOT NULL AND league <> '' AND season IS NOT NULL AND season <> ''{extra}"
        )
    elif table_meta.generation == "wsp2":
        b_sql = (
            f"SELECT DISTINCT league, season FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.{table_meta.bronze_sources[0]} "
            "WHERE _preview_batch_id IS NOT NULL "
            f"AND league IS NOT NULL AND league <> '' AND season IS NOT NULL AND season <> ''{extra}"
        )
    else:
        b_sql = (
            f"SELECT DISTINCT league, season FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.{table_meta.bronze_sources[0]} "
            f"WHERE league IS NOT NULL AND league <> '' AND season IS NOT NULL AND season <> ''{extra}"
        )
    s_sql = (
        f"SELECT DISTINCT league, season FROM {SILVER_SCHEMA_FQN}.{table_meta.table_name} "
        f"WHERE league IS NOT NULL AND league <> '' AND season IS NOT NULL AND season <> ''{extra}"
    )
    keys = {
        (str(r[0]), str(r[1]))
        for r in (*_run(cur, b_sql), *_run(cur, s_sql))
        if r and r[0] is not None and r[1] is not None and str(r[0]) != "" and str(r[1]) != ""
    }
    return sorted(keys)


def _query_silver_min_created_at_utc(
    cur: Any,
    table_name: str,
    *,
    partition_key: Optional[Tuple[str, str]] = None,
) -> Optional[str]:
    _validate_identifier(table_name, "table")
    where_sql = ""
    if partition_key is not None:
        where_sql = (
            " WHERE "
            + runner.partitions_where(
                ("league", "season"),
                [partition_key],
                column_types={"league": "varchar", "season": "varchar"},
            )
        )
    rows = _run(
        cur,
        "SELECT CAST(CAST(AT_TIMEZONE(MIN(_silver_created_at), 'UTC') AS TIMESTAMP(6)) AS VARCHAR) "
        f"FROM {SILVER_SCHEMA_FQN}.{table_name}{where_sql}",
    )
    raw = rows[0][0] if rows and rows[0] else None
    if raw is None:
        return None
    val = str(raw).strip()
    if not val:
        return None
    val = val.removesuffix("Z").split("+")[0].strip()
    if "." in val:
        head, frac = val.split(".", 1)
        val = f"{head}.{frac[:6]}"
    return val


def _is_iceberg_time_travel_unavailable(exc: Exception) -> bool:
    msg = str(exc).lower()
    if "time travel" in msg or "version history" in msg or "no valid snapshot" in msg:
        return True
    if "not supported" in msg or "view" in msg:
        return True
    return "snapshot" in msg and any(
        k in msg
        for k in (
            "not found",
            "no snapshot",
            "cannot find",
            "does not have",
            "expired",
            "missing",
            "older",
            "before",
        )
    )


def _query_bronze_expected_at_watermark(
    cur: Any,
    table_name: str,
    *,
    partition_keys: Sequence[Tuple[str, str]] = (),
    watermark_utc: str,
) -> int:
    meta = WHOSCORED_SILVER_TABLES_BY_NAME[table_name]
    primary_bronze = meta.bronze_sources[0]
    if primary_bronze.endswith("_current"):
        rows = _run(
            cur,
            build_bronze_reconciliation_sql(
                table_name,
                partition_keys=partition_keys,
                ws2_slice_table=None,
                max_ingested_at_utc=watermark_utc,
            ),
        )
        rows = rows or [(0,)]
        return int(rows[0][0] or 0)
    try:
        rows = _run(
            cur,
            build_bronze_reconciliation_sql(
                table_name,
                partition_keys=partition_keys,
                ws2_slice_table=None,
                as_of_utc=watermark_utc,
            ),
        )
    except Exception as exc:
        if not _is_iceberg_time_travel_unavailable(exc):
            raise
        logger.warning(
            "Iceberg time-travel snapshot unavailable for %s at %s UTC (%s); "
            "falling back to _ingested_at <= watermark",
            table_name,
            watermark_utc,
            exc,
        )
        rows = _run(
            cur,
            build_bronze_reconciliation_sql(
                table_name,
                partition_keys=partition_keys,
                ws2_slice_table=None,
                max_ingested_at_utc=watermark_utc,
            ),
        )
    rows = rows or [(0,)]
    return int(rows[0][0] or 0)


def _collect_audit_counters(
    cur: Any,
    *,
    leagues: Sequence[str],
    seasons: Sequence[str],
    events_partitions: Sequence[Tuple[str, str]],
) -> Tuple[Dict[str, Any], List[str]]:
    """Collect WhoScored DQ nuance counters and verify the live profile VIEW."""
    problems: List[str] = []
    scope_cond = _scope_sql_predicate(leagues=leagues, seasons=seasons)
    matches_where = f"WHERE {scope_cond}" if scope_cond else ""

    v8_rows = _run(
        cur,
        "SELECT\n"
        "    COUNT_IF(match_status IS NULL) AS null_match_status_rows,\n"
        "    COUNT_IF(match_status IS NULL AND status_code = 6) AS v8_style_null_status_rows,\n"
        "    COUNT_IF(_bronze_parser_version LIKE '%v8%') AS v8_parser_rows\n"
        f"FROM {SILVER_SCHEMA_FQN}.whoscored_matches\n"
        f"{matches_where}",
    ) or [(0, 0, 0)]

    # Per-partition scan on whoscored_match_events (never global scan on ~160M rows).
    offside_null_total = 0
    non_offside_null_total = 0
    for pkey in events_partitions:
        pwhere = runner.partitions_where(
            ("league", "season"),
            [pkey],
            column_types={"league": "varchar", "season": "varchar"},
        )
        ev_rows = _run(
            cur,
            "SELECT\n"
            "    COUNT_IF(team_event_id IS NULL AND event_type = 'OffsideGiven') AS offside_nulls,\n"
            "    COUNT_IF(team_event_id IS NULL AND COALESCE(event_type, '') <> 'OffsideGiven') AS unexpected_nulls\n"
            f"FROM {SILVER_SCHEMA_FQN}.whoscored_match_events\n"
            f"WHERE {pwhere}",
        ) or [(0, 0)]
        offside_null_total += int(ev_rows[0][0] or 0)
        non_offside_null_total += int(ev_rows[0][1] or 0)

    if non_offside_null_total > 0:
        problems.append(
            f"whoscored_match_events: {non_offside_null_total} non-OffsideGiven row(s) with NULL team_event_id"
        )

    view_rows = _run(
        cur,
        "SELECT table_type\n"
        f"FROM {SILVER_CATALOG}.information_schema.tables\n"
        f"WHERE table_schema = {_sql_str(SILVER_SCHEMA)}\n"
        f"  AND table_name = {_sql_str(LIVE_PROFILE_CURRENT_VIEW)}",
    )
    view_type = str(view_rows[0][0]).upper() if view_rows and view_rows[0] else ""
    view_intact = view_type == "VIEW"
    if not view_intact:
        problems.append(
            f"{SILVER_SCHEMA_FQN}.{LIVE_PROFILE_CURRENT_VIEW}: live VIEW missing or altered "
            f"(table_type={view_type or 'MISSING'!r})"
        )

    counters = {
        "v8_null_status_matches": {
            "null_match_status": int(v8_rows[0][0] or 0),
            "v8_style_null_status_code_6": int(v8_rows[0][1] or 0),
            "v8_parser_version": int(v8_rows[0][2] or 0),
        },
        "offside_given_null_team_event_id": {
            "offside_given_null_team_event_id": offside_null_total,
            "non_offside_null_team_event_id": non_offside_null_total,
        },
        "live_profile_current_view_intact": view_intact,
    }
    return counters, problems


def reconcile_whoscored_silver_with_bronze(**context: Any) -> Dict[str, Any]:
    """Per-partition Bronze-vs-Silver parity, PK/NULL/empty DQ, and WhoScored nuances."""
    leagues, seasons, max_batch, _, _, _ = _resolve_params(context)
    run_id = _dag_run_id_from_context(context)
    scoped = bool(leagues or seasons)
    problems: List[str] = []
    report: Dict[str, Dict[str, Any]] = {}
    events_partitions: List[Tuple[str, str]] = []

    with whoscored_trino_cursor() as cur:
        _ensure_ws2_slice_for_run(cur, run_id)
        for table_meta in WHOSCORED_SILVER_TABLES:
            table_name = table_meta.table_name
            if table_meta.partition_columns:
                leaked_rows = _run(
                    cur,
                    "SELECT COUNT(*) "
                    f"FROM {SILVER_SCHEMA_FQN}.{table_name} "
                    "WHERE league IS NULL OR league = '' OR season IS NULL OR season = ''",
                ) or [(0,)]
                leaked_empty_part = int(leaked_rows[0][0] or 0)
                partitions = _collect_table_partitions(
                    cur, table_meta, leagues=leagues, seasons=seasons
                )
                if table_name == "whoscored_match_events":
                    events_partitions = list(partitions)

                wave_cap = min(max_batch, table_meta.max_batch_cap)
                expected_bronze = 0
                silver_count = 0
                distinct_keys = 0
                bad_pks = leaked_empty_part
                null_created = 0
                concurrent_delta = 0

                for start in range(0, len(partitions), wave_cap):
                    chunk = partitions[start : start + wave_cap]
                    results = _eval_partition_group_with_oom_fallback(
                        cur,
                        table_meta,
                        chunk,
                        ws2_slice_table=WS2_LATEST_SLICE_TABLE,
                    )
                    for pkey, (b_cnt, s_cnt, d_cnt, bad_cnt, null_ts_cnt) in results:
                        expected_bronze += b_cnt
                        silver_count += s_cnt
                        distinct_keys += d_cnt
                        bad_pks += bad_cnt
                        null_created += null_ts_cnt
                        if s_cnt != b_cnt:
                            # ws2 tables read from frozen slice -> mismatch is always a defect.
                            matched_wm = False
                            if table_meta.generation != "ws2" and s_cnt < b_cnt:
                                wm = _query_silver_min_created_at_utc(
                                    cur, table_name, partition_key=pkey
                                )
                                if wm and s_cnt == _query_bronze_expected_at_watermark(
                                    cur,
                                    table_name,
                                    partition_keys=[pkey],
                                    watermark_utc=wm,
                                ):
                                    concurrent_delta += b_cnt - s_cnt
                                    matched_wm = True
                            if not matched_wm:
                                problems.append(
                                    f"{table_name}[{pkey[0]}/{pkey[1]}]: "
                                    f"silver_rows={s_cnt} != expected_bronze_rows={b_cnt}"
                                )
                        if d_cnt != s_cnt:
                            problems.append(
                                f"{table_name}[{pkey[0]}/{pkey[1]}]: duplicate natural keys "
                                f"(silver_rows={s_cnt}, distinct_pk_rows={d_cnt})"
                            )
                silver_count += leaked_empty_part
                entry: Dict[str, Any] = {
                    "partitions_checked": len(partitions),
                    "silver_rows": silver_count,
                    "expected_bronze_rows": expected_bronze,
                    "distinct_pk_rows": distinct_keys,
                    "bad_pk_rows": bad_pks,
                    "null_created_at_rows": null_created,
                }
                if concurrent_delta > 0:
                    entry["concurrent_bronze_delta"] = concurrent_delta
                report[table_name] = entry
            else:
                b_rows = _run(
                    cur, build_bronze_reconciliation_sql(table_name, ws2_slice_table=None)
                ) or [(0,)]
                s_rows = _run(cur, build_silver_table_reconciliation_sql(table_meta)) or [
                    (0, 0, 0, 0)
                ]
                expected_bronze = int(b_rows[0][0] or 0)
                silver_count = int(s_rows[0][0] or 0)
                distinct_keys = int(s_rows[0][1] or 0)
                bad_pks = int(s_rows[0][2] or 0)
                null_created = int(s_rows[0][3] or 0)
                entry = {
                    "silver_rows": silver_count,
                    "expected_bronze_rows": expected_bronze,
                    "distinct_pk_rows": distinct_keys,
                    "bad_pk_rows": bad_pks,
                    "null_created_at_rows": null_created,
                }
                if silver_count != expected_bronze:
                    matched_wm = False
                    if silver_count < expected_bronze:
                        wm = _query_silver_min_created_at_utc(cur, table_name)
                        if wm and silver_count == _query_bronze_expected_at_watermark(
                            cur, table_name, watermark_utc=wm
                        ):
                            entry["concurrent_bronze_delta"] = expected_bronze - silver_count
                            matched_wm = True
                    if not matched_wm:
                        problems.append(
                            f"{table_name}: silver_rows={silver_count} != expected_bronze_rows={expected_bronze}"
                        )
                if distinct_keys != silver_count:
                    problems.append(
                        f"{table_name}: duplicate natural keys detected "
                        f"(silver_rows={silver_count}, distinct_pk_rows={distinct_keys})"
                    )
                report[table_name] = entry

            if (table_meta.is_anchor or not scoped) and silver_count <= 0:
                problems.append(f"{table_name}: silver has 0 rows (expected > 0)")
            if bad_pks > 0:
                problems.append(f"{table_name}: {bad_pks} row(s) with NULL or empty natural key")
            if null_created > 0:
                problems.append(f"{table_name}: {null_created} row(s) with NULL _silver_created_at")

        audit_counters, audit_problems = _collect_audit_counters(
            cur,
            leagues=leagues,
            seasons=seasons,
            events_partitions=events_partitions,
        )
        problems.extend(audit_problems)

    logger.info("WhoScored Silver reconciliation summary: %s", report)
    logger.info("WhoScored Silver audit counters: %s", audit_counters)
    if problems:
        _raise_task_error("WhoScored Silver reconciliation failed: " + "; ".join(problems))

    return {
        "status": "success",
        "leagues": list(leagues),
        "seasons": list(seasons),
        "tables": report,
        "audit_counters": audit_counters,
    }


# ---------------------------------------------------------------------------
# Match revision_log: track date/start_time, score, status & parser_version
# ---------------------------------------------------------------------------


def match_snapshot_ddl() -> str:
    return f"""CREATE TABLE IF NOT EXISTS {MATCH_SNAPSHOT_TABLE} (
    league VARCHAR,
    season VARCHAR,
    game_id BIGINT,
    start_time VARCHAR,
    home_score BIGINT,
    away_score BIGINT,
    match_status VARCHAR,
    status_code BIGINT,
    period_name VARCHAR,
    period_code BIGINT,
    is_final BOOLEAN,
    bronze_parser_version VARCHAR,
    snapshot_dag_run_id VARCHAR,
    snapshotted_at TIMESTAMP(6) WITH TIME ZONE
) WITH (format = 'PARQUET')""".strip()


def match_revision_log_ddl() -> str:
    return f"""CREATE TABLE IF NOT EXISTS {MATCH_REVISION_LOG_TABLE} (
    dag_run_id VARCHAR,
    league VARCHAR,
    season VARCHAR,
    game_id BIGINT,
    change_kind VARCHAR,
    prev_start_time VARCHAR,
    new_start_time VARCHAR,
    prev_home_score BIGINT,
    new_home_score BIGINT,
    prev_away_score BIGINT,
    new_away_score BIGINT,
    prev_match_status VARCHAR,
    new_match_status VARCHAR,
    prev_status_code BIGINT,
    new_status_code BIGINT,
    prev_period_name VARCHAR,
    new_period_name VARCHAR,
    prev_period_code BIGINT,
    new_period_code BIGINT,
    prev_is_final BOOLEAN,
    new_is_final BOOLEAN,
    prev_bronze_parser_version VARCHAR,
    new_bronze_parser_version VARCHAR,
    recorded_at TIMESTAMP(6) WITH TIME ZONE
) WITH (format = 'PARQUET')""".strip()


_DATE_DIFF_COND = "cur.start_time IS DISTINCT FROM prev.start_time"
_SCORE_DIFF_COND = (
    "(cur.home_score IS DISTINCT FROM prev.home_score "
    "OR cur.away_score IS DISTINCT FROM prev.away_score)"
)
_STATUS_DIFF_COND = (
    "(cur.match_status IS DISTINCT FROM prev.match_status "
    "OR cur.status_code IS DISTINCT FROM prev.status_code "
    "OR cur.period_name IS DISTINCT FROM prev.period_name "
    "OR cur.period_code IS DISTINCT FROM prev.period_code "
    "OR cur.is_final IS DISTINCT FROM prev.is_final)"
)
_PARSER_DIFF_COND = "cur._bronze_parser_version IS DISTINCT FROM prev.bronze_parser_version"


def build_revision_log_insert_sql(
    *,
    dag_run_id: str,
    leagues: Sequence[str] = (),
    seasons: Sequence[str] = (),
) -> str:
    scope_cond = _scope_sql_predicate(leagues=leagues, seasons=seasons, alias="cur")
    where_scope = f"\n  AND {scope_cond}" if scope_cond else ""
    return f"""INSERT INTO {MATCH_REVISION_LOG_TABLE} (
    dag_run_id,
    league,
    season,
    game_id,
    change_kind,
    prev_start_time,
    new_start_time,
    prev_home_score,
    new_home_score,
    prev_away_score,
    new_away_score,
    prev_match_status,
    new_match_status,
    prev_status_code,
    new_status_code,
    prev_period_name,
    new_period_name,
    prev_period_code,
    new_period_code,
    prev_is_final,
    new_is_final,
    prev_bronze_parser_version,
    new_bronze_parser_version,
    recorded_at
)
SELECT
    {_sql_str(dag_run_id)} AS dag_run_id,
    cur.league,
    cur.season,
    cur.game_id,
    CONCAT_WS(
        '_and_',
        CASE WHEN {_DATE_DIFF_COND} THEN 'date' END,
        CASE WHEN {_SCORE_DIFF_COND} THEN 'score' END,
        CASE WHEN {_STATUS_DIFF_COND} THEN 'status' END,
        CASE WHEN {_PARSER_DIFF_COND} THEN 'parser_version' END
    ) || '_changed' AS change_kind,
    prev.start_time AS prev_start_time,
    cur.start_time AS new_start_time,
    prev.home_score AS prev_home_score,
    cur.home_score AS new_home_score,
    prev.away_score AS prev_away_score,
    cur.away_score AS new_away_score,
    prev.match_status AS prev_match_status,
    cur.match_status AS new_match_status,
    prev.status_code AS prev_status_code,
    cur.status_code AS new_status_code,
    prev.period_name AS prev_period_name,
    cur.period_name AS new_period_name,
    prev.period_code AS prev_period_code,
    cur.period_code AS new_period_code,
    prev.is_final AS prev_is_final,
    cur.is_final AS new_is_final,
    prev.bronze_parser_version AS prev_bronze_parser_version,
    cur._bronze_parser_version AS new_bronze_parser_version,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6) WITH TIME ZONE) AS recorded_at
FROM {SILVER_SCHEMA_FQN}.whoscored_matches cur
INNER JOIN {MATCH_SNAPSHOT_TABLE} prev
  ON prev.league = cur.league
 AND prev.season = cur.season
 AND prev.game_id = cur.game_id
WHERE (
    {_DATE_DIFF_COND}
    OR {_SCORE_DIFF_COND}
    OR {_STATUS_DIFF_COND}
    OR {_PARSER_DIFF_COND}
){where_scope}""".strip()


def record_whoscored_revision_log(**context: Any) -> Dict[str, Any]:
    """Record match date/score/status/parser_version revisions, then refresh snapshot."""
    leagues, seasons, _, _, _, _ = _resolve_params(context)
    dag_run_id = _dag_run_id_from_context(context)
    snapshot_stage_table = f"{MATCH_SNAPSHOT_TABLE}__stage"
    scope_cond = _scope_sql_predicate(leagues=leagues, seasons=seasons)

    with whoscored_trino_cursor() as cur:
        _ensure_schemas(cur)
        _run(cur, match_snapshot_ddl())
        _run(cur, match_revision_log_ddl())

        scope_filter = f" AND {scope_cond}" if scope_cond else ""
        already_rows = _run(
            cur,
            f"SELECT COUNT(*) FROM {MATCH_SNAPSHOT_TABLE} "
            f"WHERE snapshot_dag_run_id = {_sql_str(dag_run_id)}"
            f"{scope_filter}",
        ) or [(0,)]
        already_snapshotted = int(already_rows[0][0] or 0) > 0

        if already_snapshotted:
            logger.info(
                "WhoScored Silver revision_log: snapshot already advanced for dag_run_id=%s; "
                "preserving Attempt 1 revision rows",
                dag_run_id,
            )
        else:
            _run(
                cur,
                f"DELETE FROM {MATCH_REVISION_LOG_TABLE} "
                f"WHERE dag_run_id = {_sql_str(dag_run_id)}",
            )
            _run(
                cur,
                build_revision_log_insert_sql(
                    dag_run_id=dag_run_id,
                    leagues=leagues,
                    seasons=seasons,
                ),
            )

            snap_select = (
                "SELECT league, season, game_id, start_time, "
                "home_score, away_score, match_status, status_code, "
                "period_name, period_code, is_final, "
                "_bronze_parser_version AS bronze_parser_version, "
                f"{_sql_str(dag_run_id)} AS snapshot_dag_run_id, "
                "CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6) WITH TIME ZONE) AS snapshotted_at "
                f"FROM {SILVER_SCHEMA_FQN}.whoscored_matches"
            )
            if scope_cond:
                stage_created = False
                caught_exc = False
                _run(cur, f"DROP TABLE IF EXISTS {snapshot_stage_table}")
                try:
                    stage_created = True
                    _run(
                        cur,
                        f"CREATE TABLE {snapshot_stage_table} WITH (format = 'PARQUET') AS\n"
                        "SELECT league, season, game_id, start_time, "
                        "home_score, away_score, match_status, status_code, "
                        "period_name, period_code, is_final, "
                        "bronze_parser_version, snapshot_dag_run_id, snapshotted_at\n"
                        f"FROM {MATCH_SNAPSHOT_TABLE}\n"
                        f"WHERE COALESCE(NOT ({scope_cond}), TRUE)\n"
                        "UNION ALL\n"
                        f"{snap_select}\n"
                        f"WHERE {scope_cond}",
                    )
                    _create_or_replace_table(
                        cur,
                        MATCH_SNAPSHOT_TABLE,
                        f"CREATE OR REPLACE TABLE {MATCH_SNAPSHOT_TABLE} "
                        "WITH (format = 'PARQUET') AS\n"
                        f"SELECT * FROM {snapshot_stage_table}",
                    )
                except BaseException:
                    caught_exc = True
                    raise
                finally:
                    if stage_created:
                        _drop_stage_best_effort(cur, snapshot_stage_table, ignore_all=caught_exc)
            else:
                _create_or_replace_table(
                    cur,
                    MATCH_SNAPSHOT_TABLE,
                    f"CREATE OR REPLACE TABLE {MATCH_SNAPSHOT_TABLE} "
                    f"WITH (format = 'PARQUET') AS\n{snap_select}",
                )

        rev_rows = _run(
            cur,
            f"SELECT COUNT(*) FROM {MATCH_REVISION_LOG_TABLE} "
            f"WHERE dag_run_id = {_sql_str(dag_run_id)}",
        ) or [(0,)]
        revisions_logged = int(rev_rows[0][0] or 0)
        snap_rows = _run(cur, f"SELECT COUNT(*) FROM {MATCH_SNAPSHOT_TABLE}") or [(0,)]
        snapshot_rows = int(snap_rows[0][0] or 0)

    logger.info(
        "WhoScored Silver revision_log: dag_run_id=%s revisions_logged=%d "
        "snapshot_rows=%d leagues=%s seasons=%s",
        dag_run_id,
        revisions_logged,
        snapshot_rows,
        list(leagues),
        list(seasons),
    )
    return {
        "status": "success",
        "dag_run_id": dag_run_id,
        "revisions_logged": revisions_logged,
        "snapshot_rows": snapshot_rows,
        "leagues": list(leagues),
        "seasons": list(seasons),
    }
