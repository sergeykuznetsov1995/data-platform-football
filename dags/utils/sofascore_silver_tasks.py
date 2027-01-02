"""Dedicated SofaScore Silver runner, Bronze reconciliation & match revision log (#2830, epic #2826).

Built on the shared Charter §8 runner (``utils.silver_core_runner``) under the
``src_sofascore`` Trino principal without touching sealed ``utils.silver_tasks``
or A/B slots. Kept free of top-level ``airflow``, ``trino``, and ``scrapers``
imports so standalone unit tests and offline checks run cleanly.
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
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

try:
    from utils import silver_core_runner as runner
except ImportError:  # pragma: no cover - repo-root import fallback
    from dags.utils import silver_core_runner as runner

logger = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[2]

SOFASCORE_SOURCE = "sofascore"
SOFASCORE_TRINO_USER = "src_sofascore"
SOFASCORE_TRINO_PASSWORD_ENV = "TRINO_SRC_SOFASCORE_PASSWORD"

SILVER_CATALOG = "iceberg"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze"
OPS_SCHEMA = "ops"
SILVER_SCHEMA_FQN = f"{SILVER_CATALOG}.{SILVER_SCHEMA}"
BUILD_STATE_TABLE = f"{SILVER_CATALOG}.{OPS_SCHEMA}.sofascore_silver_build_state"
MATCH_SNAPSHOT_TABLE = f"{SILVER_CATALOG}.{OPS_SCHEMA}.sofascore_match_snapshot"
MATCH_REVISION_LOG_TABLE = f"{SILVER_CATALOG}.{OPS_SCHEMA}.sofascore_match_revision_log"

DEFAULT_MAX_PARTITIONS_PER_BATCH = 10
HEAVY_TABLE_MAX_PARTITIONS_PER_BATCH = 4
MAX_PARTITIONS_PER_BATCH_CAP = runner.MAX_PARTITIONS_PER_BATCH_CAP
MIN_COMPLETENESS_RATIO = runner.DEFAULT_MIN_COMPLETENESS_RATIO

_SEASON_RE = re.compile(r"^[A-Za-z0-9._/-]{1,32}$")
_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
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

_LEGACY_LEAGUE_TOURNAMENT_MAP: Tuple[Tuple[str, str], ...] = (
    ("BEL-Pro League", "38"),
    ("ENG-Premier League", "17"),
    ("ESP-La Liga", "8"),
    ("FRA-Ligue 1", "34"),
    ("FRA-Ligue 2", "182"),
    ("GER-2. Bundesliga", "44"),
    ("GER-Bundesliga", "35"),
    ("INT-Africa Cup of Nations", "270"),
    ("INT-Copa America", "133"),
    ("INT-European Championship", "1"),
    ("INT-World Cup", "16"),
    ("ITA-Serie A", "23"),
    ("ITA-Serie B", "53"),
    ("NED-Eredivisie", "37"),
    ("POL-Ekstraklasa", "202"),
    ("POR-Liga Portugal", "238"),
    ("RUS-Premier League", "203"),
    ("TUR-Süper Lig", "52"),
)


@dataclass(frozen=True)
class SofaScoreSilverTable:
    """Declarative specification for one Charter §8 SofaScore Silver table."""

    task_id: str
    spec: runner.SilverTableSpec
    scope: str = "context"
    is_anchor: bool = False
    max_batch_cap: int = DEFAULT_MAX_PARTITIONS_PER_BATCH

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


def _p_spec(
    table_name: str,
    natural_key: Tuple[str, ...],
    signal_sources: Tuple[str, ...],
) -> runner.SilverTableSpec:
    return runner.SilverTableSpec(
        table_name=table_name,
        sql_file=f"{table_name}.sql.j2",
        partition_columns=("bronze_season",),
        bronze_partition_columns=("season",),
        natural_key=natural_key,
        signal_sources=signal_sources,
        partition_types={"bronze_season": "varchar"},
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


# Ordered specification of all 18 SofaScore Silver core tables
# matching configs/medallion/sofascore_silver/core_schema.yaml 1:1.
SOFASCORE_SILVER_TABLES: Tuple[SofaScoreSilverTable, ...] = (
    # Group A — 11 partitioned match/schedule/heatmap tables (C2, #2828)
    SofaScoreSilverTable(
        task_id="schedule",
        spec=_p_spec(
            "sofascore_schedule",
            ("bronze_season", "match_id"),
            ("sofascore_schedule",),
        ),
        is_anchor=True,
        max_batch_cap=DEFAULT_MAX_PARTITIONS_PER_BATCH,
    ),
    SofaScoreSilverTable(
        task_id="matches",
        spec=_p_spec(
            "sofascore_matches",
            ("bronze_season", "match_id"),
            ("sofascore_events", "sofascore_match_capture_status"),
        ),
        is_anchor=True,
        max_batch_cap=DEFAULT_MAX_PARTITIONS_PER_BATCH,
    ),
    SofaScoreSilverTable(
        task_id="match_teams",
        spec=_p_spec(
            "sofascore_match_teams",
            ("bronze_season", "match_id", "team_side"),
            ("sofascore_event_participants",),
        ),
        max_batch_cap=DEFAULT_MAX_PARTITIONS_PER_BATCH,
    ),
    SofaScoreSilverTable(
        task_id="match_lineups",
        spec=_p_spec(
            "sofascore_match_lineups",
            ("bronze_season", "match_id", "player_id"),
            ("sofascore_lineups",),
        ),
        max_batch_cap=HEAVY_TABLE_MAX_PARTITIONS_PER_BATCH,
    ),
    SofaScoreSilverTable(
        task_id="match_lineup_meta",
        spec=_p_spec(
            "sofascore_match_lineup_meta",
            ("bronze_season", "match_id", "team_side"),
            ("sofascore_lineups",),
        ),
        max_batch_cap=DEFAULT_MAX_PARTITIONS_PER_BATCH,
    ),
    SofaScoreSilverTable(
        task_id="match_player_stats",
        spec=_p_spec(
            "sofascore_match_player_stats",
            ("bronze_season", "match_id", "player_id"),
            ("sofascore_event_player_stats", "sofascore_player_ratings"),
        ),
        max_batch_cap=HEAVY_TABLE_MAX_PARTITIONS_PER_BATCH,
    ),
    SofaScoreSilverTable(
        task_id="match_team_stats",
        spec=_p_spec(
            "sofascore_match_team_stats",
            ("bronze_season", "match_id", "period", "stat_group", "stat_key"),
            ("sofascore_match_stats",),
        ),
        max_batch_cap=HEAVY_TABLE_MAX_PARTITIONS_PER_BATCH,
    ),
    SofaScoreSilverTable(
        task_id="match_incidents",
        spec=_p_spec(
            "sofascore_match_incidents",
            ("bronze_season", "match_id", "incident_id"),
            ("sofascore_incidents",),
        ),
        max_batch_cap=HEAVY_TABLE_MAX_PARTITIONS_PER_BATCH,
    ),
    SofaScoreSilverTable(
        task_id="match_shots",
        spec=_p_spec(
            "sofascore_match_shots",
            ("bronze_season", "match_id", "shot_id"),
            ("sofascore_event_shotmap",),
        ),
        max_batch_cap=HEAVY_TABLE_MAX_PARTITIONS_PER_BATCH,
    ),
    SofaScoreSilverTable(
        task_id="match_venues",
        spec=_p_spec(
            "sofascore_match_venues",
            ("bronze_season", "match_id"),
            ("sofascore_venue",),
        ),
        max_batch_cap=DEFAULT_MAX_PARTITIONS_PER_BATCH,
    ),
    SofaScoreSilverTable(
        task_id="match_player_heatmaps",
        spec=_p_spec(
            "sofascore_match_player_heatmaps",
            ("bronze_season", "match_id", "player_id"),
            ("sofascore_player_heatmaps",),
        ),
        max_batch_cap=DEFAULT_MAX_PARTITIONS_PER_BATCH,
    ),
    # Group B — 7 unpartitioned season/structure/profile tables (C3, #2829)
    SofaScoreSilverTable(
        task_id="standings",
        spec=_u_spec(
            "sofascore_standings",
            ("league", "bronze_season", "standing_group", "team_key"),
            ("sofascore_league_table",),
        ),
    ),
    SofaScoreSilverTable(
        task_id="rounds",
        spec=_u_spec(
            "sofascore_rounds",
            ("source_tournament_id", "source_season_id", "round_id"),
            ("sofascore_rounds",),
        ),
    ),
    SofaScoreSilverTable(
        task_id="cup_trees",
        spec=_u_spec(
            "sofascore_cup_trees",
            ("source_tournament_id", "source_season_id", "cup_tree_id", "node_id"),
            ("sofascore_cup_trees",),
        ),
    ),
    SofaScoreSilverTable(
        task_id="season_teams",
        spec=_u_spec(
            "sofascore_season_teams",
            ("source_tournament_id", "source_season_id", "team_id"),
            ("sofascore_participants",),
        ),
    ),
    SofaScoreSilverTable(
        task_id="player_season_stats",
        spec=_u_spec(
            "sofascore_player_season_stats",
            ("source_tournament_id", "source_season_id", "player_id"),
            ("sofascore_player_season_stats",),
        ),
    ),
    SofaScoreSilverTable(
        task_id="player_profiles",
        spec=_u_spec(
            "sofascore_player_profiles",
            ("league", "bronze_season", "player_id"),
            ("sofascore_player_profile",),
        ),
    ),
    SofaScoreSilverTable(
        task_id="referee_profiles",
        spec=_u_spec(
            "sofascore_referee_profiles",
            ("source_tournament_id", "source_season_id", "requested_referee_id"),
            ("sofascore_referee_profile",),
        ),
    ),
)

SOFASCORE_SILVER_TABLES_BY_NAME: Dict[str, SofaScoreSilverTable] = {
    t.table_name: t for t in SOFASCORE_SILVER_TABLES
}
PARTITIONED_SILVER_TABLES: Tuple[SofaScoreSilverTable, ...] = tuple(
    t for t in SOFASCORE_SILVER_TABLES if t.partition_columns
)
UNPARTITIONED_SILVER_TABLES: Tuple[SofaScoreSilverTable, ...] = tuple(
    t for t in SOFASCORE_SILVER_TABLES if not t.partition_columns
)


# ---------------------------------------------------------------------------
# Helpers, parameter validation & fail-closed Trino cursor
# ---------------------------------------------------------------------------


_UTC_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?$")


def _format_utc_timestamp_literal(ts: str, *, with_timezone: bool = False) -> str:
    raw = str(ts).strip()
    if not _UTC_TS_RE.fullmatch(raw):
        raise ValueError(f"Invalid UTC timestamp for Bronze watermark: {ts!r}")
    body = raw.replace("T", " ")
    return f"TIMESTAMP '{body} UTC'" if with_timezone else f"TIMESTAMP '{body}'"


def _sql_str(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _sql_in(values: Sequence[str]) -> str:
    return ", ".join(_sql_str(v) for v in values)


def _validate_identifier(name: str, context: str = "identifier") -> str:
    if not isinstance(name, str) or not name:
        raise ValueError(f"SQL {context} must be a non-empty string, got {name!r}")
    if not _IDENT_RE.fullmatch(name) or name.upper() in _DANGEROUS_KEYWORDS:
        raise ValueError(f"Invalid SQL {context}: {name!r}")
    return name


def _raise_task_error(message: str) -> None:
    try:
        from airflow.exceptions import AirflowException
    except ImportError:
        raise RuntimeError(message)
    raise AirflowException(message)


def normalize_bronze_seasons(raw: Any) -> Tuple[str, ...]:
    """Validate and deduplicate optional ``bronze_seasons`` DagRun parameter."""
    if raw is None or raw == []:
        return ()
    if isinstance(raw, (str, bytes)) or not isinstance(raw, Sequence):
        raise ValueError(
            f"bronze_seasons must be a list/tuple of non-empty strings, got {raw!r}"
        )
    seen: set[str] = set()
    normalized: List[str] = []
    for item in raw:
        if not isinstance(item, str):
            raise ValueError(f"bronze_seasons entries must be strings, got {item!r}")
        season = item.strip()
        if not season or not _SEASON_RE.fullmatch(season):
            raise ValueError(
                f"Invalid bronze_season {item!r}; expected [A-Za-z0-9._/-]{{1,32}}"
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


def _build_source_config(max_batch: int = DEFAULT_MAX_PARTITIONS_PER_BATCH) -> runner.SilverSourceConfig:
    return runner.SilverSourceConfig(
        source=SOFASCORE_SOURCE,
        sql_dir=_resolve_sql_dir(),
        schema=SILVER_SCHEMA_FQN,
        build_state_table=BUILD_STATE_TABLE,
        max_partitions_per_batch=max_batch,
        min_completeness_ratio=MIN_COMPLETENESS_RATIO,
        stage_before_delete=True,
    )


def _run(cur: Any, sql: str) -> List[Tuple[Any, ...]]:
    cur.execute(sql)
    return list(cur.fetchall() or [])


@contextmanager
def sofascore_trino_cursor(
    *,
    catalog: str = SILVER_CATALOG,
    session_properties: Optional[Mapping[str, str]] = None,
    probe_ttl_seconds: float = 15.0,
    max_foreign_running: int = 5,
    allowed_window_utc: Optional[Tuple[Any, Any]] = None,
    now: Optional[Callable[[], datetime]] = None,
    verify_principal: bool = True,
) -> Iterator[Any]:
    """Open an admitted ``src_sofascore`` Trino cursor via ``silver_core_runner``."""
    with runner.silver_trino_cursor(
        SOFASCORE_SOURCE,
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
            if principal != SOFASCORE_TRINO_USER:
                raise RuntimeError(
                    f"Trino principal mismatch: expected {SOFASCORE_TRINO_USER!r}, "
                    f"got {principal!r}"
                )
        yield cur


def _ensure_schemas(cur: Any) -> None:
    _run(cur, f"CREATE SCHEMA IF NOT EXISTS {SILVER_CATALOG}.{SILVER_SCHEMA}")
    _run(cur, f"CREATE SCHEMA IF NOT EXISTS {SILVER_CATALOG}.{OPS_SCHEMA}")


def _explicit_dag_run_id(context: Mapping[str, Any]) -> Optional[str]:
    dag_run = context.get("dag_run")
    if dag_run is not None and getattr(dag_run, "run_id", None):
        return str(dag_run.run_id)
    if context.get("run_id"):
        return str(context["run_id"])
    return None


def _dag_run_id_from_context(context: Mapping[str, Any]) -> str:
    run_id = _explicit_dag_run_id(context)
    if run_id:
        return run_id
    return f"manual__{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"


def _resolve_params(context: Mapping[str, Any]) -> Tuple[Tuple[str, ...], int, bool, bool]:
    params = context.get("params") or {}
    bronze_seasons = normalize_bronze_seasons(params.get("bronze_seasons"))
    max_batch = normalize_batch_size(params.get("max_partitions_per_batch"))
    force_rebuild = normalize_bool_param(params.get("force_rebuild"), "force_rebuild")
    allow_shrink = normalize_bool_param(params.get("allow_shrink"), "allow_shrink")
    return bronze_seasons, max_batch, force_rebuild, allow_shrink


# ---------------------------------------------------------------------------
# SQL rendering & Bronze signal queries
# ---------------------------------------------------------------------------


def render_sofascore_silver_sql(
    spec: runner.SilverTableSpec,
    *,
    sql_dir: Optional[Path] = None,
    partition_scope: str = "TRUE",
    **_: Any,
) -> str:
    """Render one SofaScore C2 ``.sql.j2`` template or read a C3 ``.sql`` file."""
    import jinja2

    path = (sql_dir or _resolve_sql_dir()) / spec.sql_file
    if not path.is_file():
        raise FileNotFoundError(f"SofaScore Silver SQL file not found: {path}")
    raw = path.read_text(encoding="utf-8")
    if spec.partition_columns:
        env = jinja2.Environment(undefined=jinja2.StrictUndefined)
        rendered = env.from_string(raw).render(partition_scope=partition_scope).strip()
    else:
        if "{{" in raw or "}}" in raw:
            raise ValueError(f"{spec.table_name}: unexpected Jinja marker in unpartitioned SQL")
        rendered = raw.strip()
    if rendered.endswith(";"):
        rendered = rendered[:-1].rstrip()
    if not rendered:
        raise ValueError(f"Rendered SQL is empty for {spec.table_name}")
    return rendered


def _bronze_ingested_max_expr(bronze_table: str) -> str:
    if bronze_table == "sofascore_player_heatmaps":
        return "CAST(MAX(CAST(AT_TIMEZONE(_ingested_at, 'UTC') AS TIMESTAMP(6))) AS VARCHAR)"
    return "CAST(MAX(_ingested_at) AS VARCHAR)"


def build_partitioned_signal_sql(bronze_table: str) -> str:
    """Aggregate per-season Bronze watermark across all ~62 seasons."""
    _validate_identifier(bronze_table, "bronze_table")
    ts_expr = _bronze_ingested_max_expr(bronze_table)
    return (
        "SELECT\n"
        "    season AS bronze_season,\n"
        "    COUNT(*) AS row_count,\n"
        f"    {ts_expr} AS max_ingested_at,\n"
        "    CAST(MAX(_batch_id) AS VARCHAR) AS max_batch_id,\n"
        "    COUNT(DISTINCT _batch_id) AS batch_count\n"
        f"FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.{bronze_table}\n"
        "WHERE season IS NOT NULL\n"
        "  AND season <> ''\n"
        "GROUP BY season"
    )


def build_unpartitioned_signal_sql(table_meta: SofaScoreSilverTable) -> str:
    """Aggregate whole-table Bronze watermark for an unpartitioned Silver table."""
    bronze_table = table_meta.bronze_sources[0]
    _validate_identifier(bronze_table, "bronze_table")
    ts_expr = _bronze_ingested_max_expr(bronze_table)
    extra_filter = ""
    if table_meta.table_name == "sofascore_player_season_stats":
        extra_filter = "\n  AND COALESCE(NULLIF(LOWER(TRIM(\"type\")), ''), 'overall') = 'overall'"
    return (
        "SELECT\n"
        "    COUNT(*) AS row_count,\n"
        f"    {ts_expr} AS max_ingested_at,\n"
        "    CAST(MAX(_batch_id) AS VARCHAR) AS max_batch_id,\n"
        "    COUNT(DISTINCT _batch_id) AS batch_count\n"
        f"FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.{bronze_table}\n"
        "WHERE season IS NOT NULL\n"
        f"  AND TRIM(season) <> ''{extra_filter}"
    )


def _canonical_signal_hash(payload: Any) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def fetch_partitioned_signals(
    cur: Any,
    table_meta: SofaScoreSilverTable,
) -> Dict[Tuple[str, ...], runner.Signal]:
    """Fetch full-history per-season signals across every Bronze source of ``table_meta``."""
    per_source: Dict[str, Dict[str, List[Any]]] = {}
    for src in table_meta.bronze_sources:
        rows = _run(cur, build_partitioned_signal_sql(src))
        src_map: Dict[str, List[Any]] = {}
        for season_val, row_cnt, max_ts, max_batch, batch_cnt in rows:
            if season_val is None or str(season_val) == "":
                continue
            src_map[str(season_val)] = [
                int(row_cnt or 0),
                str(max_ts or ""),
                str(max_batch or ""),
                int(batch_cnt or 0),
            ]
        per_source[src] = src_map

    primary_src = table_meta.bronze_sources[0]
    primary_map = per_source[primary_src]
    signals: Dict[Tuple[str, ...], runner.Signal] = {}
    for season_key in sorted(primary_map):
        combined = {
            src: per_source[src].get(season_key, [0, "", "", 0])
            for src in table_meta.bronze_sources
        }
        sig_hash = _canonical_signal_hash(combined)
        signals[(season_key,)] = (sig_hash, int(primary_map[season_key][0]))
    return signals


def fetch_unpartitioned_signal(
    cur: Any,
    table_meta: SofaScoreSilverTable,
) -> runner.Signal:
    rows = _run(cur, build_unpartitioned_signal_sql(table_meta))
    if not rows:
        return (_canonical_signal_hash([0, "", "", 0]), 0)
    row_cnt, max_ts, max_batch, batch_cnt = rows[0]
    count_int = int(row_cnt or 0)
    sig_hash = _canonical_signal_hash(
        [count_int, str(max_ts or ""), str(max_batch or ""), int(batch_cnt or 0)]
    )
    return (sig_hash, count_int)


# ---------------------------------------------------------------------------
# Transform task entrypoint
# ---------------------------------------------------------------------------


def run_sofascore_silver_transform(table_name: str, **context: Any) -> Dict[str, Any]:
    """Build one Charter §8 SofaScore Silver table via ``silver_core_runner``."""
    if table_name not in SOFASCORE_SILVER_TABLES_BY_NAME:
        raise ValueError(f"Unknown SofaScore Silver table: {table_name!r}")
    table_meta = SOFASCORE_SILVER_TABLES_BY_NAME[table_name]
    bronze_seasons, max_batch, force_rebuild, allow_shrink = _resolve_params(context)
    run_id = _dag_run_id_from_context(context)
    effective_batch = min(max_batch, table_meta.max_batch_cap)
    cfg = _build_source_config(max_batch=effective_batch)
    render_fn = lambda spec, **kw: render_sofascore_silver_sql(  # noqa: E731
        spec, sql_dir=cfg.sql_dir, **kw
    )

    with sofascore_trino_cursor() as cur:
        _ensure_schemas(cur)
        if table_meta.partition_columns:
            target_signals = fetch_partitioned_signals(cur, table_meta)
            scope_keys = [(s,) for s in bronze_seasons] if bronze_seasons else None
            if bronze_seasons:
                missing = sorted(set(bronze_seasons) - {k[0] for k in target_signals})
                if missing:
                    logger.warning(
                        "%s: requested bronze_seasons %s absent from primary Bronze source %s",
                        table_name,
                        missing,
                        table_meta.bronze_sources[0],
                    )
            rebuilt_units = runner.build_partitioned_table(
                cur,
                cfg,
                table_meta.spec,
                render_sql=render_fn,
                target_signals=target_signals,
                run_id=run_id,
                scope_keys=scope_keys,
                force_rebuild=force_rebuild,
                allow_shrink=allow_shrink,
                allow_full_wipe=allow_shrink,
                log=logger.info,
            )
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

    status = "rebuilt" if rebuilt_units > 0 else "skipped_unchanged"
    logger.info(
        "SofaScore Silver %s: status=%s rebuilt_units=%d bronze_seasons=%s",
        table_name,
        status,
        rebuilt_units,
        list(bronze_seasons),
    )
    return {
        "table": f"{SILVER_SCHEMA_FQN}.{table_name}",
        "status": status,
        "rebuilt_units": rebuilt_units,
        "bronze_seasons": list(bronze_seasons),
        "run_id": run_id,
    }


# ---------------------------------------------------------------------------
# Bronze-vs-Silver reconciliation & DQ audit counters
# ---------------------------------------------------------------------------


def _legacy_tournament_id_expr(
    *,
    include_unique_tournament_id: bool = False,
) -> str:
    cases = "\n".join(
        f"            WHEN {_sql_str(label)} THEN {_sql_str(tid)}"
        for label, tid in _LEGACY_LEAGUE_TOURNAMENT_MAP
    )
    ut_branch = (
        "\n        CASE WHEN unique_tournament_id > 0 THEN CAST(unique_tournament_id AS VARCHAR) END,"
        if include_unique_tournament_id
        else ""
    )
    return (
        "COALESCE(\n"
        "        NULLIF(TRIM(source_tournament_id), ''),"
        f"{ut_branch}\n"
        "        NULLIF(regexp_extract(COALESCE(TRIM(league), ''), '^SS-([0-9]+)$', 1), ''),\n"
        "        CASE NULLIF(TRIM(league), '')\n"
        f"{cases}\n"
        "        END\n"
        "    )"
    )


def _c2_season_where(bronze_seasons: Sequence[str], *, wm_cond: str = "") -> str:
    clauses: List[str] = []
    if bronze_seasons:
        clauses.append(f"season IN ({_sql_in(bronze_seasons)})")
    clauses.extend(("season IS NOT NULL", "season <> ''"))
    if wm_cond:
        clauses.append(wm_cond)
    return "\n  AND ".join(clauses)


def build_bronze_reconciliation_sql(
    table_name: str,
    *,
    bronze_seasons: Sequence[str] = (),
    max_ingested_at_utc: Optional[str] = None,
    as_of_utc: Optional[str] = None,
) -> str:
    """Build Bronze expected distinct-PK count SQL matching C2/C3 templates 1:1."""
    if table_name not in SOFASCORE_SILVER_TABLES_BY_NAME:
        raise ValueError(f"Unknown SofaScore Silver table: {table_name!r}")
    if as_of_utc is not None and max_ingested_at_utc is not None:
        raise ValueError("Cannot specify both as_of_utc and max_ingested_at_utc")
    seasons = normalize_bronze_seasons(list(bronze_seasons)) if bronze_seasons else ()
    as_of_clause = (
        f" FOR TIMESTAMP AS OF {_format_utc_timestamp_literal(as_of_utc, with_timezone=True)}"
        if as_of_utc is not None
        else ""
    )

    def _bronze_from(tbl: str) -> str:
        return f"{SILVER_CATALOG}.{BRONZE_SCHEMA}.{tbl}{as_of_clause}"

    wm_cond = ""
    if max_ingested_at_utc is not None:
        ts_lit = _format_utc_timestamp_literal(max_ingested_at_utc)
        if table_name == "sofascore_match_player_heatmaps":
            wm_cond = f"CAST(AT_TIMEZONE(_ingested_at, 'UTC') AS TIMESTAMP(6)) <= {ts_lit}"
        else:
            wm_cond = f"_ingested_at <= {ts_lit}"
    c2_where = _c2_season_where(seasons, wm_cond=wm_cond)
    gb_where = "    WHERE season IS NOT NULL\n      AND TRIM(season) <> ''" + (
        f"\n      AND {wm_cond}" if wm_cond else ""
    )

    # ---- Group A (11 partitioned tables) ---------------------------------
    if table_name == "sofascore_schedule":
        return (
            "SELECT COUNT(DISTINCT ROW(season, game_id)) AS expected_rows\n"
            f"FROM {_bronze_from('sofascore_schedule')}\n"
            f"WHERE {c2_where}\n"
            "  AND game_id IS NOT NULL"
        )
    if table_name == "sofascore_matches":
        return (
            "SELECT COUNT(DISTINCT ROW(bronze_season, resolved_match_id)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            "        season AS bronze_season,\n"
            "        COALESCE(TRY_CAST(NULLIF(TRIM(match_id), '') AS BIGINT), id) AS resolved_match_id\n"
            f"    FROM {_bronze_from('sofascore_events')}\n"
            f"    WHERE {c2_where}\n"
            ") s\n"
            "WHERE bronze_season IS NOT NULL\n"
            "  AND resolved_match_id IS NOT NULL"
        )
    if table_name == "sofascore_match_teams":
        return (
            "SELECT COUNT(DISTINCT ROW(bronze_season, resolved_match_id, resolved_team_side)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            "        season AS bronze_season,\n"
            "        TRY_CAST(NULLIF(TRIM(match_id), '') AS BIGINT) AS resolved_match_id,\n"
            "        NULLIF(TRIM(team_side), '') AS resolved_team_side\n"
            f"    FROM {_bronze_from('sofascore_event_participants')}\n"
            f"    WHERE {c2_where}\n"
            ") s\n"
            "WHERE bronze_season IS NOT NULL\n"
            "  AND resolved_match_id IS NOT NULL\n"
            "  AND resolved_team_side IS NOT NULL"
        )
    if table_name == "sofascore_match_lineups":
        return (
            "SELECT COUNT(DISTINCT ROW(bronze_season, resolved_match_id, resolved_player_id)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            "        season AS bronze_season,\n"
            "        TRY_CAST(NULLIF(TRIM(match_id), '') AS BIGINT) AS resolved_match_id,\n"
            "        TRY_CAST(NULLIF(TRIM(player_id), '') AS BIGINT) AS resolved_player_id\n"
            f"    FROM {_bronze_from('sofascore_lineups')}\n"
            f"    WHERE {c2_where}\n"
            ") s\n"
            "WHERE bronze_season IS NOT NULL\n"
            "  AND resolved_match_id IS NOT NULL\n"
            "  AND resolved_player_id IS NOT NULL"
        )
    if table_name == "sofascore_match_lineup_meta":
        return (
            "SELECT COUNT(DISTINCT ROW(bronze_season, resolved_match_id, resolved_team_side)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            "        season AS bronze_season,\n"
            "        TRY_CAST(NULLIF(TRIM(match_id), '') AS BIGINT) AS resolved_match_id,\n"
            "        NULLIF(TRIM(team_side), '') AS resolved_team_side\n"
            f"    FROM {_bronze_from('sofascore_lineups')}\n"
            f"    WHERE {c2_where}\n"
            ") s\n"
            "WHERE bronze_season IS NOT NULL\n"
            "  AND resolved_match_id IS NOT NULL\n"
            "  AND resolved_team_side IS NOT NULL"
        )
    if table_name == "sofascore_match_player_stats":
        return (
            "SELECT COUNT(DISTINCT ROW(bronze_season, resolved_match_id, resolved_player_id)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            "        season AS bronze_season,\n"
            "        TRY_CAST(NULLIF(TRIM(match_id), '') AS BIGINT) AS resolved_match_id,\n"
            "        TRY_CAST(NULLIF(TRIM(player_id), '') AS BIGINT) AS resolved_player_id\n"
            f"    FROM {_bronze_from('sofascore_event_player_stats')}\n"
            f"    WHERE {c2_where}\n"
            ") s\n"
            "WHERE bronze_season IS NOT NULL\n"
            "  AND resolved_match_id IS NOT NULL\n"
            "  AND resolved_player_id IS NOT NULL"
        )
    if table_name == "sofascore_match_team_stats":
        return (
            "SELECT COUNT(DISTINCT ROW(bronze_season, resolved_match_id, resolved_period, resolved_stat_group, resolved_stat_key)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            "        season AS bronze_season,\n"
            "        TRY_CAST(NULLIF(TRIM(match_id), '') AS BIGINT) AS resolved_match_id,\n"
            "        NULLIF(TRIM(period), '') AS resolved_period,\n"
            "        NULLIF(TRIM(stat_group), '') AS resolved_stat_group,\n"
            "        COALESCE(\n"
            "            NULLIF(TRIM(statistic_key), ''),\n"
            "            NULLIF(TRIM(stat_key), ''),\n"
            "            NULLIF(TRIM(\"key\"), ''),\n"
            "            NULLIF(TRIM(statistics_type), ''),\n"
            "            NULLIF(TRIM(stat_name), ''),\n"
            "            NULLIF(TRIM(name), '')\n"
            "        ) AS resolved_stat_key\n"
            f"    FROM {_bronze_from('sofascore_match_stats')}\n"
            f"    WHERE {c2_where}\n"
            ") s\n"
            "WHERE bronze_season IS NOT NULL\n"
            "  AND resolved_match_id IS NOT NULL\n"
            "  AND resolved_period IS NOT NULL\n"
            "  AND resolved_stat_group IS NOT NULL\n"
            "  AND resolved_stat_key IS NOT NULL"
        )
    if table_name == "sofascore_match_incidents":
        return (
            "SELECT COUNT(DISTINCT ROW(bronze_season, resolved_match_id, resolved_incident_id)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            "        season AS bronze_season,\n"
            "        TRY_CAST(NULLIF(TRIM(match_id), '') AS BIGINT) AS resolved_match_id,\n"
            "        NULLIF(TRIM(incident_id), '') AS resolved_incident_id\n"
            f"    FROM {_bronze_from('sofascore_incidents')}\n"
            f"    WHERE {c2_where}\n"
            ") s\n"
            "WHERE bronze_season IS NOT NULL\n"
            "  AND resolved_match_id IS NOT NULL\n"
            "  AND resolved_incident_id IS NOT NULL"
        )
    if table_name == "sofascore_match_shots":
        return (
            "SELECT COUNT(DISTINCT ROW(bronze_season, resolved_match_id, resolved_shot_id)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            "        season AS bronze_season,\n"
            "        TRY_CAST(NULLIF(TRIM(match_id), '') AS BIGINT) AS resolved_match_id,\n"
            "        NULLIF(TRIM(shot_id), '') AS resolved_shot_id\n"
            f"    FROM {_bronze_from('sofascore_event_shotmap')}\n"
            f"    WHERE {c2_where}\n"
            ") s\n"
            "WHERE bronze_season IS NOT NULL\n"
            "  AND resolved_match_id IS NOT NULL\n"
            "  AND resolved_shot_id IS NOT NULL"
        )
    if table_name == "sofascore_match_venues":
        return (
            "SELECT COUNT(DISTINCT ROW(season, game_id)) AS expected_rows\n"
            f"FROM {_bronze_from('sofascore_venue')}\n"
            f"WHERE {c2_where}\n"
            "  AND game_id IS NOT NULL"
        )
    if table_name == "sofascore_match_player_heatmaps":
        return (
            "SELECT COUNT(DISTINCT ROW(bronze_season, resolved_match_id, resolved_player_id)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            "        season AS bronze_season,\n"
            "        TRY_CAST(NULLIF(TRIM(match_id), '') AS BIGINT) AS resolved_match_id,\n"
            "        TRY_CAST(NULLIF(TRIM(player_id), '') AS BIGINT) AS resolved_player_id\n"
            f"    FROM {_bronze_from('sofascore_player_heatmaps')}\n"
            f"    WHERE {c2_where}\n"
            ") s\n"
            "WHERE bronze_season IS NOT NULL\n"
            "  AND resolved_match_id IS NOT NULL\n"
            "  AND resolved_player_id IS NOT NULL"
        )

    # ---- Group B (7 unpartitioned tables) --------------------------------
    tid_expr = _legacy_tournament_id_expr(include_unique_tournament_id=False)
    if table_name == "sofascore_standings":
        return (
            "SELECT COUNT(DISTINCT ROW(resolved_league, bronze_season, resolved_standing_group, resolved_team_key)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            f"        COALESCE(NULLIF(TRIM(league), ''), 'SS-' || {tid_expr}, 'UNKNOWN') AS resolved_league,\n"
            "        season AS bronze_season,\n"
            "        COALESCE(NULLIF(TRIM(\"group\"), ''), '__total__') AS resolved_standing_group,\n"
            "        COALESCE(NULLIF(TRIM(team_id), ''), NULLIF(TRIM(team), '')) AS resolved_team_key\n"
            f"    FROM {_bronze_from('sofascore_league_table')}\n"
            f"{gb_where}\n"
            ") s\n"
            "WHERE resolved_league IS NOT NULL\n"
            "  AND bronze_season IS NOT NULL\n"
            "  AND resolved_standing_group IS NOT NULL\n"
            "  AND resolved_team_key IS NOT NULL"
        )
    if table_name == "sofascore_rounds":
        return (
            "SELECT COUNT(DISTINCT ROW(resolved_source_tournament_id, resolved_source_season_id, resolved_round_id)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            f"        {tid_expr} AS resolved_source_tournament_id,\n"
            "        NULLIF(TRIM(source_season_id), '') AS resolved_source_season_id,\n"
            "        NULLIF(TRIM(round_id), '') AS resolved_round_id\n"
            f"    FROM {_bronze_from('sofascore_rounds')}\n"
            f"{gb_where}\n"
            ") s\n"
            "WHERE resolved_source_tournament_id IS NOT NULL\n"
            "  AND resolved_source_season_id IS NOT NULL\n"
            "  AND resolved_round_id IS NOT NULL"
        )
    if table_name == "sofascore_cup_trees":
        return (
            "SELECT COUNT(DISTINCT ROW(resolved_source_tournament_id, resolved_source_season_id, resolved_cup_tree_id, resolved_node_id)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            f"        {tid_expr} AS resolved_source_tournament_id,\n"
            "        NULLIF(TRIM(source_season_id), '') AS resolved_source_season_id,\n"
            "        NULLIF(TRIM(cup_tree_id), '') AS resolved_cup_tree_id,\n"
            "        NULLIF(TRIM(node_id), '') AS resolved_node_id\n"
            f"    FROM {_bronze_from('sofascore_cup_trees')}\n"
            f"{gb_where}\n"
            ") s\n"
            "WHERE resolved_source_tournament_id IS NOT NULL\n"
            "  AND resolved_source_season_id IS NOT NULL\n"
            "  AND resolved_cup_tree_id IS NOT NULL\n"
            "  AND resolved_node_id IS NOT NULL"
        )
    if table_name == "sofascore_season_teams":
        return (
            "SELECT COUNT(DISTINCT ROW(resolved_source_tournament_id, resolved_source_season_id, resolved_team_id)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            f"        {tid_expr} AS resolved_source_tournament_id,\n"
            "        NULLIF(TRIM(source_season_id), '') AS resolved_source_season_id,\n"
            "        COALESCE(\n"
            "            CASE WHEN REGEXP_LIKE(TRIM(team_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(team_id) AS BIGINT) END,\n"
            "            id\n"
            "        ) AS resolved_team_id\n"
            f"    FROM {_bronze_from('sofascore_participants')}\n"
            f"{gb_where}\n"
            ") s\n"
            "WHERE resolved_source_tournament_id IS NOT NULL\n"
            "  AND resolved_source_season_id IS NOT NULL\n"
            "  AND resolved_team_id IS NOT NULL"
        )
    if table_name == "sofascore_player_season_stats":
        pss_tid_expr = _legacy_tournament_id_expr(include_unique_tournament_id=True)
        return (
            "SELECT COUNT(DISTINCT ROW(resolved_source_tournament_id, resolved_source_season_id, resolved_player_id)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            f"        {pss_tid_expr} AS resolved_source_tournament_id,\n"
            "        COALESCE(\n"
            "            NULLIF(TRIM(source_season_id), ''),\n"
            "            CASE WHEN sofascore_season_id > 0 THEN CAST(sofascore_season_id AS VARCHAR) END\n"
            "        ) AS resolved_source_season_id,\n"
            "        CASE WHEN REGEXP_LIKE(TRIM(player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(player_id) AS BIGINT) END AS resolved_player_id\n"
            f"    FROM {_bronze_from('sofascore_player_season_stats')}\n"
            f"{gb_where}\n"
            "      AND COALESCE(NULLIF(LOWER(TRIM(\"type\")), ''), 'overall') = 'overall'\n"
            ") s\n"
            "WHERE resolved_source_tournament_id IS NOT NULL\n"
            "  AND resolved_source_season_id IS NOT NULL\n"
            "  AND resolved_player_id IS NOT NULL"
        )
    if table_name == "sofascore_player_profiles":
        return (
            "SELECT COUNT(DISTINCT ROW(resolved_league, bronze_season, resolved_player_id)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            f"        COALESCE(NULLIF(TRIM(league), ''), 'SS-' || {tid_expr}, 'UNKNOWN') AS resolved_league,\n"
            "        season AS bronze_season,\n"
            "        CASE WHEN REGEXP_LIKE(TRIM(player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(player_id) AS BIGINT) END AS resolved_player_id\n"
            f"    FROM {_bronze_from('sofascore_player_profile')}\n"
            f"{gb_where}\n"
            ") s\n"
            "WHERE resolved_league IS NOT NULL\n"
            "  AND bronze_season IS NOT NULL\n"
            "  AND resolved_player_id IS NOT NULL"
        )
    if table_name == "sofascore_referee_profiles":
        return (
            "SELECT COUNT(DISTINCT ROW(resolved_source_tournament_id, resolved_source_season_id, resolved_requested_referee_id)) AS expected_rows\n"
            "FROM (\n"
            "    SELECT\n"
            f"        {tid_expr} AS resolved_source_tournament_id,\n"
            "        NULLIF(TRIM(source_season_id), '') AS resolved_source_season_id,\n"
            "        CASE WHEN REGEXP_LIKE(TRIM(requested_referee_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(requested_referee_id) AS BIGINT) END AS resolved_requested_referee_id\n"
            f"    FROM {_bronze_from('sofascore_referee_profile')}\n"
            f"{gb_where}\n"
            ") s\n"
            "WHERE resolved_source_tournament_id IS NOT NULL\n"
            "  AND resolved_source_season_id IS NOT NULL\n"
            "  AND resolved_requested_referee_id IS NOT NULL"
        )

    raise AssertionError(f"Unhandled table in Bronze reconciliation: {table_name}")


def build_silver_table_reconciliation_sql(
    table_meta: SofaScoreSilverTable,
    *,
    bronze_seasons: Sequence[str] = (),
) -> str:
    """Build per-table Silver reconciliation SQL (row count, distinct PKs, NULL PKs/ts)."""
    _validate_identifier(table_meta.table_name, "table")
    for col in table_meta.natural_key:
        _validate_identifier(col, "column")
    distinct_expr = (
        f"COUNT(DISTINCT {table_meta.natural_key[0]})"
        if len(table_meta.natural_key) == 1
        else f"COUNT(DISTINCT ROW({', '.join(table_meta.natural_key)}))"
    )
    null_pk_cond = " OR ".join(f"{col} IS NULL" for col in table_meta.natural_key)
    where_clause = ""
    if table_meta.partition_columns and bronze_seasons:
        where_clause = f"\nWHERE bronze_season IN ({_sql_in(bronze_seasons)})"
    return (
        "SELECT\n"
        "    COUNT(*) AS silver_rows,\n"
        f"    {distinct_expr} AS distinct_pk_rows,\n"
        f"    COUNT_IF({null_pk_cond}) AS null_pk_rows,\n"
        "    COUNT_IF(_silver_created_at IS NULL) AS null_created_at_rows\n"
        f"FROM {SILVER_SCHEMA_FQN}.{table_meta.table_name}{where_clause}"
    )


def _run_wave_with_oom_split(
    cur: Any,
    seasons: Sequence[str],
    wave_size: int,
    fn: Callable[[Sequence[str]], Tuple[int, ...]],
) -> Tuple[int, ...]:
    """Evaluate an additive per-season query in waves, halving on Trino OOM."""
    if not seasons:
        return ()

    def _eval(chunk: Sequence[str]) -> Tuple[int, ...]:
        try:
            return fn(chunk)
        except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
            if len(chunk) <= 1 or not runner._is_memory_error(exc):
                raise
            half = len(chunk) // 2
            logger.warning(
                "SofaScore Silver reconciliation hit memory limit on %d seasons, splitting in half",
                len(chunk),
            )
            left = _eval(chunk[:half])
            right = _eval(chunk[half:])
            return tuple(a + b for a, b in zip(left, right))

    totals: Optional[List[int]] = None
    step = max(1, int(wave_size))
    for start in range(0, len(seasons), step):
        part = _eval(seasons[start:start + step])
        if totals is None:
            totals = list(part)
        else:
            for idx, val in enumerate(part):
                totals[idx] += val
    return tuple(totals or ())


def _collect_table_seasons(
    cur: Any,
    table_meta: SofaScoreSilverTable,
    *,
    scoped_seasons: Sequence[str],
) -> List[str]:
    if scoped_seasons:
        return list(scoped_seasons)
    primary_bronze = table_meta.bronze_sources[0]
    b_rows = _run(
        cur,
        f"SELECT DISTINCT season FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.{primary_bronze} "
        "WHERE season IS NOT NULL AND season <> ''",
    )
    s_rows = _run(
        cur,
        f"SELECT DISTINCT bronze_season FROM {SILVER_SCHEMA_FQN}.{table_meta.table_name} "
        "WHERE bronze_season IS NOT NULL AND bronze_season <> ''",
    )
    seasons = {str(r[0]) for r in (*b_rows, *s_rows) if r and r[0] is not None and str(r[0]) != ""}
    return sorted(seasons)


def build_audit_counters_queries(
    *,
    bronze_seasons: Sequence[str] = (),
) -> Dict[str, str]:
    """Return SQL queries for the four explicit #2830 Silver audit counters."""
    where_season = (
        f"WHERE bronze_season IN ({_sql_in(bronze_seasons)})"
        if bronze_seasons
        else ""
    )
    join_season_on = (
        f"\n AND m.bronze_season IN ({_sql_in(bronze_seasons)})"
        if bronze_seasons
        else ""
    )
    where_p = (
        f"WHERE p.bronze_season IN ({_sql_in(bronze_seasons)})\n  AND m.match_id IS NULL"
        if bronze_seasons
        else "WHERE m.match_id IS NULL"
    )
    return {
        "legacy_orphan_player_stats": (
            "SELECT\n"
            "    COUNT(*) AS orphan_rows,\n"
            "    COUNT(DISTINCT ROW(p.bronze_season, p.match_id)) AS orphan_matches\n"
            f"FROM {SILVER_SCHEMA_FQN}.sofascore_match_player_stats p\n"
            f"LEFT JOIN {SILVER_SCHEMA_FQN}.sofascore_matches m\n"
            "  ON m.bronze_season = p.bronze_season\n"
            f" AND m.match_id = p.match_id{join_season_on}\n"
            f"{where_p}"
        ),
        "player_ratings_fallback": (
            "SELECT\n"
            "    COUNT_IF(rating_source = 'event_player_stats') AS event_player_stats_rows,\n"
            "    COUNT_IF(rating_source = 'player_ratings') AS player_ratings_rows,\n"
            "    COUNT_IF(rating_source = 'none' OR rating_source IS NULL) AS none_rows\n"
            f"FROM {SILVER_SCHEMA_FQN}.sofascore_match_player_stats"
            + (f"\n{where_season}" if where_season else "")
        ),
        "matches_implausible_kickoff": (
            "SELECT COUNT_IF(NOT kickoff_time_plausible) AS implausible_rows\n"
            f"FROM {SILVER_SCHEMA_FQN}.sofascore_matches"
            + (f"\n{where_season}" if where_season else "")
        ),
        "schedule_implausible_kickoff": (
            "SELECT COUNT_IF(NOT kickoff_time_plausible) AS implausible_rows\n"
            f"FROM {SILVER_SCHEMA_FQN}.sofascore_schedule"
            + (f"\n{where_season}" if where_season else "")
        ),
        "heatmaps_status_breakdown": (
            "SELECT\n"
            "    COUNT_IF(status = 'ok') AS ok_rows,\n"
            "    COUNT_IF(status = 'empty') AS empty_rows,\n"
            "    COUNT_IF(status = 'not_found') AS not_found_rows,\n"
            "    COUNT_IF(status NOT IN ('ok', 'empty', 'not_found') OR status IS NULL) AS other_rows\n"
            f"FROM {SILVER_SCHEMA_FQN}.sofascore_match_player_heatmaps"
            + (f"\n{where_season}" if where_season else "")
        ),
    }


def _collect_audit_counters(
    cur: Any,
    *,
    bronze_seasons: Sequence[str],
    max_batch: int,
    player_stats_seasons: Sequence[str],
) -> Dict[str, Any]:
    orphan_seasons = list(bronze_seasons) if bronze_seasons else list(player_stats_seasons)
    if orphan_seasons:
        orphan_rows, orphan_matches = _run_wave_with_oom_split(
            cur,
            orphan_seasons,
            min(max_batch, HEAVY_TABLE_MAX_PARTITIONS_PER_BATCH),
            lambda chunk: tuple(
                int(x or 0)
                for x in (
                    _run(cur, build_audit_counters_queries(bronze_seasons=chunk)["legacy_orphan_player_stats"])
                    or [(0, 0)]
                )[0]
            ),
        )
    else:
        orphan_rows, orphan_matches = (0, 0)

    queries = build_audit_counters_queries(bronze_seasons=bronze_seasons)
    rf_rows = _run(cur, queries["player_ratings_fallback"]) or [(0, 0, 0)]
    mk_rows = _run(cur, queries["matches_implausible_kickoff"]) or [(0,)]
    sk_rows = _run(cur, queries["schedule_implausible_kickoff"]) or [(0,)]
    hm_rows = _run(cur, queries["heatmaps_status_breakdown"]) or [(0, 0, 0, 0)]

    return {
        "legacy_orphan_player_stats": {
            "orphan_rows": int(orphan_rows),
            "orphan_matches": int(orphan_matches),
        },
        "player_ratings_fallback": {
            "event_player_stats": int(rf_rows[0][0] or 0),
            "player_ratings": int(rf_rows[0][1] or 0),
            "none": int(rf_rows[0][2] or 0),
        },
        "implausible_kickoff_dates": {
            "matches_implausible": int(mk_rows[0][0] or 0),
            "schedule_implausible": int(sk_rows[0][0] or 0),
        },
        "heatmaps_status_breakdown": {
            "ok": int(hm_rows[0][0] or 0),
            "empty": int(hm_rows[0][1] or 0),
            "not_found": int(hm_rows[0][2] or 0),
            "other": int(hm_rows[0][3] or 0),
        },
    }


def _normalize_utc_watermark(raw: Any) -> Optional[str]:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        dt = raw.astimezone(timezone.utc) if raw.tzinfo is not None else raw.replace(tzinfo=timezone.utc)
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    val = str(raw).strip()
    if not val:
        return None
    val = val.removesuffix("Z").split("+")[0].strip()
    if "." in val:
        head, frac = val.split(".", 1)
        val = f"{head}.{frac[:6]}"
    if not _UTC_TS_RE.fullmatch(val):
        return None
    return val


def _query_silver_min_created_at_utc(
    cur: Any,
    table_name: str,
    *,
    season: Optional[str] = None,
) -> Optional[str]:
    _validate_identifier(table_name, "table")
    where_sql = f" WHERE bronze_season = {_sql_str(season)}" if season is not None else ""
    rows = _run(
        cur,
        "SELECT CAST(CAST(AT_TIMEZONE(MIN(_silver_created_at), 'UTC') AS TIMESTAMP(6)) AS VARCHAR) "
        f"FROM {SILVER_SCHEMA_FQN}.{table_name}{where_sql}",
    )
    raw = rows[0][0] if rows and rows[0] else None
    return _normalize_utc_watermark(raw)


def _resolve_new_season_watermark_utc(
    cur: Any,
    table_meta: SofaScoreSilverTable,
    *,
    context: Optional[Mapping[str, Any]] = None,
) -> Optional[str]:
    """Resolve current-run transform watermark for a brand-new concurrent Bronze season."""
    ctx = context or {}
    dag_run = ctx.get("dag_run")
    get_ti = getattr(dag_run, "get_task_instance", None) if dag_run is not None else None
    if callable(get_ti):
        for tid in (f"silver_transforms.{table_meta.task_id}", table_meta.task_id):
            try:
                ti = get_ti(tid)
            except Exception as exc:  # noqa: BLE001
                logger.debug(
                    "Unable to read task_instance start_date for %s (%s): %s",
                    table_meta.table_name,
                    tid,
                    exc,
                )
                continue
            wm = _normalize_utc_watermark(getattr(ti, "start_date", None))
            if wm:
                return wm

    run_id = _explicit_dag_run_id(ctx)
    if not run_id:
        return None
    _validate_identifier(table_meta.table_name, "table")
    rows = _run(
        cur,
        "SELECT CAST(MIN(built_at) AS VARCHAR) "
        f"FROM {BUILD_STATE_TABLE} "
        f"WHERE table_name = {_sql_str(table_meta.table_name)} "
        f"AND run_id = {_sql_str(run_id)}",
    )
    raw = rows[0][0] if rows and rows[0] else None
    return _normalize_utc_watermark(raw)


def _is_iceberg_time_travel_unavailable(exc: Exception) -> bool:
    msg = str(exc).lower()
    if "time travel" in msg or "version history" in msg or "no valid snapshot" in msg:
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
    bronze_seasons: Sequence[str] = (),
    watermark_utc: str,
) -> int:
    try:
        rows = _run(
            cur,
            build_bronze_reconciliation_sql(
                table_name,
                bronze_seasons=bronze_seasons,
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
                bronze_seasons=bronze_seasons,
                max_ingested_at_utc=watermark_utc,
            ),
        )
    rows = rows or [(0,)]
    return int(rows[0][0] or 0)


def _verify_concurrent_bronze_delta(
    cur: Any,
    table_meta: SofaScoreSilverTable,
    *,
    seasons: Sequence[str],
    silver_count: int,
    expected_bronze: int,
    context: Optional[Mapping[str, Any]] = None,
) -> Optional[int]:
    """Verify ``silver_count < expected_bronze`` came only from appends/rewrites after CTAS started."""
    if not table_meta.partition_columns:
        wm = _query_silver_min_created_at_utc(cur, table_meta.table_name)
        if not wm:
            return None
        if silver_count == _query_bronze_expected_at_watermark(
            cur, table_meta.table_name, watermark_utc=wm
        ):
            return expected_bronze - silver_count
        return None

    new_season_wm_resolved = False
    new_season_wm: Optional[str] = None

    for season in seasons:
        b_rows = _run(
            cur,
            build_bronze_reconciliation_sql(table_meta.table_name, bronze_seasons=[season]),
        ) or [(0,)]
        s_rows = _run(
            cur,
            build_silver_table_reconciliation_sql(table_meta, bronze_seasons=[season]),
        ) or [(0, 0, 0, 0)]
        b_s = int(b_rows[0][0] or 0)
        s_s = int(s_rows[0][0] or 0)
        if s_s == b_s:
            continue
        if s_s > b_s:
            return None
        wm = _query_silver_min_created_at_utc(cur, table_meta.table_name, season=season)
        if not wm:
            if s_s != 0:
                return None
            if not new_season_wm_resolved:
                new_season_wm = _resolve_new_season_watermark_utc(
                    cur, table_meta, context=context
                )
                new_season_wm_resolved = True
            wm = new_season_wm
            if not wm:
                return None
        if s_s != _query_bronze_expected_at_watermark(
            cur,
            table_meta.table_name,
            bronze_seasons=[season],
            watermark_utc=wm,
        ):
            return None
    return expected_bronze - silver_count


def reconcile_sofascore_silver_with_bronze(**context: Any) -> Dict[str, Any]:
    """Verify 18/18 Bronze parity, 0 duplicate/NULL PKs, and record audit counters."""
    bronze_seasons, max_batch, _, _ = _resolve_params(context)
    problems: List[str] = []
    report: Dict[str, Dict[str, int]] = {}
    player_stats_seasons: List[str] = []

    with sofascore_trino_cursor() as cur:
        for table_meta in SOFASCORE_SILVER_TABLES:
            table_name = table_meta.table_name
            seasons: List[str] = []
            leaked_empty_season = 0
            if table_meta.partition_columns:
                null_season_rows = _run(
                    cur,
                    f"SELECT COUNT_IF(bronze_season IS NULL OR bronze_season = '') "
                    f"FROM {SILVER_SCHEMA_FQN}.{table_name}",
                )
                leaked_empty_season = int((null_season_rows[0][0] if null_season_rows else 0) or 0)

                seasons = _collect_table_seasons(cur, table_meta, scoped_seasons=bronze_seasons)
                if table_name == "sofascore_match_player_stats":
                    player_stats_seasons = list(seasons)
                if seasons:
                    wave_cap = min(max_batch, table_meta.max_batch_cap)

                    def _eval_chunk(chunk: Sequence[str], _meta=table_meta) -> Tuple[int, int, int, int, int]:
                        b_rows = _run(
                            cur,
                            build_bronze_reconciliation_sql(_meta.table_name, bronze_seasons=chunk),
                        ) or [(0,)]
                        s_rows = _run(
                            cur,
                            build_silver_table_reconciliation_sql(_meta, bronze_seasons=chunk),
                        ) or [(0, 0, 0, 0)]
                        return (
                            int(b_rows[0][0] or 0),
                            int(s_rows[0][0] or 0),
                            int(s_rows[0][1] or 0),
                            int(s_rows[0][2] or 0),
                            int(s_rows[0][3] or 0),
                        )

                    expected_bronze, silver_count, distinct_keys, null_pks, null_created = _run_wave_with_oom_split(
                        cur, seasons, wave_cap, _eval_chunk,
                    )
                else:
                    expected_bronze, silver_count, distinct_keys, null_pks, null_created = (0, 0, 0, 0, 0)
                null_pks += leaked_empty_season
                silver_count += leaked_empty_season
            else:
                b_rows = _run(cur, build_bronze_reconciliation_sql(table_name)) or [(0,)]
                s_rows = _run(cur, build_silver_table_reconciliation_sql(table_meta)) or [(0, 0, 0, 0)]
                expected_bronze = int(b_rows[0][0] or 0)
                silver_count = int(s_rows[0][0] or 0)
                distinct_keys = int(s_rows[0][1] or 0)
                null_pks = int(s_rows[0][2] or 0)
                null_created = int(s_rows[0][3] or 0)

            report[table_name] = {
                "silver_rows": silver_count,
                "expected_bronze_rows": expected_bronze,
                "distinct_pk_rows": distinct_keys,
                "null_pk_rows": null_pks,
                "null_created_at_rows": null_created,
            }

            if (table_meta.is_anchor or not bronze_seasons) and silver_count <= 0:
                problems.append(f"{table_name}: silver has 0 rows (expected > 0)")
            if silver_count != expected_bronze:
                delta: Optional[int] = None
                if silver_count < expected_bronze and leaked_empty_season == 0:
                    delta = _verify_concurrent_bronze_delta(
                        cur,
                        table_meta,
                        seasons=seasons,
                        silver_count=silver_count,
                        expected_bronze=expected_bronze,
                        context=context,
                    )
                if delta is not None:
                    report[table_name]["concurrent_bronze_delta"] = delta
                    logger.info(
                        "SofaScore Silver %s reconciled at build watermark (%d rows; +%d concurrent Bronze row(s) ingested after Silver CTAS started)",
                        table_name,
                        silver_count,
                        delta,
                    )
                else:
                    problems.append(
                        f"{table_name}: silver_rows={silver_count} != expected_bronze_rows={expected_bronze}"
                    )
            if distinct_keys != silver_count:
                problems.append(
                    f"{table_name}: duplicate natural keys detected "
                    f"(silver_rows={silver_count}, distinct_pk_rows={distinct_keys})"
                )
            if null_pks > 0:
                problems.append(f"{table_name}: {null_pks} row(s) with NULL natural key")
            if null_created > 0:
                problems.append(f"{table_name}: {null_created} row(s) with NULL _silver_created_at")

        audit_counters = _collect_audit_counters(
            cur,
            bronze_seasons=bronze_seasons,
            max_batch=max_batch,
            player_stats_seasons=player_stats_seasons,
        )

    logger.info("SofaScore Silver reconciliation summary: %s", report)
    logger.info("SofaScore Silver audit counters: %s", audit_counters)
    if problems:
        _raise_task_error("SofaScore Silver reconciliation failed: " + "; ".join(problems))

    return {
        "status": "success",
        "bronze_seasons": list(bronze_seasons),
        "tables": report,
        "audit_counters": audit_counters,
    }


# ---------------------------------------------------------------------------
# Match revision_log: track date/kickoff, score & status revisions
# ---------------------------------------------------------------------------


def match_snapshot_ddl() -> str:
    return f"""CREATE TABLE IF NOT EXISTS {MATCH_SNAPSHOT_TABLE} (
    bronze_season VARCHAR,
    match_id BIGINT,
    match_date DATE,
    kickoff_at_utc TIMESTAMP(6),
    status_code INTEGER,
    status_type VARCHAR,
    status_description VARCHAR,
    winner_code INTEGER,
    is_awarded BOOLEAN,
    home_score_current INTEGER,
    away_score_current INTEGER,
    home_score_display INTEGER,
    away_score_display INTEGER,
    home_score_normaltime INTEGER,
    away_score_normaltime INTEGER,
    home_score_penalties INTEGER,
    away_score_penalties INTEGER,
    snapshot_dag_run_id VARCHAR,
    snapshotted_at TIMESTAMP(6) WITH TIME ZONE
) WITH (format = 'PARQUET')""".strip()


def match_revision_log_ddl() -> str:
    return f"""CREATE TABLE IF NOT EXISTS {MATCH_REVISION_LOG_TABLE} (
    dag_run_id VARCHAR,
    bronze_season VARCHAR,
    match_id BIGINT,
    change_kind VARCHAR,
    prev_match_date DATE,
    new_match_date DATE,
    prev_kickoff_at_utc TIMESTAMP(6),
    new_kickoff_at_utc TIMESTAMP(6),
    prev_status_code INTEGER,
    new_status_code INTEGER,
    prev_status_type VARCHAR,
    new_status_type VARCHAR,
    prev_status_description VARCHAR,
    new_status_description VARCHAR,
    prev_winner_code INTEGER,
    new_winner_code INTEGER,
    prev_is_awarded BOOLEAN,
    new_is_awarded BOOLEAN,
    prev_home_score_current INTEGER,
    new_home_score_current INTEGER,
    prev_away_score_current INTEGER,
    new_away_score_current INTEGER,
    prev_home_score_display INTEGER,
    new_home_score_display INTEGER,
    prev_away_score_display INTEGER,
    new_away_score_display INTEGER,
    prev_home_score_normaltime INTEGER,
    new_home_score_normaltime INTEGER,
    prev_away_score_normaltime INTEGER,
    new_away_score_normaltime INTEGER,
    prev_home_score_penalties INTEGER,
    new_home_score_penalties INTEGER,
    prev_away_score_penalties INTEGER,
    new_away_score_penalties INTEGER,
    recorded_at TIMESTAMP(6) WITH TIME ZONE
) WITH (format = 'PARQUET')""".strip()


_DATE_DIFF_COND = (
    "(cur.match_date IS DISTINCT FROM prev.match_date "
    "OR cur.kickoff_at_utc IS DISTINCT FROM prev.kickoff_at_utc)"
)
_SCORE_DIFF_COND = (
    "(cur.home_score_current IS DISTINCT FROM prev.home_score_current "
    "OR cur.away_score_current IS DISTINCT FROM prev.away_score_current "
    "OR cur.home_score_display IS DISTINCT FROM prev.home_score_display "
    "OR cur.away_score_display IS DISTINCT FROM prev.away_score_display "
    "OR cur.home_score_normaltime IS DISTINCT FROM prev.home_score_normaltime "
    "OR cur.away_score_normaltime IS DISTINCT FROM prev.away_score_normaltime "
    "OR cur.home_score_penalties IS DISTINCT FROM prev.home_score_penalties "
    "OR cur.away_score_penalties IS DISTINCT FROM prev.away_score_penalties)"
)
_STATUS_DIFF_COND = (
    "(cur.status_code IS DISTINCT FROM prev.status_code "
    "OR cur.status_type IS DISTINCT FROM prev.status_type "
    "OR cur.status_description IS DISTINCT FROM prev.status_description "
    "OR cur.winner_code IS DISTINCT FROM prev.winner_code "
    "OR cur.is_awarded IS DISTINCT FROM prev.is_awarded)"
)


def build_revision_log_insert_sql(
    *,
    dag_run_id: str,
    bronze_seasons: Sequence[str] = (),
) -> str:
    where_season = (
        f"\n  AND cur.bronze_season IN ({_sql_in(bronze_seasons)})"
        if bronze_seasons
        else ""
    )
    return f"""INSERT INTO {MATCH_REVISION_LOG_TABLE} (
    dag_run_id,
    bronze_season,
    match_id,
    change_kind,
    prev_match_date,
    new_match_date,
    prev_kickoff_at_utc,
    new_kickoff_at_utc,
    prev_status_code,
    new_status_code,
    prev_status_type,
    new_status_type,
    prev_status_description,
    new_status_description,
    prev_winner_code,
    new_winner_code,
    prev_is_awarded,
    new_is_awarded,
    prev_home_score_current,
    new_home_score_current,
    prev_away_score_current,
    new_away_score_current,
    prev_home_score_display,
    new_home_score_display,
    prev_away_score_display,
    new_away_score_display,
    prev_home_score_normaltime,
    new_home_score_normaltime,
    prev_away_score_normaltime,
    new_away_score_normaltime,
    prev_home_score_penalties,
    new_home_score_penalties,
    prev_away_score_penalties,
    new_away_score_penalties,
    recorded_at
)
SELECT
    {_sql_str(dag_run_id)} AS dag_run_id,
    cur.bronze_season,
    cur.match_id,
    CASE
        WHEN {_DATE_DIFF_COND} AND {_SCORE_DIFF_COND} AND {_STATUS_DIFF_COND} THEN 'date_and_score_and_status_changed'
        WHEN {_DATE_DIFF_COND} AND {_SCORE_DIFF_COND} THEN 'date_and_score_changed'
        WHEN {_DATE_DIFF_COND} AND {_STATUS_DIFF_COND} THEN 'date_and_status_changed'
        WHEN {_SCORE_DIFF_COND} AND {_STATUS_DIFF_COND} THEN 'score_and_status_changed'
        WHEN {_DATE_DIFF_COND} THEN 'date_changed'
        WHEN {_SCORE_DIFF_COND} THEN 'score_changed'
        ELSE 'status_changed'
    END AS change_kind,
    prev.match_date AS prev_match_date,
    cur.match_date AS new_match_date,
    prev.kickoff_at_utc AS prev_kickoff_at_utc,
    cur.kickoff_at_utc AS new_kickoff_at_utc,
    prev.status_code AS prev_status_code,
    cur.status_code AS new_status_code,
    prev.status_type AS prev_status_type,
    cur.status_type AS new_status_type,
    prev.status_description AS prev_status_description,
    cur.status_description AS new_status_description,
    prev.winner_code AS prev_winner_code,
    cur.winner_code AS new_winner_code,
    prev.is_awarded AS prev_is_awarded,
    cur.is_awarded AS new_is_awarded,
    prev.home_score_current AS prev_home_score_current,
    cur.home_score_current AS new_home_score_current,
    prev.away_score_current AS prev_away_score_current,
    cur.away_score_current AS new_away_score_current,
    prev.home_score_display AS prev_home_score_display,
    cur.home_score_display AS new_home_score_display,
    prev.away_score_display AS prev_away_score_display,
    cur.away_score_display AS new_away_score_display,
    prev.home_score_normaltime AS prev_home_score_normaltime,
    cur.home_score_normaltime AS new_home_score_normaltime,
    prev.away_score_normaltime AS prev_away_score_normaltime,
    cur.away_score_normaltime AS new_away_score_normaltime,
    prev.home_score_penalties AS prev_home_score_penalties,
    cur.home_score_penalties AS new_home_score_penalties,
    prev.away_score_penalties AS prev_away_score_penalties,
    cur.away_score_penalties AS new_away_score_penalties,
    CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6) WITH TIME ZONE) AS recorded_at
FROM {SILVER_SCHEMA_FQN}.sofascore_matches cur
INNER JOIN {MATCH_SNAPSHOT_TABLE} prev
  ON prev.bronze_season = cur.bronze_season
 AND prev.match_id = cur.match_id
WHERE (
    {_DATE_DIFF_COND}
    OR {_SCORE_DIFF_COND}
    OR {_STATUS_DIFF_COND}
){where_season}""".strip()


def _drop_stage_quietly(cur: Any, stage_fqn: str, *, active_exc: bool) -> None:
    try:
        _run(cur, f"DROP TABLE IF EXISTS {stage_fqn}")
    except Exception as drop_exc:  # noqa: BLE001
        if active_exc:
            logger.warning("Failed dropping stage table %s during error cleanup: %s", stage_fqn, drop_exc)
        else:
            raise


def record_sofascore_revision_log(**context: Any) -> Dict[str, Any]:
    """Record match date/score/status revisions vs previous snapshot, then refresh it."""
    bronze_seasons, _, _, _ = _resolve_params(context)
    dag_run_id = _dag_run_id_from_context(context)
    snapshot_stage_table = f"{MATCH_SNAPSHOT_TABLE}__stage"

    with sofascore_trino_cursor() as cur:
        _ensure_schemas(cur)
        _run(cur, match_snapshot_ddl())
        _run(cur, match_revision_log_ddl())

        season_scope_filter = (
            f" AND bronze_season IN ({_sql_in(bronze_seasons)})"
            if bronze_seasons
            else ""
        )
        already_rows = _run(
            cur,
            f"SELECT COUNT(*) FROM {MATCH_SNAPSHOT_TABLE} "
            f"WHERE snapshot_dag_run_id = {_sql_str(dag_run_id)}"
            f"{season_scope_filter}",
        ) or [(0,)]
        already_snapshotted = int(already_rows[0][0] or 0) > 0

        if already_snapshotted:
            logger.info(
                "SofaScore Silver revision_log: snapshot already advanced for dag_run_id=%s; "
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
                    bronze_seasons=bronze_seasons,
                ),
            )

            snap_select = (
                "SELECT bronze_season, match_id, match_date, kickoff_at_utc, "
                "status_code, status_type, status_description, winner_code, is_awarded, "
                "home_score_current, away_score_current, "
                "home_score_display, away_score_display, "
                "home_score_normaltime, away_score_normaltime, "
                "home_score_penalties, away_score_penalties, "
                f"{_sql_str(dag_run_id)} AS snapshot_dag_run_id, "
                "CAST(CURRENT_TIMESTAMP AS TIMESTAMP(6) WITH TIME ZONE) AS snapshotted_at "
                f"FROM {SILVER_SCHEMA_FQN}.sofascore_matches"
            )
            if bronze_seasons:
                stage_created = False
                caught_exc = False
                _run(cur, f"DROP TABLE IF EXISTS {snapshot_stage_table}")
                try:
                    stage_created = True
                    _run(
                        cur,
                        f"CREATE TABLE {snapshot_stage_table} WITH (format = 'PARQUET') AS\n"
                        "SELECT bronze_season, match_id, match_date, kickoff_at_utc, "
                        "status_code, status_type, status_description, winner_code, is_awarded, "
                        "home_score_current, away_score_current, "
                        "home_score_display, away_score_display, "
                        "home_score_normaltime, away_score_normaltime, "
                        "home_score_penalties, away_score_penalties, "
                        "snapshot_dag_run_id, snapshotted_at\n"
                        f"FROM {MATCH_SNAPSHOT_TABLE}\n"
                        f"WHERE bronze_season NOT IN ({_sql_in(bronze_seasons)})\n"
                        "UNION ALL\n"
                        f"{snap_select}\n"
                        f"WHERE bronze_season IN ({_sql_in(bronze_seasons)})",
                    )
                    _run(
                        cur,
                        f"CREATE OR REPLACE TABLE {MATCH_SNAPSHOT_TABLE} "
                        "WITH (format = 'PARQUET') AS\n"
                        f"SELECT * FROM {snapshot_stage_table}",
                    )
                except BaseException:
                    caught_exc = True
                    raise
                finally:
                    if stage_created:
                        _drop_stage_quietly(cur, snapshot_stage_table, active_exc=caught_exc)
            else:
                _run(
                    cur,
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
        "SofaScore Silver revision_log: dag_run_id=%s revisions_logged=%d "
        "snapshot_rows=%d bronze_seasons=%s",
        dag_run_id,
        revisions_logged,
        snapshot_rows,
        list(bronze_seasons),
    )
    return {
        "status": "success",
        "dag_run_id": dag_run_id,
        "revisions_logged": revisions_logged,
        "snapshot_rows": snapshot_rows,
        "bronze_seasons": list(bronze_seasons),
    }
