"""Dedicated Transfermarkt Silver runner, Bronze reconciliation & DQ checks (#2851, epic #2847).

Built on the shared Charter §8 runner (``utils.silver_core_runner``) under the
``src_transfermarkt`` Trino principal without A/B slots, physical partitioning,
or touching sealed ``utils.silver_tasks``. Kept free of top-level ``airflow``,
``trino``, and ``scrapers`` imports so standalone unit tests and offline checks
run cleanly.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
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

TRANSFERMARKT_SOURCE = "transfermarkt"
TRANSFERMARKT_TRINO_USER = "src_transfermarkt"
TRANSFERMARKT_TRINO_PASSWORD_ENV = "TRINO_SRC_TRANSFERMARKT_PASSWORD"

SILVER_CATALOG = "iceberg"
SILVER_SCHEMA = "silver"
BRONZE_SCHEMA = "bronze"
OPS_SCHEMA = "ops"
SILVER_SCHEMA_FQN = f"{SILVER_CATALOG}.{SILVER_SCHEMA}"
BUILD_STATE_TABLE = f"{SILVER_CATALOG}.{OPS_SCHEMA}.transfermarkt_silver_build_state"

MIN_COMPLETENESS_RATIO = runner.DEFAULT_MIN_COMPLETENESS_RATIO

ALLOWED_FEE_KINDS: Tuple[str, ...] = (
    "paid",
    "free",
    "loan",
    "loan_end",
    "undisclosed",
    "unknown",
    "draft",
)
ALLOWED_OBSERVATION_STATUSES: Tuple[str, ...] = (
    "observed_present",
    "observed_empty",
    "explicit_none",
    "not_applicable",
    "unknown",
)

LAG_COMPRESSED_TABLES: frozenset[str] = frozenset(
    {
        "transfermarkt_player_observations",
        "transfermarkt_club_staff",
    }
)

# All 14 Silver tables carrying observation_status plus contract_observation_status
# on transfermarkt_player_observations (15 pairs total).
OBSERVATION_STATUS_COLUMNS: Tuple[Tuple[str, str], ...] = (
    ("transfermarkt_clubs", "observation_status"),
    ("transfermarkt_squad_memberships", "observation_status"),
    ("transfermarkt_player_observations", "observation_status"),
    ("transfermarkt_player_observations", "contract_observation_status"),
    ("transfermarkt_players", "observation_status"),
    ("transfermarkt_market_value_points", "observation_status"),
    ("transfermarkt_transfer_events", "observation_status"),
    ("transfermarkt_coach_stints", "observation_status"),
    ("transfermarkt_player_injury_history", "observation_status"),
    ("transfermarkt_player_absence_history", "observation_status"),
    ("transfermarkt_achievements", "observation_status"),
    ("transfermarkt_national_career", "observation_status"),
    ("transfermarkt_player_representation", "observation_status"),
    ("transfermarkt_club_staff", "observation_status"),
    ("transfermarkt_referee_aggregates", "observation_status"),
)

# All 8 Silver tables carrying normalized UPPER(TRIM(competition_id)).
COMPETITION_ID_COLUMNS: Tuple[Tuple[str, str], ...] = (
    ("transfermarkt_competitions", "competition_id"),
    ("transfermarkt_competition_editions", "competition_id"),
    ("transfermarkt_squad_memberships", "competition_id"),
    ("transfermarkt_player_observations", "competition_id"),
    ("transfermarkt_players", "latest_competition_id"),
    ("transfermarkt_player_absence_history", "competition_id"),
    ("transfermarkt_achievements", "competition_id"),
    ("transfermarkt_referee_aggregates", "competition_id"),
)

_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
_UTC_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?$")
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


@dataclass(frozen=True)
class TransfermarktSilverTable:
    """Declarative specification for one Charter §8 Transfermarkt Silver table."""

    task_id: str
    spec: runner.SilverTableSpec
    scope: str = "global"
    pit_quality: str = "last_write"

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


# Ordered specification of all 16 Wave 1 Transfermarkt Silver core tables
# matching configs/medallion/transfermarkt_silver/core_schema.yaml 1:1.
TRANSFERMARKT_SILVER_TABLES: Tuple[TransfermarktSilverTable, ...] = (
    # Group A — 8 reference, squad, player, market value, transfer tables (C2, #2849)
    TransfermarktSilverTable(
        task_id="competitions",
        spec=_u_spec(
            "transfermarkt_competitions",
            ("competition_id",),
            ("transfermarkt_competitions",),
        ),
        pit_quality="last_write",
    ),
    TransfermarktSilverTable(
        task_id="competition_editions",
        spec=_u_spec(
            "transfermarkt_competition_editions",
            ("competition_id", "edition_id"),
            ("transfermarkt_competition_editions",),
        ),
        pit_quality="last_write",
    ),
    TransfermarktSilverTable(
        task_id="clubs",
        spec=_u_spec(
            "transfermarkt_clubs",
            ("club_id",),
            (
                "transfermarkt_club_profile_observations",
                "transfermarkt_squad_memberships",
                "transfermarkt_transfer_events",
                "transfermarkt_coach_stints",
            ),
        ),
        pit_quality="last_write",
    ),
    TransfermarktSilverTable(
        task_id="squad_memberships",
        spec=_u_spec(
            "transfermarkt_squad_memberships",
            ("competition_id", "edition_id", "club_id", "player_id"),
            (
                "transfermarkt_squad_memberships",
                "transfermarkt_competition_editions",
            ),
        ),
        pit_quality="last_write",
    ),
    TransfermarktSilverTable(
        task_id="player_observations",
        spec=_u_spec(
            "transfermarkt_player_observations",
            ("competition_id", "edition_id", "club_id", "player_id", "first_observed_at"),
            (
                "transfermarkt_player_attribute_observations",
                "transfermarkt_player_contract_observations",
                "transfermarkt_competition_editions",
            ),
        ),
        pit_quality="revisioned",
    ),
    TransfermarktSilverTable(
        task_id="players",
        spec=_u_spec(
            "transfermarkt_players",
            ("player_id",),
            (
                "transfermarkt_player_attribute_observations",
                "transfermarkt_player_contract_observations",
                "transfermarkt_competition_editions",
            ),
        ),
        pit_quality="last_write",
    ),
    TransfermarktSilverTable(
        task_id="market_value_points",
        spec=_u_spec(
            "transfermarkt_market_value_points",
            ("player_id", "mv_date"),
            ("transfermarkt_market_value_points",),
        ),
        pit_quality="last_write",
    ),
    TransfermarktSilverTable(
        task_id="transfer_events",
        spec=_u_spec(
            "transfermarkt_transfer_events",
            ("transfer_id",),
            ("transfermarkt_transfer_events",),
        ),
        pit_quality="last_write",
    ),
    # Group B — 8 coach, injury, absence, trophy, national, agent, staff, referee tables (C3, #2850)
    TransfermarktSilverTable(
        task_id="coach_stints",
        spec=_u_spec(
            "transfermarkt_coach_stints",
            ("stint_id",),
            ("transfermarkt_coach_stints",),
        ),
        pit_quality="last_write",
    ),
    TransfermarktSilverTable(
        task_id="player_injury_history",
        spec=_u_spec(
            "transfermarkt_player_injury_history",
            ("player_id", "episode_key"),
            ("transfermarkt_player_injury_history_observations",),
        ),
        pit_quality="revisioned",
    ),
    TransfermarktSilverTable(
        task_id="player_absence_history",
        spec=_u_spec(
            "transfermarkt_player_absence_history",
            ("player_id", "absence_identity"),
            ("transfermarkt_player_absence_history_observations",),
        ),
        pit_quality="revisioned",
    ),
    TransfermarktSilverTable(
        task_id="achievements",
        spec=_u_spec(
            "transfermarkt_achievements",
            ("recipient_type", "recipient_id", "achievement_key"),
            ("transfermarkt_achievement_observations",),
        ),
        pit_quality="revisioned",
    ),
    TransfermarktSilverTable(
        task_id="national_career",
        spec=_u_spec(
            "transfermarkt_national_career",
            ("player_id", "national_team_id", "period", "observed_at"),
            ("transfermarkt_national_career_aggregate_observations",),
        ),
        pit_quality="revisioned",
    ),
    TransfermarktSilverTable(
        task_id="player_representation",
        spec=_u_spec(
            "transfermarkt_player_representation",
            ("player_id", "relation_type", "representative_key", "observed_at"),
            ("transfermarkt_player_representation_observations",),
        ),
        pit_quality="revisioned",
    ),
    TransfermarktSilverTable(
        task_id="club_staff",
        spec=_u_spec(
            "transfermarkt_club_staff",
            ("club_id", "person_id", "section", "role", "first_observed_at"),
            ("transfermarkt_club_staff_observations",),
        ),
        pit_quality="revisioned",
    ),
    TransfermarktSilverTable(
        task_id="referee_aggregates",
        spec=_u_spec(
            "transfermarkt_referee_aggregates",
            ("referee_id", "competition_id", "edition_id", "metric", "observed_at"),
            ("transfermarkt_referee_aggregate_observations",),
        ),
        pit_quality="revisioned",
    ),
)

TRANSFERMARKT_SILVER_TABLES_BY_NAME: Dict[str, TransfermarktSilverTable] = {
    t.table_name: t for t in TRANSFERMARKT_SILVER_TABLES
}


# ---------------------------------------------------------------------------
# Helpers, parameter validation & fail-closed Trino cursor
# ---------------------------------------------------------------------------


def _format_utc_timestamp_literal(ts: str, *, with_timezone: bool = False) -> str:
    raw = str(ts).strip()
    if not _UTC_TS_RE.fullmatch(raw):
        raise ValueError(f"Invalid UTC timestamp for Bronze watermark: {ts!r}")
    body = raw.replace("T", " ")
    return f"TIMESTAMP '{body} UTC'" if with_timezone else f"TIMESTAMP '{body}'"


def _sql_str(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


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


def normalize_bool_param(raw: Any, name: str) -> bool:
    if raw is None:
        return False
    if not isinstance(raw, bool):
        raise ValueError(f"{name} must be a boolean, got {raw!r}")
    return raw


def normalize_exclude_tables(raw: Any) -> Tuple[str, ...]:
    """Validate optional ``exclude_tables`` DagRun parameter."""
    if raw is None or raw == []:
        return ()
    if isinstance(raw, (str, bytes)) or not isinstance(raw, Sequence):
        raise ValueError(
            f"exclude_tables must be a list/tuple of Transfermarkt Silver table names, got {raw!r}"
        )
    seen: set[str] = set()
    normalized: List[str] = []
    for item in raw:
        if not isinstance(item, str):
            raise ValueError(f"exclude_tables entries must be strings, got {item!r}")
        name = item.strip()
        if name not in TRANSFERMARKT_SILVER_TABLES_BY_NAME:
            raise ValueError(f"Unknown Transfermarkt Silver table in exclude_tables: {item!r}")
        if name not in seen:
            seen.add(name)
            normalized.append(name)
    if len(seen) >= len(TRANSFERMARKT_SILVER_TABLES):
        raise ValueError("exclude_tables cannot exclude all 16 Transfermarkt Silver tables")
    return tuple(sorted(normalized))


def _resolve_sql_dir() -> Path:
    repo_dir = REPO_ROOT / "dags" / "sql" / "silver"
    if repo_dir.is_dir():
        return repo_dir
    airflow_dir = Path("/opt/airflow/dags/sql/silver")
    if airflow_dir.is_dir():
        return airflow_dir
    return repo_dir


def _build_source_config() -> runner.SilverSourceConfig:
    return runner.SilverSourceConfig(
        source=TRANSFERMARKT_SOURCE,
        sql_dir=_resolve_sql_dir(),
        schema=SILVER_SCHEMA_FQN,
        build_state_table=BUILD_STATE_TABLE,
        min_completeness_ratio=MIN_COMPLETENESS_RATIO,
    )


def _run(cur: Any, sql: str) -> List[Tuple[Any, ...]]:
    cur.execute(sql)
    return list(cur.fetchall() or [])


def _verify_principal(cur: Any) -> None:
    rows = _run(cur, "SELECT current_user")
    principal = str(rows[0][0]).strip() if rows and rows[0] else ""
    if principal != TRANSFERMARKT_TRINO_USER:
        raise RuntimeError(
            f"Trino principal mismatch: expected {TRANSFERMARKT_TRINO_USER!r}, got {principal!r}"
        )


@contextmanager
def transfermarkt_trino_cursor(
    *,
    catalog: str = SILVER_CATALOG,
    session_properties: Optional[Mapping[str, str]] = None,
    probe_ttl_seconds: float = 15.0,
    max_foreign_running: int = 5,
    allowed_window_utc: Optional[Tuple[Any, Any]] = None,
    now: Optional[Callable[[], datetime]] = None,
    verify_principal: bool = True,
) -> Iterator[Any]:
    """Open an admitted ``src_transfermarkt`` Trino cursor (dual contour, fail-closed).

    Prefers ``silver_core_runner.silver_trino_cursor('transfermarkt', ...)`` when
    ``TRINO_SRC_TRANSFERMARKT_PASSWORD`` is set. In the isolated
    ``transfermarkt-airflow`` container, compose exports ``TRINO_USER=src_transfermarkt``
    and ``TRINO_PASSWORD`` directly without ``TRINO_SRC_TRANSFERMARKT_PASSWORD``;
    that fallback is accepted strictly when ``TRINO_USER == 'src_transfermarkt'``
    and ``TRINO_PASSWORD`` is non-empty, without touching ``os.environ``.
    """
    dedicated_password = os.environ.get(TRANSFERMARKT_TRINO_PASSWORD_ENV, "")
    if dedicated_password:
        with runner.silver_trino_cursor(
            TRANSFERMARKT_SOURCE,
            catalog=catalog,
            session_properties=session_properties,
            probe_ttl_seconds=probe_ttl_seconds,
            max_foreign_running=max_foreign_running,
            allowed_window_utc=allowed_window_utc,
            now=now,
        ) as cur:
            if verify_principal:
                _verify_principal(cur)
            yield cur
        return

    contour_user = os.environ.get("TRINO_USER", "").strip()
    contour_password = os.environ.get("TRINO_PASSWORD", "")
    if contour_user == TRANSFERMARKT_TRINO_USER and contour_password:
        import trino

        props = {**runner.SILVER_SESSION_PROPERTIES, **(session_properties or {})}
        conn = trino.dbapi.connect(
            host=os.environ.get("TRINO_HOST", "trino"),
            port=int(os.environ.get("TRINO_PORT", "8443")),
            user=TRANSFERMARKT_TRINO_USER,
            catalog=catalog,
            http_scheme="https",
            auth=trino.auth.BasicAuthentication(TRANSFERMARKT_TRINO_USER, contour_password),
            verify=False,
            source=f"{TRANSFERMARKT_SOURCE}:silver",
            session_properties=props,
        )
        try:
            cur = runner.SilverAdmissionCursor(
                conn.cursor(),
                now=now,
                probe_ttl_seconds=probe_ttl_seconds,
                max_foreign_running=max_foreign_running,
                allowed_window_utc=allowed_window_utc,
            )
            if verify_principal:
                _verify_principal(cur)
            yield cur
        finally:
            conn.close()
        return

    raise RuntimeError(
        f"transfermarkt Silver requires non-empty {TRANSFERMARKT_TRINO_PASSWORD_ENV} "
        f"(or TRINO_USER={TRANSFERMARKT_TRINO_USER!r} with non-empty TRINO_PASSWORD)"
    )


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


def _resolve_params(context: Mapping[str, Any]) -> Tuple[bool, Tuple[str, ...]]:
    params = context.get("params") or {}
    force_rebuild = normalize_bool_param(params.get("force_rebuild"), "force_rebuild")
    exclude_tables = normalize_exclude_tables(params.get("exclude_tables"))
    return force_rebuild, exclude_tables


# ---------------------------------------------------------------------------
# SQL rendering & multi-source Bronze signal queries
# ---------------------------------------------------------------------------


def render_transfermarkt_silver_sql(
    spec: runner.SilverTableSpec,
    *,
    sql_dir: Optional[Path] = None,
    **_: Any,
) -> str:
    """Read one plain Charter §8 Transfermarkt Silver SQL file."""
    path = (sql_dir or _resolve_sql_dir()) / spec.sql_file
    if not path.is_file():
        raise FileNotFoundError(f"Transfermarkt Silver SQL file not found: {path}")
    raw = path.read_text(encoding="utf-8")
    if "{{" in raw or "}}" in raw:
        raise ValueError(f"{spec.table_name}: unexpected Jinja marker in unpartitioned SQL")
    rendered = raw.strip()
    if rendered.endswith(";"):
        rendered = rendered[:-1].rstrip()
    if not rendered:
        raise ValueError(f"Rendered SQL is empty for {spec.table_name}")
    return rendered


def build_source_signal_sql(bronze_table: str) -> str:
    """Aggregate whole-table Bronze watermark for one source table."""
    _validate_identifier(bronze_table, "bronze_table")
    return (
        "SELECT\n"
        "    COUNT(*) AS row_count,\n"
        "    CAST(MAX(_ingested_at) AS VARCHAR) AS max_ingested_at,\n"
        "    CAST(MAX(_batch_id) AS VARCHAR) AS max_batch_id,\n"
        "    COUNT(DISTINCT _batch_id) AS batch_count\n"
        f"FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.{bronze_table}"
    )


def _canonical_signal_hash(payload: Any) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def fetch_unpartitioned_signal(
    cur: Any,
    table_meta: TransfermarktSilverTable,
) -> runner.Signal:
    """Fetch combined Bronze watermark signal across all sources of ``table_meta``."""
    combined: Dict[str, List[Any]] = {}
    primary_count = 0
    for idx, src in enumerate(table_meta.bronze_sources):
        rows = _run(cur, build_source_signal_sql(src))
        if not rows:
            stats: List[Any] = [0, "", "", 0]
        else:
            row_cnt, max_ts, max_batch, batch_cnt = rows[0]
            stats = [
                int(row_cnt or 0),
                str(max_ts or ""),
                str(max_batch or ""),
                int(batch_cnt or 0),
            ]
        combined[src] = stats
        if idx == 0:
            primary_count = int(stats[0])
    return (_canonical_signal_hash(combined), primary_count)


# ---------------------------------------------------------------------------
# Transform task entrypoint
# ---------------------------------------------------------------------------


def run_transfermarkt_silver_transform(table_name: str, **context: Any) -> Dict[str, Any]:
    """Build one unpartitioned Charter §8 Transfermarkt Silver table via ``silver_core_runner``."""
    if table_name not in TRANSFERMARKT_SILVER_TABLES_BY_NAME:
        raise ValueError(f"Unknown Transfermarkt Silver table: {table_name!r}")
    table_meta = TRANSFERMARKT_SILVER_TABLES_BY_NAME[table_name]
    force_rebuild, exclude_tables = _resolve_params(context)
    run_id = _dag_run_id_from_context(context)

    if table_name in exclude_tables:
        logger.info("Transfermarkt Silver %s: excluded by exclude_tables param", table_name)
        return {
            "table": f"{SILVER_SCHEMA_FQN}.{table_name}",
            "status": "excluded",
            "rebuilt_units": 0,
            "run_id": run_id,
        }

    cfg = _build_source_config()
    render_fn = lambda spec, **kw: render_transfermarkt_silver_sql(  # noqa: E731
        spec, sql_dir=cfg.sql_dir, **kw
    )

    with transfermarkt_trino_cursor() as cur:
        _ensure_schemas(cur)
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
        "Transfermarkt Silver %s: status=%s rebuilt_units=%d run_id=%s",
        table_name,
        status,
        rebuilt_units,
        run_id,
    )
    return {
        "table": f"{SILVER_SCHEMA_FQN}.{table_name}",
        "status": status,
        "rebuilt_units": rebuilt_units,
        "run_id": run_id,
    }


# ---------------------------------------------------------------------------
# Bronze-vs-Silver reconciliation & domain DQ SQL builders
# ---------------------------------------------------------------------------


def _bronze_time_clauses(
    *,
    as_of_utc: Optional[str] = None,
    max_ingested_at_utc: Optional[str] = None,
) -> Tuple[str, Optional[str]]:
    if as_of_utc is not None and max_ingested_at_utc is not None:
        raise ValueError("Cannot specify both as_of_utc and max_ingested_at_utc")
    as_of_clause = (
        f" FOR TIMESTAMP AS OF {_format_utc_timestamp_literal(as_of_utc, with_timezone=True)}"
        if as_of_utc is not None
        else ""
    )
    ts_lit = (
        _format_utc_timestamp_literal(max_ingested_at_utc)
        if max_ingested_at_utc is not None
        else None
    )
    return as_of_clause, ts_lit


def _editions_by_season_cte(bronze_from: Callable[[str], str], wm_and: Callable[[str], str]) -> str:
    return f"""editions_dedup AS (
    SELECT *
    FROM (
        SELECT
            UPPER(TRIM(e.competition_id)) AS competition_id,
            TRIM(e.edition_id) AS edition_id,
            TRIM(e.canonical_season) AS season_slug,
            COALESCE(
                CAST(e.end_date AS DATE),
                CASE
                    WHEN LOWER(TRIM(COALESCE(e.season_format, ''))) = 'single_year'
                        THEN TRY_CAST(CONCAT(TRIM(e.edition_id), '-12-31') AS DATE)
                    WHEN REGEXP_LIKE(TRIM(e.edition_id), '^[0-9]{{4}}$')
                        THEN TRY_CAST(CONCAT(CAST(TRY_CAST(TRIM(e.edition_id) AS INTEGER) + 1 AS VARCHAR), '-06-30') AS DATE)
                END
            ) AS edition_end_date,
            ROW_NUMBER() OVER (
                PARTITION BY UPPER(TRIM(e.competition_id)), TRIM(e.edition_id)
                ORDER BY
                    e.discovered_at DESC NULLS LAST,
                    e._ingested_at DESC NULLS LAST,
                    e._batch_id DESC NULLS LAST,
                    e.source_body_hash DESC NULLS LAST
            ) AS ed_rn
        FROM {bronze_from('transfermarkt_competition_editions')} e
        WHERE e.competition_id IS NOT NULL
          AND TRIM(e.competition_id) <> ''
          AND e.edition_id IS NOT NULL
          AND TRIM(e.edition_id) <> ''
          AND e.canonical_season IS NOT NULL
          AND TRIM(e.canonical_season) <> ''{wm_and('e')}
    ) ranked
    WHERE ed_rn = 1
),
editions_by_season AS (
    SELECT competition_id, edition_id, season_slug
    FROM (
        SELECT
            ed.*,
            ROW_NUMBER() OVER (
                PARTITION BY ed.competition_id, ed.season_slug
                ORDER BY
                    ed.edition_end_date DESC NULLS LAST,
                    TRY_CAST(ed.edition_id AS INTEGER) DESC NULLS LAST,
                    ed.edition_id DESC
            ) AS season_rn
        FROM editions_dedup ed
    ) ranked
    WHERE season_rn = 1
)"""


def _player_obs_ctes(bronze_from: Callable[[str], str], wm_and: Callable[[str], str]) -> str:
    return f"""{_editions_by_season_cte(bronze_from, wm_and)},
attr_dedup AS (
    SELECT *
    FROM (
        SELECT
            UPPER(TRIM(a.league)) AS competition_id,
            TRIM(a.season) AS season_slug,
            CASE WHEN REGEXP_LIKE(TRIM(a.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.club_id) AS BIGINT) END AS norm_club_id,
            CASE WHEN REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.player_id) AS BIGINT) END AS norm_player_id,
            a.observed_at,
            a.club_name,
            a.player_slug,
            a.player_name,
            a.position,
            a.dob,
            a.age,
            a.height_cm,
            a.foot,
            a.nationality,
            a.market_value_eur,
            a.observation_status,
            a.status_reason,
            ROW_NUMBER() OVER (
                PARTITION BY
                    UPPER(TRIM(a.league)),
                    TRIM(a.season),
                    CASE WHEN REGEXP_LIKE(TRIM(a.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.club_id) AS BIGINT) END,
                    CASE WHEN REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(a.player_id) AS BIGINT) END,
                    a.observed_at
                ORDER BY
                    a._ingested_at DESC NULLS LAST,
                    a._batch_id DESC NULLS LAST,
                    a.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM {bronze_from('transfermarkt_player_attribute_observations')} a
        WHERE a.league IS NOT NULL
          AND TRIM(a.league) <> ''
          AND a.season IS NOT NULL
          AND TRIM(a.season) <> ''
          AND a.observed_at IS NOT NULL
          AND REGEXP_LIKE(TRIM(a.club_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(a.club_id) AS BIGINT) IS NOT NULL
          AND REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(a.player_id) AS BIGINT) IS NOT NULL{wm_and('a')}
    ) ranked
    WHERE rn = 1
),
contract_dedup AS (
    SELECT *
    FROM (
        SELECT
            UPPER(TRIM(c.league)) AS competition_id,
            TRIM(c.season) AS season_slug,
            CASE WHEN REGEXP_LIKE(TRIM(c.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.club_id) AS BIGINT) END AS norm_club_id,
            CASE WHEN REGEXP_LIKE(TRIM(c.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.player_id) AS BIGINT) END AS norm_player_id,
            c.observed_at,
            c.contract_until,
            c.contract_status,
            c.observation_status AS contract_observation_status,
            c.status_reason AS contract_status_reason,
            ROW_NUMBER() OVER (
                PARTITION BY
                    UPPER(TRIM(c.league)),
                    TRIM(c.season),
                    CASE WHEN REGEXP_LIKE(TRIM(c.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.club_id) AS BIGINT) END,
                    CASE WHEN REGEXP_LIKE(TRIM(c.player_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(c.player_id) AS BIGINT) END,
                    c.observed_at
                ORDER BY
                    c._ingested_at DESC NULLS LAST,
                    c._batch_id DESC NULLS LAST,
                    c.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM {bronze_from('transfermarkt_player_contract_observations')} c
        WHERE c.league IS NOT NULL
          AND TRIM(c.league) <> ''
          AND c.season IS NOT NULL
          AND TRIM(c.season) <> ''
          AND c.observed_at IS NOT NULL
          AND REGEXP_LIKE(TRIM(c.club_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(c.club_id) AS BIGINT) IS NOT NULL
          AND REGEXP_LIKE(TRIM(c.player_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(c.player_id) AS BIGINT) IS NOT NULL{wm_and('c')}
    ) ranked
    WHERE rn = 1
),
merged AS (
    SELECT
        e.competition_id,
        e.edition_id,
        a.norm_club_id AS club_id,
        a.norm_player_id AS player_id,
        a.observed_at,
        a.club_name,
        a.player_slug,
        a.player_name,
        a.position,
        a.dob,
        a.age,
        a.height_cm,
        a.foot,
        a.nationality,
        a.market_value_eur,
        c.contract_until,
        c.contract_status,
        a.observation_status,
        a.status_reason,
        c.contract_observation_status,
        c.contract_status_reason
    FROM attr_dedup a
    INNER JOIN editions_by_season e
        ON a.competition_id = e.competition_id
       AND a.season_slug = e.season_slug
    LEFT JOIN contract_dedup c
        ON a.competition_id = c.competition_id
       AND a.season_slug = c.season_slug
       AND a.norm_club_id = c.norm_club_id
       AND a.norm_player_id = c.norm_player_id
       AND a.observed_at = c.observed_at
)"""


def _club_staff_ctes(bronze_from: Callable[[str], str], wm_and: Callable[[str], str]) -> str:
    return f"""dedup AS (
    SELECT
        norm_club_id AS club_id,
        norm_person_id AS person_id,
        norm_section AS section,
        norm_role AS role,
        observed_at,
        person_slug,
        name AS person_name,
        appointed_date,
        observation_status,
        status_reason
    FROM (
        SELECT
            CASE WHEN REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.club_id) AS BIGINT) END AS norm_club_id,
            CASE WHEN REGEXP_LIKE(TRIM(s.person_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.person_id) AS BIGINT) END AS norm_person_id,
            TRIM(s.section) AS norm_section,
            TRIM(s.role) AS norm_role,
            s.observed_at,
            s.person_slug,
            s.name,
            s.appointed_date,
            s.observation_status,
            s.status_reason,
            ROW_NUMBER() OVER (
                PARTITION BY
                    CASE WHEN REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.club_id) AS BIGINT) END,
                    CASE WHEN REGEXP_LIKE(TRIM(s.person_id), '^-?[0-9]+$') THEN TRY_CAST(TRIM(s.person_id) AS BIGINT) END,
                    TRIM(s.section),
                    TRIM(s.role),
                    s.observed_at
                ORDER BY
                    s._ingested_at DESC NULLS LAST,
                    s._batch_id DESC NULLS LAST,
                    s.source_body_hash DESC NULLS LAST
            ) AS rn
        FROM {bronze_from('transfermarkt_club_staff_observations')} s
        WHERE s.section IS NOT NULL
          AND TRIM(s.section) <> ''
          AND s.role IS NOT NULL
          AND TRIM(s.role) <> ''
          AND s.observed_at IS NOT NULL
          AND REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(s.club_id) AS BIGINT) IS NOT NULL
          AND REGEXP_LIKE(TRIM(s.person_id), '^-?[0-9]+$')
          AND TRY_CAST(TRIM(s.person_id) AS BIGINT) IS NOT NULL{wm_and('s')}
    ) ranked
    WHERE rn = 1
)"""


def build_bronze_reconciliation_sql(
    table_name: str,
    *,
    as_of_utc: Optional[str] = None,
    max_ingested_at_utc: Optional[str] = None,
) -> str:
    """Build Bronze expected row count SQL matching the 16 C2/C3 Silver SQL files 1:1."""
    if table_name not in TRANSFERMARKT_SILVER_TABLES_BY_NAME:
        raise ValueError(f"Unknown Transfermarkt Silver table: {table_name!r}")
    as_of_clause, ts_lit = _bronze_time_clauses(
        as_of_utc=as_of_utc, max_ingested_at_utc=max_ingested_at_utc,
    )

    def _bronze_from(tbl: str) -> str:
        return f"{SILVER_CATALOG}.{BRONZE_SCHEMA}.{tbl}{as_of_clause}"

    def _wm_and(alias: str) -> str:
        return f"\n          AND {alias}._ingested_at <= {ts_lit}" if ts_lit else ""

    def _wm_top(alias: str) -> str:
        return f"\n  AND {alias}._ingested_at <= {ts_lit}" if ts_lit else ""

    # ---- Group A (8 tables) -----------------------------------------------
    if table_name == "transfermarkt_competitions":
        return (
            "SELECT COUNT(DISTINCT UPPER(TRIM(c.competition_id))) AS expected_rows\n"
            f"FROM {_bronze_from('transfermarkt_competitions')} c\n"
            "WHERE c.competition_id IS NOT NULL\n"
            f"  AND TRIM(c.competition_id) <> ''{_wm_top('c')}"
        )
    if table_name == "transfermarkt_competition_editions":
        return (
            "WITH staged AS (\n"
            "    SELECT\n"
            "        UPPER(TRIM(e.competition_id)) AS norm_competition_id,\n"
            "        TRIM(e.edition_id) AS norm_edition_id,\n"
            "        COALESCE(\n"
            "            CAST(e.end_date AS DATE),\n"
            "            CASE\n"
            "                WHEN LOWER(TRIM(COALESCE(e.season_format, ''))) = 'single_year'\n"
            "                    THEN TRY_CAST(CONCAT(TRIM(e.edition_id), '-12-31') AS DATE)\n"
            "                WHEN REGEXP_LIKE(TRIM(e.edition_id), '^[0-9]{4}$')\n"
            "                    THEN TRY_CAST(CONCAT(CAST(TRY_CAST(TRIM(e.edition_id) AS INTEGER) + 1 AS VARCHAR), '-06-30') AS DATE)\n"
            "            END\n"
            "        ) AS derived_edition_end_date\n"
            f"    FROM {_bronze_from('transfermarkt_competition_editions')} e\n"
            "    WHERE e.competition_id IS NOT NULL\n"
            "      AND TRIM(e.competition_id) <> ''\n"
            "      AND e.edition_id IS NOT NULL\n"
            "      AND TRIM(e.edition_id) <> ''\n"
            "      AND e.canonical_season IS NOT NULL\n"
            f"      AND TRIM(e.canonical_season) <> ''{_wm_and('e')}\n"
            ")\n"
            "SELECT COUNT(DISTINCT ROW(norm_competition_id, norm_edition_id)) AS expected_rows\n"
            "FROM staged\n"
            "WHERE derived_edition_end_date IS NOT NULL"
        )
    if table_name == "transfermarkt_clubs":
        return (
            "SELECT COUNT(DISTINCT club_id) AS expected_rows\n"
            "FROM (\n"
            "    SELECT TRY_CAST(TRIM(p.club_id) AS BIGINT) AS club_id\n"
            f"    FROM {_bronze_from('transfermarkt_club_profile_observations')} p\n"
            f"    WHERE REGEXP_LIKE(TRIM(p.club_id), '^-?[0-9]+$') AND TRY_CAST(TRIM(p.club_id) AS BIGINT) IS NOT NULL{_wm_and('p')}\n"
            "    UNION ALL\n"
            "    SELECT TRY_CAST(TRIM(s.club_id) AS BIGINT) AS club_id\n"
            f"    FROM {_bronze_from('transfermarkt_squad_memberships')} s\n"
            f"    WHERE REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$') AND TRY_CAST(TRIM(s.club_id) AS BIGINT) IS NOT NULL{_wm_and('s')}\n"
            "    UNION ALL\n"
            "    SELECT TRY_CAST(TRIM(t.from_club_id) AS BIGINT) AS club_id\n"
            f"    FROM {_bronze_from('transfermarkt_transfer_events')} t\n"
            f"    WHERE REGEXP_LIKE(TRIM(t.from_club_id), '^-?[0-9]+$') AND TRY_CAST(TRIM(t.from_club_id) AS BIGINT) IS NOT NULL{_wm_and('t')}\n"
            "    UNION ALL\n"
            "    SELECT TRY_CAST(TRIM(t.to_club_id) AS BIGINT) AS club_id\n"
            f"    FROM {_bronze_from('transfermarkt_transfer_events')} t\n"
            f"    WHERE REGEXP_LIKE(TRIM(t.to_club_id), '^-?[0-9]+$') AND TRY_CAST(TRIM(t.to_club_id) AS BIGINT) IS NOT NULL{_wm_and('t')}\n"
            "    UNION ALL\n"
            "    SELECT TRY_CAST(TRIM(c.club_id) AS BIGINT) AS club_id\n"
            f"    FROM {_bronze_from('transfermarkt_coach_stints')} c\n"
            f"    WHERE REGEXP_LIKE(TRIM(c.club_id), '^-?[0-9]+$') AND TRY_CAST(TRIM(c.club_id) AS BIGINT) IS NOT NULL{_wm_and('c')}\n"
            ") u"
        )
    if table_name == "transfermarkt_squad_memberships":
        return (
            f"WITH {_editions_by_season_cte(_bronze_from, _wm_and)}\n"
            "SELECT COUNT(DISTINCT ROW(\n"
            "    e.competition_id,\n"
            "    e.edition_id,\n"
            "    TRY_CAST(TRIM(s.club_id) AS BIGINT),\n"
            "    TRY_CAST(TRIM(s.player_id) AS BIGINT)\n"
            ")) AS expected_rows\n"
            f"FROM {_bronze_from('transfermarkt_squad_memberships')} s\n"
            "INNER JOIN editions_by_season e\n"
            "    ON UPPER(TRIM(s.league)) = e.competition_id\n"
            "   AND TRIM(s.season) = e.season_slug\n"
            "WHERE s.league IS NOT NULL\n"
            "  AND TRIM(s.league) <> ''\n"
            "  AND s.season IS NOT NULL\n"
            "  AND TRIM(s.season) <> ''\n"
            "  AND REGEXP_LIKE(TRIM(s.club_id), '^-?[0-9]+$')\n"
            "  AND TRY_CAST(TRIM(s.club_id) AS BIGINT) IS NOT NULL\n"
            "  AND REGEXP_LIKE(TRIM(s.player_id), '^-?[0-9]+$')\n"
            f"  AND TRY_CAST(TRIM(s.player_id) AS BIGINT) IS NOT NULL{_wm_top('s')}"
        )
    if table_name == "transfermarkt_player_observations":
        return (
            f"WITH {_player_obs_ctes(_bronze_from, _wm_and)},\n"
            "lagged AS (\n"
            "    SELECT\n"
            "        LAG(m.observed_at) OVER w AS prev_observed_at,\n"
            "        m.club_name, LAG(m.club_name) OVER w AS prev_club_name,\n"
            "        m.player_slug, LAG(m.player_slug) OVER w AS prev_player_slug,\n"
            "        m.player_name, LAG(m.player_name) OVER w AS prev_player_name,\n"
            "        m.position, LAG(m.position) OVER w AS prev_position,\n"
            "        m.dob, LAG(m.dob) OVER w AS prev_dob,\n"
            "        m.age, LAG(m.age) OVER w AS prev_age,\n"
            "        m.height_cm, LAG(m.height_cm) OVER w AS prev_height_cm,\n"
            "        m.foot, LAG(m.foot) OVER w AS prev_foot,\n"
            "        m.nationality, LAG(m.nationality) OVER w AS prev_nationality,\n"
            "        m.market_value_eur, LAG(m.market_value_eur) OVER w AS prev_market_value_eur,\n"
            "        m.contract_until, LAG(m.contract_until) OVER w AS prev_contract_until,\n"
            "        m.contract_status, LAG(m.contract_status) OVER w AS prev_contract_status,\n"
            "        m.observation_status, LAG(m.observation_status) OVER w AS prev_observation_status,\n"
            "        m.status_reason, LAG(m.status_reason) OVER w AS prev_status_reason,\n"
            "        m.contract_observation_status, LAG(m.contract_observation_status) OVER w AS prev_contract_observation_status,\n"
            "        m.contract_status_reason, LAG(m.contract_status_reason) OVER w AS prev_contract_status_reason\n"
            "    FROM merged m\n"
            "    WINDOW w AS (\n"
            "        PARTITION BY m.competition_id, m.edition_id, m.club_id, m.player_id\n"
            "        ORDER BY m.observed_at ASC\n"
            "    )\n"
            "),\n"
            "flagged AS (\n"
            "    SELECT\n"
            "        CASE\n"
            "            WHEN prev_observed_at IS NULL\n"
            "              OR club_name IS DISTINCT FROM prev_club_name\n"
            "              OR player_slug IS DISTINCT FROM prev_player_slug\n"
            "              OR player_name IS DISTINCT FROM prev_player_name\n"
            "              OR position IS DISTINCT FROM prev_position\n"
            "              OR dob IS DISTINCT FROM prev_dob\n"
            "              OR age IS DISTINCT FROM prev_age\n"
            "              OR height_cm IS DISTINCT FROM prev_height_cm\n"
            "              OR foot IS DISTINCT FROM prev_foot\n"
            "              OR nationality IS DISTINCT FROM prev_nationality\n"
            "              OR market_value_eur IS DISTINCT FROM prev_market_value_eur\n"
            "              OR contract_until IS DISTINCT FROM prev_contract_until\n"
            "              OR contract_status IS DISTINCT FROM prev_contract_status\n"
            "              OR observation_status IS DISTINCT FROM prev_observation_status\n"
            "              OR status_reason IS DISTINCT FROM prev_status_reason\n"
            "              OR contract_observation_status IS DISTINCT FROM prev_contract_observation_status\n"
            "              OR contract_status_reason IS DISTINCT FROM prev_contract_status_reason\n"
            "            THEN 1\n"
            "            ELSE 0\n"
            "        END AS is_new_state\n"
            "    FROM lagged\n"
            ")\n"
            "SELECT CAST(COALESCE(SUM(is_new_state), 0) AS BIGINT) AS expected_rows\n"
            "FROM flagged"
        )
    if table_name == "transfermarkt_players":
        return (
            "SELECT COUNT(DISTINCT TRY_CAST(TRIM(a.player_id) AS BIGINT)) AS expected_rows\n"
            f"FROM {_bronze_from('transfermarkt_player_attribute_observations')} a\n"
            "WHERE REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$')\n"
            f"  AND TRY_CAST(TRIM(a.player_id) AS BIGINT) IS NOT NULL{_wm_top('a')}"
        )
    if table_name == "transfermarkt_market_value_points":
        return (
            "SELECT COUNT(DISTINCT ROW(TRY_CAST(TRIM(m.player_id) AS BIGINT), m.mv_date)) AS expected_rows\n"
            f"FROM {_bronze_from('transfermarkt_market_value_points')} m\n"
            "WHERE m.mv_date IS NOT NULL\n"
            "  AND REGEXP_LIKE(TRIM(m.player_id), '^-?[0-9]+$')\n"
            f"  AND TRY_CAST(TRIM(m.player_id) AS BIGINT) IS NOT NULL{_wm_top('m')}"
        )
    if table_name == "transfermarkt_transfer_events":
        return (
            "SELECT COUNT(DISTINCT TRIM(t.transfer_id)) AS expected_rows\n"
            f"FROM {_bronze_from('transfermarkt_transfer_events')} t\n"
            "WHERE t.transfer_id IS NOT NULL\n"
            "  AND TRIM(t.transfer_id) <> ''\n"
            "  AND REGEXP_LIKE(TRIM(t.player_id), '^-?[0-9]+$')\n"
            f"  AND TRY_CAST(TRIM(t.player_id) AS BIGINT) IS NOT NULL{_wm_top('t')}"
        )

    # ---- Group B (8 tables) -----------------------------------------------
    if table_name == "transfermarkt_coach_stints":
        return (
            "SELECT COUNT(DISTINCT TRIM(c.stint_id)) AS expected_rows\n"
            f"FROM {_bronze_from('transfermarkt_coach_stints')} c\n"
            "WHERE c.stint_id IS NOT NULL\n"
            "  AND TRIM(c.stint_id) <> ''\n"
            "  AND REGEXP_LIKE(TRIM(c.coach_id), '^-?[0-9]+$')\n"
            f"  AND TRY_CAST(TRIM(c.coach_id) AS BIGINT) IS NOT NULL{_wm_top('c')}"
        )
    if table_name == "transfermarkt_player_injury_history":
        return (
            "SELECT COUNT(DISTINCT ROW(TRY_CAST(TRIM(i.player_id) AS BIGINT), TRIM(i.episode_key))) AS expected_rows\n"
            f"FROM {_bronze_from('transfermarkt_player_injury_history_observations')} i\n"
            "WHERE i.episode_key IS NOT NULL\n"
            "  AND TRIM(i.episode_key) <> ''\n"
            "  AND i.observed_at IS NOT NULL\n"
            "  AND REGEXP_LIKE(TRIM(i.player_id), '^-?[0-9]+$')\n"
            f"  AND TRY_CAST(TRIM(i.player_id) AS BIGINT) IS NOT NULL{_wm_top('i')}"
        )
    if table_name == "transfermarkt_player_absence_history":
        return (
            "SELECT COUNT(DISTINCT ROW(TRY_CAST(TRIM(a.player_id) AS BIGINT), TRIM(a.absence_identity))) AS expected_rows\n"
            f"FROM {_bronze_from('transfermarkt_player_absence_history_observations')} a\n"
            "WHERE a.absence_identity IS NOT NULL\n"
            "  AND TRIM(a.absence_identity) <> ''\n"
            "  AND a.observed_at IS NOT NULL\n"
            "  AND REGEXP_LIKE(TRIM(a.player_id), '^-?[0-9]+$')\n"
            f"  AND TRY_CAST(TRIM(a.player_id) AS BIGINT) IS NOT NULL{_wm_top('a')}"
        )
    if table_name == "transfermarkt_achievements":
        return (
            "SELECT COUNT(DISTINCT ROW(\n"
            "    TRIM(a.recipient_type),\n"
            "    TRY_CAST(TRIM(a.recipient_id) AS BIGINT),\n"
            "    LOWER(TO_HEX(SHA256(TO_UTF8(CONCAT_WS(\n"
            "        '|',\n"
            "        COALESCE(a.award_id, ''),\n"
            "        COALESCE(a.trophy_id, ''),\n"
            "        COALESCE(a.season_id, ''),\n"
            "        COALESCE(a.title, ''),\n"
            "        COALESCE(a.result, ''),\n"
            "        COALESCE(a.club_id, ''),\n"
            "        COALESCE(UPPER(TRIM(a.competition_id)), '')\n"
            "    )))))\n"
            ")) AS expected_rows\n"
            f"FROM {_bronze_from('transfermarkt_achievement_observations')} a\n"
            "WHERE a.recipient_type IS NOT NULL\n"
            "  AND TRIM(a.recipient_type) <> ''\n"
            "  AND a.observed_at IS NOT NULL\n"
            "  AND REGEXP_LIKE(TRIM(a.recipient_id), '^-?[0-9]+$')\n"
            f"  AND TRY_CAST(TRIM(a.recipient_id) AS BIGINT) IS NOT NULL{_wm_top('a')}"
        )
    if table_name == "transfermarkt_national_career":
        return (
            "SELECT COUNT(DISTINCT ROW(\n"
            "    TRY_CAST(TRIM(n.player_id) AS BIGINT),\n"
            "    TRY_CAST(TRIM(n.national_team_id) AS BIGINT),\n"
            "    TRIM(n.period),\n"
            "    n.observed_at\n"
            ")) AS expected_rows\n"
            f"FROM {_bronze_from('transfermarkt_national_career_aggregate_observations')} n\n"
            "WHERE n.period IS NOT NULL\n"
            "  AND TRIM(n.period) <> ''\n"
            "  AND n.observed_at IS NOT NULL\n"
            "  AND n.metric IS NOT NULL\n"
            "  AND LOWER(TRIM(n.metric)) IN ('appearances', 'goals')\n"
            "  AND REGEXP_LIKE(TRIM(n.player_id), '^-?[0-9]+$')\n"
            "  AND TRY_CAST(TRIM(n.player_id) AS BIGINT) IS NOT NULL\n"
            "  AND REGEXP_LIKE(TRIM(n.national_team_id), '^-?[0-9]+$')\n"
            f"  AND TRY_CAST(TRIM(n.national_team_id) AS BIGINT) IS NOT NULL{_wm_top('n')}"
        )
    if table_name == "transfermarkt_player_representation":
        return (
            "SELECT COUNT(DISTINCT ROW(\n"
            "    TRY_CAST(TRIM(r.player_id) AS BIGINT),\n"
            "    TRIM(r.relation_type),\n"
            "    TRIM(r.representative_key),\n"
            "    r.observed_at\n"
            ")) AS expected_rows\n"
            f"FROM {_bronze_from('transfermarkt_player_representation_observations')} r\n"
            "WHERE r.relation_type IS NOT NULL\n"
            "  AND TRIM(r.relation_type) <> ''\n"
            "  AND r.representative_key IS NOT NULL\n"
            "  AND TRIM(r.representative_key) <> ''\n"
            "  AND r.observed_at IS NOT NULL\n"
            "  AND REGEXP_LIKE(TRIM(r.player_id), '^-?[0-9]+$')\n"
            f"  AND TRY_CAST(TRIM(r.player_id) AS BIGINT) IS NOT NULL{_wm_top('r')}"
        )
    if table_name == "transfermarkt_club_staff":
        return (
            f"WITH {_club_staff_ctes(_bronze_from, _wm_and)},\n"
            "lagged AS (\n"
            "    SELECT\n"
            "        LAG(d.observed_at) OVER w AS prev_observed_at,\n"
            "        d.person_slug, LAG(d.person_slug) OVER w AS prev_person_slug,\n"
            "        d.person_name, LAG(d.person_name) OVER w AS prev_person_name,\n"
            "        d.appointed_date, LAG(d.appointed_date) OVER w AS prev_appointed_date,\n"
            "        d.observation_status, LAG(d.observation_status) OVER w AS prev_observation_status,\n"
            "        d.status_reason, LAG(d.status_reason) OVER w AS prev_status_reason\n"
            "    FROM dedup d\n"
            "    WINDOW w AS (\n"
            "        PARTITION BY d.club_id, d.person_id, d.section, d.role\n"
            "        ORDER BY d.observed_at ASC\n"
            "    )\n"
            "),\n"
            "flagged AS (\n"
            "    SELECT\n"
            "        CASE\n"
            "            WHEN prev_observed_at IS NULL\n"
            "              OR person_slug IS DISTINCT FROM prev_person_slug\n"
            "              OR person_name IS DISTINCT FROM prev_person_name\n"
            "              OR appointed_date IS DISTINCT FROM prev_appointed_date\n"
            "              OR observation_status IS DISTINCT FROM prev_observation_status\n"
            "              OR status_reason IS DISTINCT FROM prev_status_reason\n"
            "            THEN 1\n"
            "            ELSE 0\n"
            "        END AS is_new_state\n"
            "    FROM lagged\n"
            ")\n"
            "SELECT CAST(COALESCE(SUM(is_new_state), 0) AS BIGINT) AS expected_rows\n"
            "FROM flagged"
        )
    if table_name == "transfermarkt_referee_aggregates":
        return (
            "SELECT COUNT(DISTINCT ROW(\n"
            "    TRY_CAST(TRIM(r.referee_id) AS BIGINT),\n"
            "    UPPER(TRIM(r.competition_id)),\n"
            "    TRIM(r.edition_id),\n"
            "    TRIM(r.metric),\n"
            "    r.observed_at\n"
            ")) AS expected_rows\n"
            f"FROM {_bronze_from('transfermarkt_referee_aggregate_observations')} r\n"
            "WHERE r.competition_id IS NOT NULL\n"
            "  AND TRIM(r.competition_id) <> ''\n"
            "  AND r.edition_id IS NOT NULL\n"
            "  AND TRIM(r.edition_id) <> ''\n"
            "  AND r.metric IS NOT NULL\n"
            "  AND TRIM(r.metric) <> ''\n"
            "  AND r.observed_at IS NOT NULL\n"
            "  AND REGEXP_LIKE(TRIM(r.referee_id), '^-?[0-9]+$')\n"
            f"  AND TRY_CAST(TRIM(r.referee_id) AS BIGINT) IS NOT NULL{_wm_top('r')}"
        )

    raise AssertionError(f"Unhandled table in Bronze reconciliation: {table_name}")


def build_lag_compression_bronze_obs_sql(
    table_name: str,
    *,
    as_of_utc: Optional[str] = None,
    max_ingested_at_utc: Optional[str] = None,
) -> str:
    """Count deduped Bronze observations entering LAG() compression."""
    if table_name not in LAG_COMPRESSED_TABLES:
        raise ValueError(f"{table_name!r} is not a LAG-compressed table")
    as_of_clause, ts_lit = _bronze_time_clauses(
        as_of_utc=as_of_utc, max_ingested_at_utc=max_ingested_at_utc,
    )

    def _bronze_from(tbl: str) -> str:
        return f"{SILVER_CATALOG}.{BRONZE_SCHEMA}.{tbl}{as_of_clause}"

    def _wm_and(alias: str) -> str:
        return f"\n          AND {alias}._ingested_at <= {ts_lit}" if ts_lit else ""

    if table_name == "transfermarkt_player_observations":
        return f"WITH {_player_obs_ctes(_bronze_from, _wm_and)}\nSELECT COUNT(*) AS bronze_obs_rows\nFROM merged"
    return f"WITH {_club_staff_ctes(_bronze_from, _wm_and)}\nSELECT COUNT(*) AS bronze_obs_rows\nFROM dedup"


def build_lag_compression_silver_audit_sql(table_name: str) -> str:
    """Audit observation_count sum and interval ordering on a LAG-compressed Silver table."""
    if table_name not in LAG_COMPRESSED_TABLES:
        raise ValueError(f"{table_name!r} is not a LAG-compressed table")
    return (
        "SELECT\n"
        "    CAST(COALESCE(SUM(observation_count), 0) AS BIGINT) AS sum_observation_count,\n"
        "    COUNT_IF(first_observed_at > last_observed_at OR observation_count < 1 OR observation_count IS NULL) AS invalid_interval_rows\n"
        f"FROM {SILVER_SCHEMA_FQN}.{table_name}"
    )


def build_silver_table_reconciliation_sql(table_meta: TransfermarktSilverTable) -> str:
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
    return (
        "SELECT\n"
        "    COUNT(*) AS silver_rows,\n"
        f"    {distinct_expr} AS distinct_pk_rows,\n"
        f"    COUNT_IF({null_pk_cond}) AS null_pk_rows,\n"
        "    COUNT_IF(_silver_created_at IS NULL) AS null_created_at_rows\n"
        f"FROM {SILVER_SCHEMA_FQN}.{table_meta.table_name}"
    )


def build_competition_id_collision_sql() -> str:
    """Check for 0 UPPER(competition_id) collisions in Bronze registry tables."""
    return (
        "SELECT 'transfermarkt_competitions' AS table_name, COUNT(*) AS collision_groups\n"
        "FROM (\n"
        "    SELECT UPPER(TRIM(competition_id)) AS norm_id\n"
        f"    FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.transfermarkt_competitions\n"
        "    WHERE competition_id IS NOT NULL AND TRIM(competition_id) <> ''\n"
        "    GROUP BY UPPER(TRIM(competition_id))\n"
        "    HAVING COUNT(DISTINCT TRIM(competition_id)) > 1\n"
        ") c\n"
        "UNION ALL\n"
        "SELECT 'transfermarkt_competition_editions' AS table_name, COUNT(*) AS collision_groups\n"
        "FROM (\n"
        "    SELECT UPPER(TRIM(competition_id)) AS norm_id, TRIM(edition_id) AS norm_ed\n"
        f"    FROM {SILVER_CATALOG}.{BRONZE_SCHEMA}.transfermarkt_competition_editions\n"
        "    WHERE competition_id IS NOT NULL AND TRIM(competition_id) <> ''\n"
        "      AND edition_id IS NOT NULL AND TRIM(edition_id) <> ''\n"
        "    GROUP BY UPPER(TRIM(competition_id)), TRIM(edition_id)\n"
        "    HAVING COUNT(DISTINCT TRIM(competition_id)) > 1\n"
        ") e"
    )


def build_competition_id_case_sql(included_tables: Sequence[str]) -> str:
    """Check that all normalized competition_id columns in Silver are uppercase trimmed."""
    included = set(included_tables)
    branches = [
        (
            f"SELECT {_sql_str(tbl)} AS table_name, {_sql_str(col)} AS column_name,\n"
            f"       COUNT_IF({col} IS NOT NULL AND {col} <> UPPER(TRIM({col}))) AS bad_case_rows\n"
            f"FROM {SILVER_SCHEMA_FQN}.{tbl}"
        )
        for tbl, col in COMPETITION_ID_COLUMNS
        if tbl in included
    ]
    if not branches:
        raise ValueError("build_competition_id_case_sql requires at least one matching table")
    return "\nUNION ALL\n".join(branches)


def build_market_value_invariant_sql() -> str:
    """Check is_value_removed <=> value_eur IS NULL invariant on market_value_points."""
    return (
        "SELECT\n"
        "    COUNT_IF(is_value_removed IS NULL) AS null_flag_rows,\n"
        "    COUNT_IF(is_value_removed = TRUE AND value_eur IS NOT NULL) AS removed_with_value_rows,\n"
        "    COUNT_IF(is_value_removed = FALSE AND value_eur IS NULL) AS active_without_value_rows,\n"
        "    COUNT_IF(is_value_removed = TRUE) AS removed_total_rows,\n"
        "    COUNT_IF(is_value_removed = FALSE) AS active_total_rows\n"
        f"FROM {SILVER_SCHEMA_FQN}.transfermarkt_market_value_points"
    )


def build_transfer_fee_kind_sql() -> str:
    """Return fee_kind breakdown and fee_eur invariant counters on transfer_events."""
    return (
        "SELECT\n"
        "    fee_kind,\n"
        "    COUNT(*) AS row_count,\n"
        "    COUNT_IF(fee_eur = 0) AS zero_fee_rows,\n"
        "    COUNT_IF(fee_eur < 0) AS negative_fee_rows,\n"
        "    COUNT_IF(fee_eur IS NOT NULL) AS non_null_fee_rows\n"
        f"FROM {SILVER_SCHEMA_FQN}.transfermarkt_transfer_events\n"
        "GROUP BY fee_kind"
    )


def build_observation_status_enum_sql(included_tables: Sequence[str]) -> str:
    """Collect distinct non-null observation_status values across all included Silver tables."""
    included = set(included_tables)
    branches = [
        (
            f"SELECT {_sql_str(tbl)} AS table_name, {_sql_str(col)} AS column_name,\n"
            f"       {col} AS status_value, COUNT(*) AS row_count\n"
            f"FROM {SILVER_SCHEMA_FQN}.{tbl}\n"
            f"WHERE {col} IS NOT NULL\n"
            f"GROUP BY {col}"
        )
        for tbl, col in OBSERVATION_STATUS_COLUMNS
        if tbl in included
    ]
    if not branches:
        raise ValueError("build_observation_status_enum_sql requires at least one matching table")
    return "\nUNION ALL\n".join(branches)


# ---------------------------------------------------------------------------
# Concurrent Bronze watermark helpers & full reconciliation entrypoint
# ---------------------------------------------------------------------------


def _query_silver_min_created_at_utc(cur: Any, table_name: str) -> Optional[str]:
    _validate_identifier(table_name, "table")
    rows = _run(
        cur,
        "SELECT CAST(CAST(AT_TIMEZONE(MIN(_silver_created_at), 'UTC') AS TIMESTAMP(6)) AS VARCHAR) "
        f"FROM {SILVER_SCHEMA_FQN}.{table_name}",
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


def _query_bronze_at_watermark(
    cur: Any,
    sql_builder: Callable[..., str],
    table_name: str,
    *,
    watermark_utc: str,
) -> int:
    try:
        rows = _run(cur, sql_builder(table_name, as_of_utc=watermark_utc))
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
        rows = _run(cur, sql_builder(table_name, max_ingested_at_utc=watermark_utc))
    rows = rows or [(0,)]
    return int(rows[0][0] or 0)


def _verify_concurrent_bronze_delta(
    cur: Any,
    table_name: str,
    *,
    silver_count: int,
    expected_bronze: int,
    sql_builder: Callable[..., str] = build_bronze_reconciliation_sql,
) -> Optional[int]:
    """Verify ``silver_count < expected_bronze`` came only from appends after CTAS started."""
    wm = _query_silver_min_created_at_utc(cur, table_name)
    if not wm:
        return None
    if silver_count == _query_bronze_at_watermark(cur, sql_builder, table_name, watermark_utc=wm):
        return expected_bronze - silver_count
    return None


def _evaluate_market_value_invariants(
    cur: Any, problems: List[str], audit_counters: Dict[str, Any],
) -> None:
    rows = _run(cur, build_market_value_invariant_sql()) or [(0, 0, 0, 0, 0)]
    null_flag, removed_with_val, active_without_val, removed_total, active_total = (
        int(x or 0) for x in rows[0]
    )
    audit_counters["market_value_invariants"] = {
        "null_flag_rows": null_flag,
        "removed_with_value_rows": removed_with_val,
        "active_without_value_rows": active_without_val,
        "removed_total_rows": removed_total,
        "active_total_rows": active_total,
    }
    if null_flag > 0:
        problems.append(
            f"transfermarkt_market_value_points: {null_flag} row(s) with NULL is_value_removed"
        )
    if removed_with_val > 0:
        problems.append(
            f"transfermarkt_market_value_points: {removed_with_val} row(s) violate is_value_removed=true => value_eur IS NULL"
        )
    if active_without_val > 0:
        problems.append(
            f"transfermarkt_market_value_points: {active_without_val} row(s) violate is_value_removed=false => value_eur IS NOT NULL"
        )


def _evaluate_transfer_fee_invariants(
    cur: Any, problems: List[str], audit_counters: Dict[str, Any],
) -> None:
    rows = _run(cur, build_transfer_fee_kind_sql())
    allowed = set(ALLOWED_FEE_KINDS)
    breakdown: Dict[str, Dict[str, int]] = {}
    for fee_kind_raw, row_count_raw, zero_raw, neg_raw, non_null_raw in rows:
        kind = "<NULL>" if fee_kind_raw is None else str(fee_kind_raw)
        row_cnt = int(row_count_raw or 0)
        zero_cnt = int(zero_raw or 0)
        neg_cnt = int(neg_raw or 0)
        non_null_cnt = int(non_null_raw or 0)
        breakdown[kind] = {
            "rows": row_cnt,
            "zero_fee_rows": zero_cnt,
            "negative_fee_rows": neg_cnt,
            "non_null_fee_rows": non_null_cnt,
        }
        if fee_kind_raw is None or kind not in allowed:
            problems.append(
                f"transfermarkt_transfer_events: invalid fee_kind={kind!r} ({row_cnt} row(s))"
            )
            continue
        if neg_cnt > 0:
            problems.append(
                f"transfermarkt_transfer_events: {neg_cnt} row(s) with negative fee_eur for fee_kind={kind!r}"
            )
        if kind == "free":
            if zero_cnt != row_cnt:
                problems.append(
                    f"transfermarkt_transfer_events: free transfers must have fee_eur=0 "
                    f"(zero={zero_cnt} != rows={row_cnt})"
                )
        else:
            if zero_cnt > 0:
                problems.append(
                    f"transfermarkt_transfer_events: {zero_cnt} row(s) have fee_eur=0 for fee_kind={kind!r} "
                    "(only 'free' may have fee_eur=0)"
                )
        if kind in ("undisclosed", "unknown") and non_null_cnt > 0:
            problems.append(
                f"transfermarkt_transfer_events: {non_null_cnt} row(s) have non-null fee_eur for fee_kind={kind!r}"
            )
    audit_counters["transfer_fee_kind_breakdown"] = breakdown


def _evaluate_observation_status_enum(
    cur: Any,
    included_tables: Sequence[str],
    problems: List[str],
    audit_counters: Dict[str, Any],
) -> None:
    if not any(tbl in set(included_tables) for tbl, _ in OBSERVATION_STATUS_COLUMNS):
        audit_counters["observation_status_breakdown"] = {}
        audit_counters["unknown_observation_statuses"] = []
        return
    rows = _run(cur, build_observation_status_enum_sql(included_tables))
    allowed = set(ALLOWED_OBSERVATION_STATUSES)
    breakdown: Dict[str, Dict[str, int]] = {}
    unknown: List[Dict[str, Any]] = []
    for tbl, col, status_val, row_cnt in rows:
        key = f"{tbl}.{col}"
        status_str = str(status_val)
        cnt = int(row_cnt or 0)
        breakdown.setdefault(key, {})[status_str] = cnt
        if status_str not in allowed:
            entry = {"table": str(tbl), "column": str(col), "status": status_str, "rows": cnt}
            unknown.append(entry)
            logger.error(
                "ALERT: unknown observation_status detected: %s.%s=%r (%d row(s))",
                tbl,
                col,
                status_str,
                cnt,
            )
            problems.append(
                f"{tbl}.{col}: unknown observation_status {status_str!r} ({cnt} row(s))"
            )
    audit_counters["observation_status_breakdown"] = breakdown
    audit_counters["unknown_observation_statuses"] = unknown


def reconcile_transfermarkt_silver_with_bronze(**context: Any) -> Dict[str, Any]:
    """Verify Bronze parity, PK hygiene, competition_id case, MV/fee invariants & status enum."""
    _, exclude_tables = _resolve_params(context)
    excluded_set = set(exclude_tables)
    active_tables = [t for t in TRANSFERMARKT_SILVER_TABLES if t.table_name not in excluded_set]
    included_names = [t.table_name for t in active_tables]
    problems: List[str] = []
    report: Dict[str, Dict[str, int]] = {}
    audit_counters: Dict[str, Any] = {}

    with transfermarkt_trino_cursor() as cur:
        # 1. Row & PK parity across all active Silver tables
        for table_meta in active_tables:
            table_name = table_meta.table_name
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

            if silver_count <= 0:
                problems.append(f"{table_name}: silver has 0 rows (expected > 0)")
            if silver_count != expected_bronze:
                delta: Optional[int] = None
                if 0 < silver_count < expected_bronze:
                    delta = _verify_concurrent_bronze_delta(
                        cur, table_name,
                        silver_count=silver_count,
                        expected_bronze=expected_bronze,
                    )
                if delta is not None:
                    report[table_name]["concurrent_bronze_delta"] = delta
                    logger.info(
                        "Transfermarkt Silver %s reconciled at build watermark "
                        "(%d rows; +%d concurrent Bronze row(s) after CTAS started)",
                        table_name, silver_count, delta,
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

            if table_name in LAG_COMPRESSED_TABLES:
                obs_rows = _run(cur, build_lag_compression_bronze_obs_sql(table_name)) or [(0,)]
                audit_rows = _run(cur, build_lag_compression_silver_audit_sql(table_name)) or [(0, 0)]
                expected_obs = int(obs_rows[0][0] or 0)
                sum_obs = int(audit_rows[0][0] or 0)
                invalid_intervals = int(audit_rows[0][1] or 0)
                audit_counters.setdefault("lag_compression", {})[table_name] = {
                    "silver_states": silver_count,
                    "sum_observation_count": sum_obs,
                    "expected_bronze_obs": expected_obs,
                    "invalid_interval_rows": invalid_intervals,
                }
                if invalid_intervals > 0:
                    problems.append(
                        f"{table_name}: {invalid_intervals} row(s) with invalid LAG interval bounds"
                    )
                if sum_obs != expected_obs:
                    obs_delta: Optional[int] = None
                    if sum_obs < expected_obs:
                        obs_delta = _verify_concurrent_bronze_delta(
                            cur, table_name,
                            silver_count=sum_obs,
                            expected_bronze=expected_obs,
                            sql_builder=build_lag_compression_bronze_obs_sql,
                        )
                    if obs_delta is None:
                        problems.append(
                            f"{table_name}: sum_observation_count={sum_obs} != expected_bronze_obs={expected_obs}"
                        )
                    else:
                        audit_counters["lag_compression"][table_name]["concurrent_obs_delta"] = obs_delta

        # 2. UPPER(competition_id) collisions in Bronze & normalization in Silver
        collision_rows = _run(cur, build_competition_id_collision_sql())
        collisions: Dict[str, int] = {}
        for tbl, cnt_raw in collision_rows:
            cnt = int(cnt_raw or 0)
            collisions[str(tbl)] = cnt
            if cnt > 0:
                problems.append(f"{tbl}: {cnt} UPPER(competition_id) collision group(s) in Bronze")
        audit_counters["competition_id_collisions"] = collisions

        if any(tbl in set(included_names) for tbl, _ in COMPETITION_ID_COLUMNS):
            case_rows = _run(cur, build_competition_id_case_sql(included_names))
            bad_case: Dict[str, int] = {}
            for tbl, col, cnt_raw in case_rows:
                cnt = int(cnt_raw or 0)
                bad_case[f"{tbl}.{col}"] = cnt
                if cnt > 0:
                    problems.append(
                        f"{tbl}.{col}: {cnt} row(s) not normalized to UPPER(TRIM(competition_id))"
                    )
            audit_counters["competition_id_bad_case"] = bad_case

        # 3. Market value removed invariant
        if "transfermarkt_market_value_points" not in excluded_set:
            _evaluate_market_value_invariants(cur, problems, audit_counters)

        # 4. Transfer fee_kind breakdown & fee_eur=0 invariant
        if "transfermarkt_transfer_events" not in excluded_set:
            _evaluate_transfer_fee_invariants(cur, problems, audit_counters)

        # 5. Closed observation_status enum check (alert on unknown status)
        _evaluate_observation_status_enum(cur, included_names, problems, audit_counters)

    logger.info("Transfermarkt Silver reconciliation summary: %s", report)
    logger.info("Transfermarkt Silver audit counters: %s", audit_counters)
    if problems:
        _raise_task_error("Transfermarkt Silver reconciliation failed: " + "; ".join(problems))

    return {
        "status": "success",
        "excluded_tables": list(exclude_tables),
        "tables": report,
        "audit_counters": audit_counters,
    }
