"""FotMob Silver core build into an inactive A/B slot (#2020, epic #1677).

Like :mod:`utils.silver_slots`, this module has no Airflow or Trino-client
imports: every step takes a DB-API cursor and emits plain Trino SQL, so the DAG
``dag_transform_fotmob_silver_v2``, a host-side pilot and the unit tests share
one contract.

* The 24 core tables (``dags/sql/silver/fotmob_*.sql.j2``) are built into
  ``<table>_<slot>`` of the slot readers do not see
  (:func:`silver_slots.inactive_slot`); :func:`switch_reader` publishes one
  state pointer used by permanent views. Separate SQL queries may select
  different versions. Reader barriers drain older transactions before slot
  reuse and publication; writers must be serialized.
* Context tables (15, partitioned by ``competition_id, source_season_key``) are
  rebuilt per partition with ``DELETE`` + ``INSERT``, in batches of one
  competition.  A partition is rebuilt when its change signal (max
  ``_observed_at``, max ``_ingested_at`` and row count of its bronze
  ``_current`` views) differs from the signal recorded for *this slot* in the
  build-state table; a batch that
  runs out of memory is split in half.  Match tables read the whole competition
  calendar and the cards of every season key the batch's matches carry
  (``keys(S)``: a split-season card lies under the parent key).
* Global tables (9) are rebuilt whole when their signal changes, optionally in
  ``mod(<key>, N)`` buckets (players do not fit the 3 GB query limit).
* Build state is written after each batch, so a failed run resumes where it
  stopped.  Both slots start empty: the first two runs are full builds.  The
  state carries the sha256 of the template: compatible changes clear and
  rebuild the slot. Schema changes require a migration.
"""
from __future__ import annotations

import hashlib
import logging
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable

if __package__:
    from .silver_reader_barrier import drain_readers
    from .silver_slots import (
        SlotSpec,
        advance,
        assert_reader_revision,
        bootstrap,
        inactive_slot,
        other_slot,
        prepare_reader_views,
        read_reader_state,
        rollback,
        slotted_relation,
    )
else:
    from utils.silver_reader_barrier import drain_readers
    from utils.silver_slots import (
        SlotSpec,
        advance,
        assert_reader_revision,
        bootstrap,
        inactive_slot,
        other_slot,
        prepare_reader_views,
        read_reader_state,
        rollback,
        slotted_relation,
    )

_LOG = logging.getLogger(__name__)

MATCH_TABLES = (
    'fotmob_matches', 'fotmob_match_teams', 'fotmob_match_team_stats',
    'fotmob_match_lineups', 'fotmob_match_player_stats', 'fotmob_match_events',
    'fotmob_shots', 'fotmob_match_momentum',
)
HEATMAP_TABLES = (
    'fotmob_match_heatmaps', 'fotmob_match_heatmap_points',
)
SEASON_CONTEXT_TABLES = (
    'fotmob_season_stages', 'fotmob_standings', 'fotmob_season_teams',
    'fotmob_leaderboards', 'fotmob_playoff_brackets',
)
GLOBAL_TABLES = (
    'fotmob_competitions', 'fotmob_competition_seasons',
    'fotmob_competition_season_history', 'fotmob_players', 'fotmob_player_career',
    'fotmob_player_market_values', 'fotmob_teams', 'fotmob_team_squads',
    'fotmob_transfers',
)
ALL_TABLES = MATCH_TABLES + HEATMAP_TABLES + SEASON_CONTEXT_TABLES + GLOBAL_TABLES
FAMILIES = {
    'match': MATCH_TABLES,
    'heatmap': HEATMAP_TABLES,
    'season': SEASON_CONTEXT_TABLES,
    'global': GLOBAL_TABLES,
}
PARTITION_COLUMNS = ('competition_id', 'source_season_key')

CALENDAR_VIEW = 'fotmob_matches_current'
PAYLOAD_VIEW = 'fotmob_match_payloads_current'
HEATMAP_ASSETS_VIEW = 'fotmob_heatmap_assets_current'
HEATMAP_POINTS_VIEW = 'fotmob_heatmap_points_current'
HEATMAP_IDENTITIES_VIEW = 'fotmob_heatmap_player_identities_current'
HEATMAP_PRIMARY_VIEW = {
    'fotmob_match_heatmaps': HEATMAP_ASSETS_VIEW,
    'fotmob_match_heatmap_points': HEATMAP_POINTS_VIEW,
}
# Bronze views read by each table; their max(_observed_at)/count(*) is the change signal.
SIGNAL_SOURCES = {
    **{table: (PAYLOAD_VIEW, CALENDAR_VIEW) for table in MATCH_TABLES},
    'fotmob_match_heatmaps': (HEATMAP_ASSETS_VIEW, CALENDAR_VIEW),
    'fotmob_match_heatmap_points': (
        HEATMAP_POINTS_VIEW, HEATMAP_IDENTITIES_VIEW, PAYLOAD_VIEW, CALENDAR_VIEW,
    ),
    'fotmob_season_stages': ('fotmob_season_stages_current',),
    'fotmob_standings': ('fotmob_standings_current',),
    'fotmob_season_teams': ('fotmob_season_teams_current',),
    'fotmob_leaderboards': ('fotmob_leaderboards_current', 'fotmob_leaderboard_categories_current'),
    'fotmob_playoff_brackets': ('fotmob_playoff_brackets_current',),
    'fotmob_competitions': ('fotmob_competitions_current',),
    'fotmob_competition_seasons': ('fotmob_competition_seasons_current',),
    'fotmob_competition_season_history': ('fotmob_competition_season_history_current',),
    'fotmob_players': ('fotmob_player_snapshots_current',),
    'fotmob_player_career': ('fotmob_player_snapshots_current',),
    'fotmob_player_market_values': ('fotmob_player_snapshots_current',),
    'fotmob_teams': ('fotmob_team_snapshots_current',),
    'fotmob_team_squads': ('fotmob_squad_snapshots_current',),
    'fotmob_transfers': ('fotmob_transfer_events_current',),
}
# Bronze views whose raw competition_id is varchar (the rest are bigint).
VARCHAR_COMPETITION_VIEWS = frozenset({
    PAYLOAD_VIEW, 'fotmob_leaderboard_categories_current', 'fotmob_competitions_current',
    'fotmob_competition_seasons_current', 'fotmob_competition_season_history_current',
})
# Global tables with fotmob_season_scope: built whole, narrowed only by competition.
SEASON_GLOBAL_TABLES = GLOBAL_TABLES[:3]
BUCKET_KEY = {
    'fotmob_players': 'player_id',
    'fotmob_player_career': 'player_id',
    'fotmob_player_market_values': 'player_id',
    'fotmob_teams': 'team_id',
    'fotmob_team_squads': 'team_id',
    'fotmob_transfers': 'from_base(substr(transfer_event_id, 1, 6), 16)',
}
DEFAULT_BUCKETS = {
    'fotmob_players': 8, 'fotmob_player_career': 4, 'fotmob_player_market_values': 4,
    'fotmob_teams': 2,
}
# Merged by the DAG over silver_tasks._PARTITION_STAGED_SESSION_PROPERTIES.
SESSION_PROPERTIES = {
    'query_max_memory': '3GB',
    'query_max_total_memory': '5GB',
    'query_max_run_time': '30m',
    'enable_dynamic_filtering': 'false',
}

_MATCH_KEY_BEGIN = '-- fotmob_match_key:begin'
_MATCH_KEY_END = '-- fotmob_match_key:end'

_MEMORY_ERROR = re.compile(
    r'EXCEEDED_LOCAL_MEMORY_LIMIT|EXCEEDED_GLOBAL_MEMORY_LIMIT|exceeded .*memory limit', re.I,
)
_PLACEHOLDER = re.compile(r'\{\{\s*[A-Za-z_][A-Za-z0-9_]*\s*\}\}')
_CATALOG_SCHEMA = re.compile(r'[a-z0-9_]+\.[a-z0-9_]+')
_QUALIFIED = re.compile(r'[a-z0-9_]+\.[a-z0-9_]+\.[a-z0-9_]+')

# A change signal: (max(_observed_at), max(_ingested_at) as Trino varchar or None, row count).
Signal = tuple
EMPTY_SIGNAL = (None, None, 0)
# Build-state row marking "a build of this run touches the slot" (rollback guard).
BUILD_MARKER = '__build__'
ROLLED_BACK_SHA = 'rolled_back'


@dataclass(frozen=True)
class BuildConfig:
    schema: str = 'iceberg.silver'
    reader_state_table: str = 'iceberg.ops.fotmob_reader_state'
    build_state_table: str = 'iceberg.ops.fotmob_silver_build_state'
    sql_dir: Path = Path('/opt/airflow/dags/sql/silver')
    competitions: tuple[int, ...] = ()
    season_prefixes: tuple[str, ...] = ()
    tables: tuple[str, ...] = ALL_TABLES
    max_partitions_per_batch: int = 30
    entity_buckets: dict[str, int] | None = None
    full_rebuild: bool = False

    def __post_init__(self) -> None:
        if not _CATALOG_SCHEMA.fullmatch(self.schema):
            raise ValueError(f'schema must be <catalog>.<schema>, got {self.schema!r}')
        for name in (self.reader_state_table, self.build_state_table):
            if not _QUALIFIED.fullmatch(name):
                raise ValueError(f'state table must be <catalog>.<schema>.<table>, got {name!r}')
        object.__setattr__(self, 'sql_dir', Path(self.sql_dir))
        object.__setattr__(self, 'competitions', tuple(int(c) for c in self.competitions))
        raw_prefixes = tuple(self.season_prefixes)
        prefixes = tuple(str(p).strip() for p in raw_prefixes)
        if any(not p for p in prefixes):
            raise ValueError('season_prefixes must contain non-empty strings')
        object.__setattr__(self, 'season_prefixes', prefixes)
        tables = tuple(self.tables)
        if not tables:
            raise ValueError('tables must name at least one FotMob Silver table')
        unknown = sorted(set(tables) - set(ALL_TABLES))
        if unknown:
            raise ValueError(f'unknown FotMob Silver tables: {unknown}')
        object.__setattr__(self, 'tables', tables)
        if int(self.max_partitions_per_batch) < 1:
            raise ValueError('max_partitions_per_batch must be >= 1')
        for table, buckets in (self.entity_buckets or {}).items():
            if table not in GLOBAL_TABLES or int(buckets) < 1:
                raise ValueError(f'entity_buckets: bad entry {table!r}={buckets!r}')
            if int(buckets) > 1 and table not in BUCKET_KEY:
                raise ValueError(f'entity_buckets: {table} has no bucket key')

    def buckets(self, table: str) -> int:
        return int((self.entity_buckets or {}).get(table, DEFAULT_BUCKETS.get(table, 1)))

    def season_in_scope(self, season_key: str) -> bool:
        if not self.season_prefixes:
            return True
        return any(season_key.startswith(prefix) for prefix in self.season_prefixes)


def slot_spec(cfg: BuildConfig) -> SlotSpec:
    return SlotSpec(
        source='fotmob', schema=cfg.schema, tables=cfg.tables, state_selected=True,
        state_table=cfg.reader_state_table,
    )


# --- SQL helpers ------------------------------------------------------------

def _run(cur, sql: str) -> list:
    """Run one statement and consume its result (Trino commits on fetch)."""
    cur.execute(sql)
    return cur.fetchall()


def _int(value: Any) -> str:
    return str(int(value))


def _str(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _in(values: Iterable[Any]) -> str:
    return ', '.join(_str(v) for v in sorted(values))


def _is_memory_error(exc: BaseException) -> bool:
    return bool(_MEMORY_ERROR.search(str(exc)))


def render_scoped_sql(
    table: str,
    sql_dir: Path,
    *,
    calendar_scope: str = 'TRUE',
    payload_scope: str = 'TRUE',
    heatmap_scope: str = 'TRUE',
    season_scope: str = 'TRUE',
    entity_scope: str = 'TRUE',
) -> str:
    """Render one core template; every scope placeholder is always passed."""
    if __package__:
        from .medallion_config import render_sql_template
    else:
        from utils.medallion_config import render_sql_template

    sql = render_sql_template(
        Path(sql_dir) / f'{table}.sql.j2',
        fotmob_calendar_scope=calendar_scope,
        fotmob_payload_scope=payload_scope,
        fotmob_heatmap_scope=heatmap_scope,
        fotmob_season_scope=season_scope,
        fotmob_entity_scope=entity_scope,
    )
    code = re.sub(r'/\*.*?\*/', '', re.sub(r'--[^\n]*', '', sql), flags=re.S)
    left = _PLACEHOLDER.search(code)
    if left:  # an inline placeholder render_sql_template leaves as-is
        raise ValueError(f'{table}: placeholder left unrendered: {left.group(0)}')
    return sql.strip().rstrip(';').strip()


def wrap_select(sql: str, where: str = 'TRUE') -> str:
    return (
        'SELECT *, CAST(current_timestamp AS TIMESTAMP(6) WITH TIME ZONE) AS _silver_created_at\n'
        f'FROM (\n{sql}\n) src\nWHERE {where}'
    )


def _partition_where(comp: int, keys: Iterable[str], *, text_competition: bool = False) -> str:
    competition = _str(int(comp)) if text_competition else _int(comp)
    return f'competition_id = {competition} AND source_season_key IN ({_in(keys)})'


def _group_items_by_comp(items: Iterable[tuple[int, str]]) -> list[tuple[int, list[str]]]:
    grouped: dict[int, set[str]] = {}
    for comp, key in items:
        grouped.setdefault(int(comp), set()).add(str(key))
    return [(comp, sorted(grouped[comp])) for comp in sorted(grouped)]


def _partitions_where(items: Iterable[tuple[int, str]], *, text_competition: bool = False) -> str:
    grouped = _group_items_by_comp(items)
    if not grouped:
        raise ValueError('items must not be empty')
    if len(grouped) == 1:
        comp, keys = grouped[0]
        return _partition_where(comp, keys, text_competition=text_competition)
    return '(' + ' OR '.join(
        f'({_partition_where(comp, keys, text_competition=text_competition)})'
        for comp, keys in grouped
    ) + ')'


def _competitions_where(comps: Iterable[int], *, text_competition: bool = False) -> str:
    ordered = sorted({int(c) for c in comps})
    if not ordered:
        raise ValueError('competitions must not be empty')
    render = (lambda c: _str(c)) if text_competition else _int
    if len(ordered) == 1:
        return f'competition_id = {render(ordered[0])}'
    return f'competition_id IN ({", ".join(render(c) for c in ordered)})'


def _competition_filter(view: str, competitions: Iterable[int]) -> str:
    render = (lambda c: _str(int(c))) if view in VARCHAR_COMPETITION_VIEWS else _int
    return f'competition_id IN ({", ".join(render(c) for c in sorted(competitions))})'


def _table_exists(cur, schema: str, name: str) -> bool:
    catalog, schema_name = schema.split('.')
    rows = _run(cur, f"""
SELECT table_name
FROM {catalog}.information_schema.tables
WHERE table_schema = {_str(schema_name)}
  AND table_name = {_str(name)}
""".strip())
    return bool(rows)


# --- change signals and partition plan --------------------------------------

def _merge(a: Signal | None, b: Signal) -> Signal:
    if a is None:
        return b

    def latest(x, y):
        stamps = [v for v in (x, y) if v is not None]
        return max(stamps) if stamps else None
    return (latest(a[0], b[0]), latest(a[1], b[1]), a[2] + b[2])


def signal_sql(view: str, competitions: Iterable[int] = (), *, per_partition: bool = True) -> str:
    competitions = tuple(competitions)
    stamps = 'CAST(max(_observed_at) AS VARCHAR), CAST(max(_ingested_at) AS VARCHAR), count(*)'
    if not per_partition:
        where = f'\nWHERE {_competition_filter(view, competitions)}' if competitions else ''
        return f'SELECT {stamps}\nFROM iceberg.bronze.{view}{where}'
    where = [
        'TRY_CAST(competition_id AS BIGINT) IS NOT NULL',
        '  AND source_season_key IS NOT NULL',
        "  AND source_season_key <> ''",
    ]
    if competitions:
        where.append(f'  AND {_competition_filter(view, competitions)}')
    return '\n'.join([
        'SELECT TRY_CAST(competition_id AS BIGINT), source_season_key,',
        f'       {stamps}',
        f'FROM iceberg.bronze.{view}',
        'WHERE ' + '\n'.join(where),
        'GROUP BY 1, 2',
    ])


def _view_signals(cur, view: str, competitions: tuple, per_partition: bool) -> dict:
    if not per_partition:
        (observed, ingested, rows), = _run(cur, signal_sql(view, competitions, per_partition=False))
        return {(None, None): (observed, ingested, int(rows or 0))}
    return {
        (int(comp), str(key)): (observed, ingested, int(rows))
        for comp, key, observed, ingested, rows in _run(cur, signal_sql(view, competitions))
    }


def read_signals(cur, table: str, competitions: Iterable[int] = (),
                 cache: dict | None = None) -> dict:
    """``{(competition_id, season_key): signal}``; global tables: ``{(None, None): signal}``.

    ``cache`` keeps each bronze view's scan for the run (match tables share
    their views; players/career/market values share one snapshot view).
    """
    cache = {} if cache is None else cache
    per_partition = table not in GLOBAL_TABLES
    scope = tuple(competitions) if per_partition or table in SEASON_GLOBAL_TABLES else ()
    signals: dict = {}
    for view in SIGNAL_SOURCES[table]:
        key = ('signal', view, per_partition, scope)
        if key not in cache:
            cache[key] = _view_signals(cur, view, scope, per_partition)
        for part, signal in cache[key].items():
            signals[part] = _merge(signals.get(part), signal)
    return signals


def plan_competitions(cur, competitions: Iterable[int] = ()) -> dict:
    """Calendar plan ``{competition_id: {S: keys(S)}}``.

    ``keys(S)`` is the union of the calendar keys of every match listed under
    ``S``: the card of a split-season match may lie under any of them.  One
    row per (S, key) pair, no ARRAY (the Trino CLI JSON output drops arrays).
    """
    competitions = tuple(competitions)
    scope = f'\n      AND {_competition_filter(CALENDAR_VIEW, competitions)}' if competitions else ''
    rows = _run(cur, f"""
WITH cal AS (
    SELECT DISTINCT competition_id, match_id, source_season_key
    FROM iceberg.bronze.{CALENDAR_VIEW}
    WHERE competition_id IS NOT NULL
      AND match_id IS NOT NULL
      AND source_season_key IS NOT NULL
      AND source_season_key <> ''{scope}
)
SELECT DISTINCT a.competition_id, a.source_season_key AS output_key,
       b.source_season_key AS card_key
FROM cal a
JOIN cal b
  ON b.competition_id = a.competition_id
 AND b.match_id = a.match_id
""".strip())
    plan: dict = {}
    for comp, key, card_key in rows:
        plan.setdefault(int(comp), {}).setdefault(str(key), set()).add(str(card_key))
    return {comp: {key: frozenset(keys) for key, keys in parts.items()}
            for comp, parts in plan.items()}


def partition_signal(keys: Iterable[str], signals: dict, comp: int) -> Signal:
    signal = None
    for key in sorted(keys):
        if (comp, key) in signals:
            signal = _merge(signal, signals[(comp, key)])
    return signal if signal is not None else EMPTY_SIGNAL


def context_targets(cur, cfg: BuildConfig, table: str, cache: dict | None = None) -> dict:
    """``{competition_id: {S: (keys(S), signal)}}`` for one context table."""
    cache = {} if cache is None else cache
    signals = read_signals(cur, table, cfg.competitions, cache)
    if table in MATCH_TABLES:
        if 'plan' not in cache:
            cache['plan'] = plan_competitions(cur, cfg.competitions)
        plan = {comp: dict(parts) for comp, parts in cache['plan'].items()}
        for comp, key in signals:  # cards without a calendar row: output under their own key
            plan.setdefault(comp, {}).setdefault(key, frozenset({key}))
    elif table in HEATMAP_TABLES:
        if 'plan' not in cache:
            cache['plan'] = plan_competitions(cur, cfg.competitions)
        primary_view = HEATMAP_PRIMARY_VIEW[table]
        primary_key = ('signal', primary_view, True, tuple(cfg.competitions))
        primary_parts = set(cache.get(primary_key, ()))
        plan = {}
        for comp, parts in cache['plan'].items():
            matched = {
                key: keys for key, keys in parts.items()
                if any((comp, k) in primary_parts for k in keys)
            }
            if matched:
                plan[comp] = matched
        for comp, key in primary_parts:  # heatmap without a calendar row: output under its own key
            plan.setdefault(comp, {}).setdefault(key, frozenset({key}))
    else:
        plan = {}
        for comp, key in signals:
            plan.setdefault(comp, {})[key] = frozenset({key})
    return {
        comp: {key: (keys, partition_signal(keys, signals, comp)) for key, keys in parts.items()}
        for comp, parts in plan.items()
    }


# --- build state (per slot) -------------------------------------------------

def build_state_ddl(cfg: BuildConfig) -> str:
    return f"""
CREATE TABLE IF NOT EXISTS {cfg.build_state_table} (
    slot varchar,
    table_name varchar,
    competition_id bigint,
    source_season_key varchar,
    signal_max_observed_at timestamp(6),
    signal_max_ingested_at timestamp(6),
    signal_rows bigint,
    sql_sha varchar,
    built_at timestamp(6),
    run_id varchar
) WITH (format = 'PARQUET')
""".strip()


def template_sha(cfg: BuildConfig, table: str) -> str:
    return hashlib.sha256((cfg.sql_dir / f'{table}.sql.j2').read_bytes()).hexdigest()


def read_build_state(cur, cfg: BuildConfig, slot: str, table: str) -> tuple[dict, set]:
    """``({(competition_id, key): signal}, {sql_sha, ...})`` of one slot table."""
    rows = _run(cur, f"""
SELECT competition_id, source_season_key, CAST(signal_max_observed_at AS VARCHAR),
       CAST(signal_max_ingested_at AS VARCHAR), signal_rows, sql_sha
FROM {cfg.build_state_table}
WHERE slot = {_str(slot)}
  AND table_name = {_str(table)}
""".strip())
    state = {
        (None if comp is None else int(comp), key): (observed, ingested, int(count))
        for comp, key, observed, ingested, count, _ in rows
    }
    return state, {row[5] for row in rows}


def _slot_state(cur, cfg: BuildConfig, table: str, slot: str,
                log: Callable[[str], Any]) -> dict:
    """Build state of a slot table; a changed template clears data and state."""
    state, shas = read_build_state(cur, cfg, slot, table)
    if shas - {template_sha(cfg, table)}:
        log(f'{table}: template changed since slot {slot} was built, rebuilding in full')
        _run(cur, f'DELETE FROM {_relation(cfg, table, slot)}')
        _delete_state(cur, cfg, slot, [table])
        return {}
    return state


def _delete_state(cur, cfg: BuildConfig, slot: str, tables: Iterable[str],
                  comp: int | None = None, keys: Iterable[str] = ()) -> None:
    where = f'slot = {_str(slot)}\n  AND table_name IN ({_in(tables)})'
    if comp is not None:
        where += f'\n  AND {_partition_where(comp, keys)}'
    _run(cur, f'DELETE FROM {cfg.build_state_table}\nWHERE {where}')


def _delete_state_items(cur, cfg: BuildConfig, slot: str, table: str,
                        items: Iterable[tuple[int, str]]) -> None:
    items_list = list(items)
    if not items_list:
        return
    where = (
        f'slot = {_str(slot)}\n'
        f'  AND table_name = {_str(table)}\n'
        f'  AND {_partitions_where(items_list)}'
    )
    _run(cur, f'DELETE FROM {cfg.build_state_table}\nWHERE {where}')


def write_build_state(cur, cfg: BuildConfig, slot: str, table: str, comp: int | None,
                      signals: dict, run_id: str) -> None:
    """Replace the state rows of ``signals`` (``{key: signal}``; global: ``{None: signal}``)."""
    _delete_state(cur, cfg, slot, [table], comp, [k for k in signals if k is not None])

    def stamp(value):
        return 'NULL' if value is None else f'TIMESTAMP {_str(value)}'
    sha = _str(template_sha(cfg, table))
    values = ',\n'.join(
        '    ({slot}, {table}, {comp}, {key}, {observed}, {ingested}, {rows}, {sha}, '
        'CURRENT_TIMESTAMP, {run})'.format(
            slot=_str(slot), table=_str(table),
            comp='NULL' if comp is None else _int(comp),
            key='NULL' if key is None else _str(key),
            observed=stamp(observed), ingested=stamp(ingested),
            rows=_int(rows), sha=sha, run=_str(run_id),
        )
        for key, (observed, ingested, rows) in sorted(signals.items(), key=lambda kv: str(kv[0]))
    )
    _run(cur, (
        f'INSERT INTO {cfg.build_state_table} (slot, table_name, competition_id, '
        'source_season_key, signal_max_observed_at, signal_max_ingested_at, signal_rows, '
        'sql_sha, built_at, run_id)\n'
        f'VALUES\n{values}'
    ))


def write_build_state_items(cur, cfg: BuildConfig, slot: str, table: str,
                          batch_signals: dict[tuple[int, str], Signal], run_id: str, *,
                          existing_keys: set[tuple[int, str]] | None = None) -> None:
    """Replace state rows for ``{(comp, key): signal}`` in one batch."""
    if not batch_signals:
        return
    if existing_keys is None:
        _delete_state_items(cur, cfg, slot, table, batch_signals)
    else:
        to_delete = [k for k in batch_signals if k in existing_keys]
        if to_delete:
            _delete_state_items(cur, cfg, slot, table, to_delete)

    def stamp(value):
        return 'NULL' if value is None else f'TIMESTAMP {_str(value)}'
    sha = _str(template_sha(cfg, table))
    values = ',\n'.join(
        '    ({slot}, {table}, {comp}, {key}, {observed}, {ingested}, {rows}, {sha}, '
        'CURRENT_TIMESTAMP, {run})'.format(
            slot=_str(slot), table=_str(table),
            comp=_int(comp), key=_str(key),
            observed=stamp(observed), ingested=stamp(ingested),
            rows=_int(rows), sha=sha, run=_str(run_id),
        )
        for (comp, key), (observed, ingested, rows) in sorted(batch_signals.items())
    )
    _run(cur, (
        f'INSERT INTO {cfg.build_state_table} (slot, table_name, competition_id, '
        'source_season_key, signal_max_observed_at, signal_max_ingested_at, signal_rows, '
        'sql_sha, built_at, run_id)\n'
        f'VALUES\n{values}'
    ))


# --- build --------------------------------------------------------------------

def _relation(cfg: BuildConfig, table: str, slot: str) -> str:
    return f'{cfg.schema}.{slotted_relation(table, slot)}'


def ensure_slot_table(cur, cfg: BuildConfig, table: str, slot: str) -> bool:
    """Create an empty slot table; context tables alone are partitioned.

    Returns True when the table had to be created (its state was cleared).
    """
    if _table_exists(cur, cfg.schema, slotted_relation(table, slot)):
        return False
    _delete_state(cur, cfg, slot, [table])
    sql = render_scoped_sql(
        table, cfg.sql_dir, calendar_scope='FALSE', payload_scope='FALSE',
        heatmap_scope='FALSE', season_scope='FALSE', entity_scope='FALSE',
    )
    properties = "format = 'PARQUET'"
    if table not in GLOBAL_TABLES:
        partitioning = ', '.join(_str(c) for c in PARTITION_COLUMNS)
        properties += f', partitioning = ARRAY[{partitioning}]'
    _run(cur, (
        f'CREATE TABLE IF NOT EXISTS {_relation(cfg, table, slot)}\n'
        f'WITH ({properties})\n'
        f'AS\n{wrap_select(sql, "FALSE")}\nWITH NO DATA'
    ))
    return True


def match_stage_table(cfg: BuildConfig, slot: str) -> str:
    ops_schema = cfg.build_state_table.rsplit('.', 1)[0]
    return f'{ops_schema}.fotmob_silver_match_stage_{slot}'


def render_match_stage_sql(sql_dir: Path, *, calendar_scope: str, payload_scope: str,
                           output_where: str) -> str:
    """Render shared ``match_base`` extraction once for a match wave."""
    sql = render_scoped_sql(
        MATCH_TABLES[0], sql_dir,
        calendar_scope=calendar_scope, payload_scope=payload_scope,
    )
    if _MATCH_KEY_BEGIN not in sql or _MATCH_KEY_END not in sql:
        raise ValueError(f'{MATCH_TABLES[0]}: missing match_key markers')
    after_begin = sql.split(_MATCH_KEY_BEGIN, 1)[1]
    block = after_begin.split(_MATCH_KEY_END, 1)[0].strip()
    if not block.endswith(','):
        raise ValueError(f'{MATCH_TABLES[0]}: unexpected match_key block ending')
    block = block[:-1].rstrip()
    return f'WITH\n{block}\nSELECT * FROM match_base\nWHERE {output_where}'


def render_staged_match_sql(table: str, sql_dir: Path, stage_table: str, output_where: str) -> str:
    """Render one match template reading pre-materialized ``match_base`` from ``stage_table``."""
    sql = render_scoped_sql(
        table, sql_dir, calendar_scope='FALSE', payload_scope='FALSE',
    )
    if _MATCH_KEY_BEGIN not in sql or _MATCH_KEY_END not in sql:
        raise ValueError(f'{table}: missing match_key markers')
    before, rest = sql.split(_MATCH_KEY_BEGIN, 1)
    _, after = rest.split(_MATCH_KEY_END, 1)
    staged_cte = f'match_base AS (\n    SELECT * FROM {stage_table}\n    WHERE {output_where}\n),'
    return f'{before}{staged_cte}{after}'


def _batch_sql_items(cfg: BuildConfig, table: str, items: list[tuple[int, str]],
                     targets: dict) -> str:
    output_where = _partitions_where(items)
    comps = sorted({comp for comp, _ in items})
    if table in MATCH_TABLES:
        card_items = [
            (comp, card_key)
            for comp, key in items
            for card_key in targets[comp][key][0]
        ]
        sql = render_scoped_sql(
            table, cfg.sql_dir,
            calendar_scope=_competitions_where(comps),
            payload_scope=_partitions_where(card_items, text_competition=True),
        )
    elif table in HEATMAP_TABLES:
        card_items = [
            (comp, card_key)
            for comp, key in items
            for card_key in targets[comp][key][0]
        ]
        sql = render_scoped_sql(
            table, cfg.sql_dir,
            calendar_scope=_competitions_where(comps),
            payload_scope=_partitions_where(card_items, text_competition=True),
            heatmap_scope=_partitions_where(card_items, text_competition=False),
        )
    else:
        sql = render_scoped_sql(table, cfg.sql_dir, season_scope=output_where)
    return wrap_select(sql, output_where)


def _drop_vanished_partitions(cur, cfg: BuildConfig, table: str, slot: str,
                              targets: dict, state: dict,
                              log: Callable[[str], Any]) -> int:
    in_scope = (lambda c: c in cfg.competitions) if cfg.competitions else (lambda c: True)
    gone = sorted(
        (comp, key) for comp, key in state
        if comp is not None and in_scope(comp) and cfg.season_in_scope(key)
        and key not in targets.get(comp, {})
    )
    if not gone:
        return 0
    rebuilt = 0
    size = int(cfg.max_partitions_per_batch)
    for start in range(0, len(gone), size):
        wave_gone = gone[start:start + size]
        log(f'{table}: dropping {len(wave_gone)} vanished partition(s): {wave_gone}')
        _run(cur, f'DELETE FROM {_relation(cfg, table, slot)}\n'
                  f'WHERE {_partitions_where(wave_gone)}')
        _delete_state_items(cur, cfg, slot, table, wave_gone)
        for item in wave_gone:
            state.pop(item, None)
        rebuilt += len(wave_gone)
    return rebuilt


def _dirty_items(cfg: BuildConfig, targets: dict, state: dict) -> list[tuple[int, str]]:
    in_scope = (lambda c: c in cfg.competitions) if cfg.competitions else (lambda c: True)
    return sorted(
        (comp, key)
        for comp in sorted(targets) if in_scope(comp)
        for key, (_, signal) in sorted(targets[comp].items())
        if cfg.season_in_scope(key) and state.get((comp, key)) != signal
    )


def _build_batch_items(cur, cfg: BuildConfig, table: str, slot: str,
                       items: list[tuple[int, str]], targets: dict, state: dict,
                       run_id: str, log: Callable[[str], Any]) -> int:
    relation = _relation(cfg, table, slot)
    output_where = _partitions_where(items)
    try:
        _run(cur, f'DELETE FROM {relation}\nWHERE {output_where}')
        _run(cur, f'INSERT INTO {relation}\n{_batch_sql_items(cfg, table, items, targets)}')
    except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
        if len(items) == 1 or not _is_memory_error(exc):
            raise
        half = len(items) // 2
        log(f'{table}: memory limit on {len(items)} partitions, splitting in half')
        return (
            _build_batch_items(cur, cfg, table, slot, items[:half], targets, state, run_id, log)
            + _build_batch_items(cur, cfg, table, slot, items[half:], targets, state, run_id, log)
        )
    batch_signals = {item: targets[item[0]][item[1]][1] for item in items}
    write_build_state_items(
        cur, cfg, slot, table, batch_signals, run_id, existing_keys=set(state),
    )
    state.update(batch_signals)
    return len(items)


def _insert_match_from_stage(cur, cfg: BuildConfig, table: str, slot: str, stage_table: str,
                             items: list[tuple[int, str]], targets: dict, state: dict,
                             run_id: str, log: Callable[[str], Any]) -> int:
    relation = _relation(cfg, table, slot)
    output_where = _partitions_where(items)
    select = wrap_select(
        render_staged_match_sql(table, cfg.sql_dir, stage_table, output_where),
        output_where,
    )
    try:
        _run(cur, f'DELETE FROM {relation}\nWHERE {output_where}')
        _run(cur, f'INSERT INTO {relation}\n{select}')
    except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
        if len(items) == 1 or not _is_memory_error(exc):
            raise
        half = len(items) // 2
        log(f'{table}: memory limit on {len(items)} staged partitions, splitting in half')
        return (
            _insert_match_from_stage(
                cur, cfg, table, slot, stage_table, items[:half], targets, state, run_id, log,
            )
            + _insert_match_from_stage(
                cur, cfg, table, slot, stage_table, items[half:], targets, state, run_id, log,
            )
        )
    batch_signals = {item: targets[item[0]][item[1]][1] for item in items}
    write_build_state_items(
        cur, cfg, slot, table, batch_signals, run_id, existing_keys=set(state),
    )
    state.update(batch_signals)
    return len(items)


def _build_match_wave_staged(
    cur, cfg: BuildConfig, slot: str, stage_table: str,
    wave_items: list[tuple[int, str]],
    tables_in_wave: list[tuple[str, list[tuple[int, str]]]],
    targets: dict, states: dict[str, dict], run_id: str,
    log: Callable[[str], Any],
) -> dict[str, int]:
    output_where = _partitions_where(wave_items)
    comps = sorted({comp for comp, _ in wave_items})
    card_items = [
        (comp, card_key)
        for comp, key in wave_items
        for card_key in targets[comp][key][0]
    ]
    stage_sql = render_match_stage_sql(
        cfg.sql_dir,
        calendar_scope=_competitions_where(comps),
        payload_scope=_partitions_where(card_items, text_competition=True),
        output_where=output_where,
    )
    try:
        _run(cur, f"CREATE OR REPLACE TABLE {stage_table}\nWITH (format = 'PARQUET')\nAS\n{stage_sql}")
    except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
        if len(wave_items) == 1 or not _is_memory_error(exc):
            raise
        half = len(wave_items) // 2
        log(f'match stage: memory limit on {len(wave_items)} partitions, splitting in half')
        counts: dict[str, int] = {}
        for sub_items in (wave_items[:half], wave_items[half:]):
            sub_set = set(sub_items)
            sub_tables = [
                (t, [p for p in t_items if p in sub_set])
                for t, t_items in tables_in_wave
            ]
            sub_tables = [(t, pts) for t, pts in sub_tables if pts]
            if not sub_tables:
                continue
            if len(sub_tables) == 1:
                t, pts = sub_tables[0]
                counts[t] = counts.get(t, 0) + _build_batch_items(
                    cur, cfg, t, slot, pts, targets, states[t], run_id, log,
                )
            else:
                sub_counts = _build_match_wave_staged(
                    cur, cfg, slot, stage_table, sub_items, sub_tables,
                    targets, states, run_id, log,
                )
                for t, c in sub_counts.items():
                    counts[t] = counts.get(t, 0) + c
        return counts

    counts = {}
    for t, t_items in tables_in_wave:
        counts[t] = _insert_match_from_stage(
            cur, cfg, t, slot, stage_table, t_items, targets, states[t], run_id, log,
        )
    return counts


def _drop_stage_table(cur, stage_table: str) -> None:
    try:
        _run(cur, f'DROP TABLE IF EXISTS {stage_table}')
    except Exception as exc:  # noqa: BLE001 - connector exception hierarchy varies
        if type(exc).__name__ == 'AdmissionClosed':
            return
        try:
            if __package__:
                from .fotmob_silver_admission import AdmissionClosed
            else:
                from utils.fotmob_silver_admission import AdmissionClosed
            if isinstance(exc, AdmissionClosed):
                return
        except ImportError:
            pass
        raise


def build_context_table(cur, cfg: BuildConfig, table: str, slot: str, run_id: str, *,
                        log: Callable[[str], Any] = _LOG.info, cache: dict | None = None) -> int:
    """Rebuild changed partitions of one context table; return partitions touched."""
    state = _slot_state(cur, cfg, table, slot, log)
    if ensure_slot_table(cur, cfg, table, slot):
        state = {}
    targets = context_targets(cur, cfg, table, cache)
    rebuilt = _drop_vanished_partitions(cur, cfg, table, slot, targets, state, log)
    changed = _dirty_items(cfg, targets, state)
    size = int(cfg.max_partitions_per_batch)
    for start in range(0, len(changed), size):
        rebuilt += _build_batch_items(
            cur, cfg, table, slot, changed[start:start + size], targets, state, run_id, log,
        )
    return rebuilt


def build_global_table(cur, cfg: BuildConfig, table: str, slot: str, run_id: str, *,
                       log: Callable[[str], Any] = _LOG.info, cache: dict | None = None) -> int:
    """Rebuild one global table whole (in buckets) if its signal changed; return 0 or 1."""
    signal = read_signals(cur, table, cfg.competitions, cache)[(None, None)]
    state = _slot_state(cur, cfg, table, slot, log)
    if ensure_slot_table(cur, cfg, table, slot):
        state = {}
    if state.get((None, None)) == signal:
        return 0
    season_scope = 'TRUE'
    if table in SEASON_GLOBAL_TABLES and cfg.competitions:
        season_scope = f'competition_id IN ({", ".join(_int(c) for c in cfg.competitions)})'
    relation = _relation(cfg, table, slot)
    buckets = cfg.buckets(table)
    _run(cur, f'DELETE FROM {relation}')
    for bucket in range(buckets):
        entity_scope = f'mod({BUCKET_KEY[table]}, {buckets}) = {bucket}' if buckets > 1 else 'TRUE'
        select = wrap_select(render_scoped_sql(
            table, cfg.sql_dir, season_scope=season_scope, entity_scope=entity_scope,
        ))
        _run(cur, f'INSERT INTO {relation}\n{select}')
        log(f'{table}: bucket {bucket + 1}/{buckets} written')
    write_build_state(cur, cfg, slot, table, None, {None: signal}, run_id)
    return 1


def mark_build(cur, cfg: BuildConfig, slot: str, run_id: str) -> None:
    """Stamp the slot as touched by ``run_id`` before its first write (once per run).

    A failed build may leave a hole (DELETE before INSERT, partial buckets, a
    table cleared for a changed template) without any state row; the marker
    is what the rollback guard sees.  Table state reads filter it out by name.
    """
    rows = _run(cur, f"""
SELECT run_id
FROM {cfg.build_state_table}
WHERE slot = {_str(slot)}
  AND table_name = {_str(BUILD_MARKER)}
""".strip())
    if [row[0] for row in rows] == [run_id]:
        return
    _run(cur, (
        f'MERGE INTO {cfg.build_state_table} target\n'
        f'USING (VALUES ({_str(slot)}, {_str(BUILD_MARKER)}, {_str(run_id)})) '
        'incoming (slot, table_name, run_id)\n'
        'ON target.slot = incoming.slot AND target.table_name = incoming.table_name\n'
        'WHEN MATCHED THEN UPDATE SET built_at = CURRENT_TIMESTAMP, run_id = incoming.run_id\n'
        'WHEN NOT MATCHED THEN INSERT (slot, table_name, built_at, run_id)\n'
        'VALUES (incoming.slot, incoming.table_name, CURRENT_TIMESTAMP, incoming.run_id)'
    ))


def _build_match_family(cur, cfg: BuildConfig, match_tables: tuple[str, ...],
                        slot: str, run_id: str, *, spec: SlotSpec, expected_revision: int,
                        cache: dict, log: Callable[[str], Any]) -> int:
    state = assert_reader_revision(cur, spec, expected_revision)
    if inactive_slot(state) != slot:
        raise RuntimeError(f'slot {slot} is not inactive (reader on {state.active_slot})')
    mark_build(cur, cfg, slot, run_id)

    targets = context_targets(cur, cfg, match_tables[0], cache)
    states: dict[str, dict] = {}
    rebuilt_by_table = {t: 0 for t in match_tables}
    dirty_by_table: dict[str, set[tuple[int, str]]] = {}
    for t in match_tables:
        state = assert_reader_revision(cur, spec, expected_revision)
        if inactive_slot(state) != slot:
            raise RuntimeError(f'slot {slot} is not inactive (reader on {state.active_slot})')
        t_state = _slot_state(cur, cfg, t, slot, log)
        if ensure_slot_table(cur, cfg, t, slot):
            t_state = {}
        rebuilt_by_table[t] += _drop_vanished_partitions(cur, cfg, t, slot, targets, t_state, log)
        states[t] = t_state
        dirty_by_table[t] = set(_dirty_items(cfg, targets, t_state))

    all_dirty = sorted(set().union(*dirty_by_table.values()))
    stage_table = match_stage_table(cfg, slot)
    stage_created = False
    size = int(cfg.max_partitions_per_batch)
    succeeded = False
    try:
        for start in range(0, len(all_dirty), size):
            wave_items = all_dirty[start:start + size]
            state = assert_reader_revision(cur, spec, expected_revision)
            if inactive_slot(state) != slot:
                raise RuntimeError(f'slot {slot} is not inactive (reader on {state.active_slot})')
            tables_in_wave = [
                (t, [p for p in wave_items if p in dirty_by_table[t]])
                for t in match_tables
            ]
            tables_in_wave = [(t, t_items) for t, t_items in tables_in_wave if t_items]
            if len(tables_in_wave) == 1:
                t, t_items = tables_in_wave[0]
                rebuilt_by_table[t] += _build_batch_items(
                    cur, cfg, t, slot, t_items, targets, states[t], run_id, log,
                )
            else:
                stage_created = True
                counts = _build_match_wave_staged(
                    cur, cfg, slot, stage_table, wave_items, tables_in_wave,
                    targets, states, run_id, log,
                )
                for t, cnt in counts.items():
                    rebuilt_by_table[t] += cnt
        succeeded = True
    finally:
        if stage_created:
            if succeeded:
                _drop_stage_table(cur, stage_table)
            else:
                try:
                    _drop_stage_table(cur, stage_table)
                except Exception:  # noqa: BLE001 - preserve original failure
                    pass

    for t in match_tables:
        log(f'{t}: rebuilt {rebuilt_by_table[t]} in slot {slot}')
    return sum(rebuilt_by_table.values())


def build_family(cur, cfg: BuildConfig, family: str, slot: str, run_id: str, *,
                 expected_revision: int, log: Callable[[str], Any] = _LOG.info) -> int:
    """Build one family into ``slot``; stop if readers moved. Return units rebuilt."""
    spec = slot_spec(cfg)
    prepare_reader_views(cur, spec, expected_revision=expected_revision)
    family_tables = tuple(t for t in FAMILIES[family] if t in cfg.tables)
    validate_template_schemas(cur, cfg, tables=family_tables)
    drain_readers(cur)
    cache: dict = {}
    if family == 'match':
        if not family_tables:
            return 0
        return _build_match_family(
            cur, cfg, family_tables, slot, run_id,
            spec=spec, expected_revision=expected_revision, cache=cache, log=log,
        )
    rebuilt = 0
    for index, table in enumerate(family_tables):
        state = assert_reader_revision(cur, spec, expected_revision)
        if inactive_slot(state) != slot:
            raise RuntimeError(f'slot {slot} is not inactive (reader on {state.active_slot})')
        if index == 0:
            mark_build(cur, cfg, slot, run_id)
        if family == 'global':
            count = build_global_table(cur, cfg, table, slot, run_id, log=log, cache=cache)
        else:
            count = build_context_table(cur, cfg, table, slot, run_id, log=log, cache=cache)
        log(f'{table}: rebuilt {count} in slot {slot}')
        rebuilt += count
    return rebuilt


def validate_template_schemas(cur, cfg: BuildConfig, *,
                              tables: Iterable[str] | None = None) -> None:
    """Analyze SELECT output without scanning Bronze; reject implicit migrations.

    Names, types and order must match; positional INSERT alone misses renames.
    """
    def stored_type(value: str) -> str:
        # Iceberg stores bounded VARCHAR as unbounded, including nested fields.
        return re.sub(r'\bvarchar\(\d+\)', 'varchar', value)

    catalog, schema = cfg.schema.split('.')
    target_tables = cfg.tables if tables is None else tuple(tables)
    for table in target_tables:
        sql = wrap_select(render_scoped_sql(
            table, cfg.sql_dir, calendar_scope='FALSE', payload_scope='FALSE',
            heatmap_scope='FALSE', season_scope='FALSE', entity_scope='FALSE',
        ), 'FALSE')
        output = [(r[0], stored_type(r[4])) for r in _run(cur, f'DESCRIBE OUTPUT ({sql})')]
        for slot in ('a', 'b'):
            actual = _run(cur, (
                f'SELECT column_name, data_type FROM {catalog}.information_schema.columns\n'
                f'WHERE table_schema = {_str(schema)}\n'
                f'  AND table_name = {_str(slotted_relation(table, slot))}\n'
                'ORDER BY ordinal_position'
            ))
            if not output or [tuple(row) for row in actual] != output:
                raise RuntimeError(f'{table}_{slot}: SQL output schema changed; explicit migration required')


def clear_slot(cur, cfg: BuildConfig, slot: str) -> None:
    """Clear an inactive slot while retaining schemas and the rollback guard."""
    mark_build(cur, cfg, slot, '__full_rebuild__')
    _delete_state(cur, cfg, slot, cfg.tables)
    for table in cfg.tables:
        _run(cur, f'DELETE FROM {_relation(cfg, table, slot)}')


def _assert_season_prefix_safe(
    cur, cfg: BuildConfig, active_slot: str | None, build_slot: str,
    *, will_clear_build_slot: bool = False,
) -> None:
    """Refuse a narrowed ``season_prefixes`` run if switching would drop or regress
    out-of-scope partitions already published in ``active_slot``."""
    if not cfg.season_prefixes or active_slot is None:
        return
    context_tables = [t for t in cfg.tables if t not in GLOBAL_TABLES]
    for table in context_tables:
        active_state, _ = read_build_state(cur, cfg, active_slot, table)
        out_of_scope = {
            part: sig for part, sig in active_state.items()
            if part[1] is not None and not cfg.season_in_scope(part[1])
        }
        if not out_of_scope:
            continue
        if will_clear_build_slot:
            raise RuntimeError(
                f'season_prefixes refused: full_rebuild on slot {build_slot} would drop '
                f'{len(out_of_scope)} out-of-scope partition(s) of {table} present in active '
                f'slot {active_slot}; run without season_prefixes to rebuild full history'
            )
        build_state, build_shas = read_build_state(cur, cfg, build_slot, table)
        expected_sha = template_sha(cfg, table)
        if build_shas - {expected_sha}:
            raise RuntimeError(
                f'season_prefixes refused: {table} template changed since slot {build_slot} '
                f'was built, so slot {build_slot} would drop {len(out_of_scope)} out-of-scope '
                f'partition(s) present in active slot {active_slot}; run without season_prefixes'
            )
        mismatched = [
            part for part, sig in out_of_scope.items()
            if build_state.get(part) != sig
        ]
        if mismatched:
            raise RuntimeError(
                f'season_prefixes refused: slot {build_slot} is missing or behind active slot '
                f'{active_slot} on {len(mismatched)} out-of-scope partition(s) of {table}; '
                'run without season_prefixes to sync full history'
            )


def prepare_run(cur, cfg: BuildConfig) -> dict:
    """Ensure both physical schemas and safe readers before any rebuild writes."""
    spec = slot_spec(cfg)
    bootstrap(cur, spec)
    _run(cur, build_state_ddl(cfg))
    state = read_reader_state(cur, spec, allow_missing=False)
    slot = inactive_slot(state)
    # A missing active table is corruption, never publish emptiness silently.
    if state.active_slot is not None:
        for table in cfg.tables:
            if not _table_exists(cur, cfg.schema, slotted_relation(table, state.active_slot)):
                raise RuntimeError(f'active slot table missing: {table}_{state.active_slot}')
    if state.active_slot is not None and any(
        not _table_exists(cur, cfg.schema, slotted_relation(table, slot)) for table in cfg.tables
    ):
        mark_build(cur, cfg, slot, '__schema_recovery__')
    for table in cfg.tables:
        for physical_slot in ('a', 'b'):
            ensure_slot_table(cur, cfg, table, physical_slot)
    _assert_season_prefix_safe(
        cur, cfg, state.active_slot, slot, will_clear_build_slot=cfg.full_rebuild,
    )
    prepare_reader_views(cur, spec, expected_revision=state.revision)
    validate_template_schemas(cur, cfg)
    drain_readers(cur)
    assert_reader_revision(cur, spec, state.revision)
    stage_table = match_stage_table(cfg, slot)
    stage_schema, stage_name = stage_table.rsplit('.', 1)
    if _table_exists(cur, stage_schema, stage_name):
        _drop_stage_table(cur, stage_table)
    if cfg.full_rebuild:
        clear_slot(cur, cfg, slot)
    return {'active_slot': state.active_slot, 'revision': state.revision, 'build_slot': slot}


def _written_since_switch_sql(cfg: BuildConfig, slot: str) -> str:
    spec = slot_spec(cfg)
    return f"""
SELECT count(*)
FROM {cfg.build_state_table}
WHERE slot = {_str(slot)}
  AND built_at > (
    SELECT updated_at
    FROM {spec.state_table}
    WHERE source = {_str(spec.source)}
      AND state_key = 'canonical'
  )
""".strip()


def switch_reader(cur, cfg: BuildConfig, *, mode: str, expected_revision: int,
                  actor: str) -> dict:
    """Advance onto the build slot or roll back.

    ``build`` always advances: with nothing rebuilt the build slot already
    matches bronze, so it is not older than the active one; ``advance``
    refuses a slot with a missing table.  It requires ``cfg.tables`` to be all
    22 tables; a ``competitions`` subset is allowed here and is the caller's
    responsibility: the slot then holds the other competitions from its
    previous build (the production DAG always builds all competitions).

    ``rollback`` must run before the next build: it is refused once a build
    has started on the target slot after the last switch (its marker or state
    rows are newer than the switch; a failed build may have left a hole).
    After it the build state of the abandoned slot is invalidated (``sql_sha``
    = ``rolled_back``), so the next build clears and rebuilds every table there.
    """
    if mode not in ('build', 'rollback'):
        raise ValueError(f'mode must be build or rollback, got {mode!r}')
    if set(cfg.tables) != set(ALL_TABLES):
        raise ValueError(
            f'switch refused: a switch needs all {len(ALL_TABLES)} FotMob Silver tables, '
            f'this run built {len(cfg.tables)}: {", ".join(cfg.tables)}'
        )
    spec = slot_spec(cfg)
    if mode == 'rollback':
        state = read_reader_state(cur, spec, allow_missing=False)
        if state.revision == 1 and state.revision == int(expected_revision):
            raise RuntimeError('rollback refused: the other slot has not been published yet')
        if state.active_slot is not None and state.revision == int(expected_revision):
            target = other_slot(state.active_slot)
            (written,), = _run(cur, _written_since_switch_sql(cfg, target))
            if int(written):
                raise RuntimeError(
                    f'rollback refused: a build started on slot {target} after the last '
                    f'switch ({written} state rows); finish a build and advance instead'
                )
        result = rollback(cur, spec, expected_revision=expected_revision, actor=actor)
        # Invalidate, not delete: the next build clears and rebuilds every table of the
        # abandoned slot (including vanished partitions); rolling back again
        # before that build still finds its tables intact.
        _run(cur, (
            f'UPDATE {cfg.build_state_table}\n'
            f'SET sql_sha = {_str(ROLLED_BACK_SHA)}\n'
            f'WHERE slot = {_str(other_slot(result["to_slot"]))}'
        ))
        return result
    if cfg.season_prefixes:
        state = read_reader_state(cur, spec, allow_missing=False)
        if state.revision == int(expected_revision):
            _assert_season_prefix_safe(cur, cfg, state.active_slot, inactive_slot(state))
    return advance(cur, spec, expected_revision=expected_revision, actor=actor)
