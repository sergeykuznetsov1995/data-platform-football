"""Shared offline test harness for FBref Silver C2 SQL templates (#2714, epic #2712)."""

from __future__ import annotations

import csv
import importlib.util
import json
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

import duckdb
import jinja2
import sqlglot
import yaml

ROOT = Path(__file__).resolve().parents[3]
SILVER_DIR = ROOT / 'dags' / 'sql' / 'silver'
SCHEMA_PATH = ROOT / 'configs' / 'medallion' / 'fbref_silver' / 'core_schema.yaml'
ASSIGNMENT_PATH = ROOT / 'configs' / 'medallion' / 'fbref_silver' / 'field_assignment.tsv'
BRONZE_FIXTURE_PATH = ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
AUDIT_SCRIPT_PATH = ROOT / 'scripts' / 'audit_silver_charter.py'

DEFAULT_RUN_ID = '11111111-2222-3333-4444-555555555555'
T0 = datetime(2026, 12, 18, 10, 0, 0)

BRONZE_DDL_TYPES = {
    'varchar': 'VARCHAR',
    'integer': 'INTEGER',
    'bigint': 'BIGINT',
    'double': 'DOUBLE',
    'boolean': 'BOOLEAN',
    'date': 'DATE',
    'timestamp(6)': 'TIMESTAMP',
}
DUCKDB_TRINO_TYPES = {
    'VARCHAR': 'varchar',
    'INTEGER': 'integer',
    'BIGINT': 'bigint',
    'DOUBLE': 'double',
    'BOOLEAN': 'boolean',
    'DATE': 'date',
    'TIMESTAMP': 'timestamp(6)',
}


def _load_audit():
    spec = importlib.util.spec_from_file_location(
        'audit_silver_charter_fbref_c2', AUDIT_SCRIPT_PATH
    )
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


AUDIT = _load_audit()
SCHEMA = yaml.safe_load(SCHEMA_PATH.read_text(encoding='utf-8'))
FIXTURE_TABLES = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))['tables']


def _load_bronze_schemas() -> dict[str, dict[str, str]]:
    out: dict[str, dict[str, str]] = {}
    with ASSIGNMENT_PATH.open(encoding='utf-8', newline='') as f:
        for row in csv.DictReader(f, delimiter='\t', quoting=csv.QUOTE_NONE):
            out.setdefault(row['bronze_table'], {})[row['bronze_column']] = (
                row['bronze_type'].lower()
            )
    return out


BRONZE_SCHEMAS = _load_bronze_schemas()


class _FakeCursor:
    """Canned Trino DESCRIBE result for ``audit_schema`` (Layer B, no live Trino)."""

    def __init__(self, cols: list[tuple[str, str]]):
        self._cols = cols

    def execute(self, sql: str) -> None:
        pass

    def fetchall(self) -> list[tuple[str, str]]:
        return self._cols


def sql_path(table: str) -> Path:
    return SILVER_DIR / f'{table}.sql.j2'


def render_fbref_sql(
    table: str,
    *,
    control_run_id: str = DEFAULT_RUN_ID,
    season_slugs: Iterable[str] | None = None,
) -> str:
    env = jinja2.Environment(undefined=jinja2.StrictUndefined)
    tmpl = env.from_string(sql_path(table).read_text(encoding='utf-8'))
    kwargs: dict[str, Any] = {'control_run_id': control_run_id}
    if season_slugs is not None:
        kwargs['season_slugs'] = list(season_slugs)
    return tmpl.render(**kwargs)


def run_fbref_sql(
    table: str,
    table_rows: dict[str, list[dict[str, Any]]] | None = None,
    *,
    control_run_id: str = DEFAULT_RUN_ID,
    season_slugs: Iterable[str] | None = None,
) -> tuple[list[dict[str, Any]], list[tuple[str, str]], str]:
    """Materialize Bronze tables in DuckDB, run transpiled Silver SQL."""
    spec = SCHEMA['tables'][table]
    spine_bronze = (
        'fbref_target_scope',
        'fbref_match_team_stats',
        'fbref_match_meta',
        'fbref_dataset_availability',
    )
    needed_bronze = sorted({*spine_bronze, *spec['sources']})
    rows_map = table_rows or {}

    rendered = render_fbref_sql(
        table,
        control_run_id=control_run_id,
        season_slugs=season_slugs,
    )
    duck_sql = sqlglot.transpile(rendered, read='trino', write='duckdb')[0]
    duck_sql = duck_sql.replace('iceberg.bronze.', 'bronze.')

    con = duckdb.connect(':memory:')
    try:
        con.execute("SET TimeZone = 'UTC'")
        con.execute('CREATE SCHEMA bronze')
        for b_name in needed_bronze:
            cols = BRONZE_SCHEMAS[b_name]
            ddl = ', '.join(
                f'"{c}" {BRONZE_DDL_TYPES[t]}' for c, t in cols.items()
            )
            con.execute(f'CREATE TABLE bronze.{b_name} ({ddl})')
            rows = rows_map.get(b_name, [])
            if rows:
                col_names = list(cols.keys())
                col_sql = ', '.join(f'"{c}"' for c in col_names)
                marks = ', '.join('?' for _ in col_names)
                con.executemany(
                    f'INSERT INTO bronze.{b_name} ({col_sql}) VALUES ({marks})',
                    [[r.get(c) for c in col_names] for r in rows],
                )
        described = con.execute(f'DESCRIBE SELECT * FROM ({duck_sql})').fetchall()
        trino_cols = [(r[0], DUCKDB_TRINO_TYPES[r[1]]) for r in described]
        cur = con.execute(duck_sql)
        names = [d[0] for d in cur.description]
        out = [dict(zip(names, vals)) for vals in cur.fetchall()]
    finally:
        con.close()

    return out, trino_cols, rendered


def assert_matches_core_schema(
    table: str, trino_cols: list[tuple[str, str]]
) -> None:
    spec = SCHEMA['tables'][table]
    expected = [(c['name'], c['type'].lower()) for c in spec['columns']]
    expected += [(c['name'], c['type'].lower()) for c in SCHEMA['lineage_columns']]
    assert [n for n, _ in trino_cols] == [n for n, _ in expected]
    assert dict(trino_cols) == dict(expected)


def assert_charter_compliant(
    table: str, trino_cols: list[tuple[str, str]], rendered_sql: str
) -> None:
    assert AUDIT.audit_file(sql_path(table)) == []
    assert 'iceberg.silver.' not in rendered_sql.lower()
    assert '_conform_issues_json' not in rendered_sql.lower()
    assert (
        AUDIT.audit_schema(
            _FakeCursor(trino_cols + [('_silver_created_at', 'timestamp(6)')]),
            table,
        )
        == []
    )


# ---- Row builders for C2 Bronze tables -------------------------------------


def scope_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        'source': 'fbref',
        'source_competition_id': '9',
        'source_season_id': '2025-2026',
        'canonical_season_id': '2025-2026',
        'scope_kind': 'canonical',
        'legacy_league': 'ENG-Premier League',
        'legacy_season': 2025,
        'competition_name': 'Premier League',
        'gender': 'M',
        'competition_crawl_state': 'active',
        'competition_lifecycle_state': 'active',
        'competition_present': True,
        'season_label': '2025-2026',
        'season_is_current': True,
        'season_lifecycle_state': 'active',
        'season_present': True,
        'direct_match_only': False,
        'eligible_male': True,
        'control_run_id': DEFAULT_RUN_ID,
        'scope_hash': 'hash-1',
        'exported_at': T0,
    }
    row.update(over)
    return row


def team_stats_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        'home_team': 'Arsenal',
        'away_team': 'Chelsea',
        'home_possession': 58,
        'away_possession': 42,
        'home_shots': 15,
        'away_shots': 9,
        'home_sot': 6,
        'away_sot': 3,
        'home_saves': 2,
        'away_saves': 4,
        'home_yellow_cards': 1,
        'home_red_cards': 0,
        'away_yellow_cards': 3,
        'away_red_cards': 0,
        'match_id': 'abcd1234',
        'league': 'ENG-Premier League',
        'season': 2025,
        '_source': 'fbref_html',
        '_entity_type': 'match_team_stats',
        '_ingested_at': T0,
        '_batch_id': 'b-mts-1',
        'source_competition_id': '9',
        'source_season_id': '2025-2026',
    }
    row.update(over)
    return row


def match_meta_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        'venue': 'Emirates Stadium',
        'attendance': 60123,
        'home_team': 'Arsenal FC',
        'home_team_id': '18bb7c10',
        'home_goals': 2,
        'home_xg': 1.85,
        'home_captain': 'Martin Odegaard',
        'home_captain_id': '79300479',
        'away_team': 'Chelsea FC',
        'away_team_id': 'cff3d9bb',
        'away_goals': 1,
        'away_xg': 0.92,
        'away_captain': 'Reece James',
        'away_captain_id': '1265a93a',
        'match_id': 'abcd1234',
        'league': 'ENG-Premier League',
        'season': 2025,
        'source_competition_id': '9',
        'source_season_id': '2025-2026',
        '_source': 'fbref_html',
        '_entity_type': 'match_meta',
        '_ingested_at': T0,
        '_batch_id': 'b-mm-1',
    }
    row.update(over)
    return row


def availability_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        'match_id': 'abcd1234',
        'dataset': 'lineups',
        'availability': 'available',
        'reason': None,
        'league': 'ENG-Premier League',
        'season': 2025,
        'source_competition_id': '9',
        'source_season_id': '2025-2026',
        '_source': 'fbref_html',
        '_entity_type': 'dataset_availability',
        '_ingested_at': T0,
        '_batch_id': 'b-da-1',
        'source_observed_at': T0,
        'review_after': None,
    }
    row.update(over)
    return row


def officials_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        'referee': 'Michael Oliver',
        'ar1': 'Stuart Burt',
        'ar2': 'Dan Cook',
        'fourth_official': 'Andy Madley',
        'var': 'Paul Tierney',
        'match_id': 'abcd1234',
        'league': 'ENG-Premier League',
        'season': 2025,
        '_source': 'fbref_html',
        '_entity_type': 'match_officials',
        '_ingested_at': T0,
        '_batch_id': 'b-mo-1',
        'source_competition_id': '9',
        'source_season_id': '2025-2026',
    }
    row.update(over)
    return row


def manager_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        'match_id': 'abcd1234',
        'side': 'home',
        'team': 'Arsenal',
        'manager_name': 'Mikel Arteta',
        'manager_fbref_id': 'mgr00001',
        'league': 'ENG-Premier League',
        'season': 2025,
        '_source': 'fbref_html',
        '_entity_type': 'match_managers',
        '_ingested_at': T0,
        '_batch_id': 'b-mgr-1',
        'source_competition_id': '9',
        'source_season_id': '2025-2026',
    }
    row.update(over)
    return row


def lineup_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        'team': 'Arsenal',
        'player': 'Bukayo Saka',
        'player_id': 'bc7dc64d',
        'is_starter': True,
        'position': 'RW',
        'number': '7',
        'match_id': 'abcd1234',
        'league': 'ENG-Premier League',
        'season': 2025,
        '_source': 'fbref_html',
        '_entity_type': 'lineups',
        '_ingested_at': T0,
        '_batch_id': 'b-lin-1',
        'source_competition_id': '9',
        'source_season_id': '2025-2026',
        'formation': '4-3-3',
    }
    row.update(over)
    return row


def player_stats_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        'player': 'Bukayo Saka',
        '#': 7.0,
        'nation': 'eng ENG',
        'pos': 'RW',
        'age': '24-105',
        'min': 90,
        'gls': 1,
        'ast': 1,
        'pk': 0,
        'pkatt': 0,
        'sh': 4,
        'sot': 2,
        'crdy': 0,
        'crdr': 0,
        'fls': 1,
        'fld': 3,
        'off': 1,
        'crs': 5,
        'tklw': 2,
        'int': 1,
        'og': 0,
        'pkwon': 0.0,
        'pkcon': 0.0,
        'player_id': 'bc7dc64d',
        'team_side': 'home',
        'team': 'Arsenal',
        'match_id': 'abcd1234',
        'league': 'ENG-Premier League',
        'season': 2025,
        '_source': 'fbref_html',
        '_entity_type': 'match_player_stats',
        '_ingested_at': T0,
        '_batch_id': 'b-mps-1',
        'parser_contract_version': 'match-v3',
        'source_competition_id': '9',
        'source_season_id': '2025-2026',
    }
    row.update(over)
    return row


def keeper_stats_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        'player': 'David Raya',
        'nation': 'es ESP',
        'age': '30-010',
        'min': 90,
        'shot stopping_sota': 4,
        'shot stopping_ga': 1,
        'shot stopping_saves': 3,
        'shot stopping_save%': 75.0,
        'player_id': '98ea5115',
        'team_side': 'home',
        'team': 'Arsenal',
        'match_id': 'abcd1234',
        'league': 'ENG-Premier League',
        'season': 2025,
        '_source': 'fbref_html',
        '_entity_type': 'match_keeper_stats',
        '_ingested_at': T0,
        '_batch_id': 'b-mks-1',
        'source_competition_id': '9',
        'source_season_id': '2025-2026',
    }
    row.update(over)
    return row


def event_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        'minute': '23',
        'event_type': 'goal',
        'player': 'Bukayo Saka',
        'player_id': 'bc7dc64d',
        'team': 'Arsenal',
        'team_side': 'home',
        'secondary_player': 'Martin Odegaard',
        'secondary_player_id': '79300479',
        'match_id': 'abcd1234',
        'league': 'ENG-Premier League',
        'season': 2025,
        '_source': 'fbref_html',
        '_entity_type': 'match_events',
        '_ingested_at': T0,
        '_batch_id': 'b-ev-1',
        'source_competition_id': '9',
        'source_season_id': '2025-2026',
    }
    row.update(over)
    return row


def schedule_row(**over: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        'wk': '1.0',
        'day': 'Sat',
        'date': '2025-08-16',
        'time': '15:00',
        'home': 'Arsenal',
        'score': '2–1',
        'away': 'Chelsea',
        'attendance': '60,123',
        'venue': 'Emirates Stadium',
        'referee': 'Michael Oliver',
        'match report': 'Match Report',
        'notes': None,
        'match_url': '/en/matches/abcd1234/Arsenal-Chelsea-August-16-2025-Premier-League',
        'league': 'ENG-Premier League',
        'season': 2025,
        '_source': 'fbref_html',
        '_entity_type': 'schedule',
        '_ingested_at': T0,
        '_batch_id': 'b-sch-1',
        'round': 'Premier League',
        'source_competition_id': '9',
        'source_season_id': '2025-2026',
    }
    row.update(over)
    return row
