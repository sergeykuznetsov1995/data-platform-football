"""SQL contract & DuckDB behavioral tests for `*_empty.sql` fallbacks and SoFIFA Silver templates.

Covers (`SGR-P1-07`):
1. All 6 `dags/sql/gold/*_empty.sql` and all 2 `dags/sql/silver/*_empty.sql` fallback
   templates:
   - Parse as valid single-statement Trino `SELECT` queries via `sqlglot`.
   - Transpile Trino -> DuckDB and execute over populated spine tables returning `0` rows.
   - Project the exact same column names and column order as their primary `.sql[.j2]` sibling.
2. All 3 previously untested SoFIFA Silver SQL templates (`sofifa_edition_lookup.sql`,
   `sofifa_league_lookup.sql`, `sofifa_team_profile.sql`):
   - Transpile Trino -> DuckDB and execute against real Bronze schemas from
     `tests/fixtures/bronze_schemas.json` + `silver.xref_team`.
   - Verify deduplication (`_ingested_at DESC`), null-key filtering, `season` slug
     derivation (`'FIFA 24'` -> `'2324'`, `'FC 26'` -> `'2526'`, `'FIFA 10'` -> `'0910'`),
     B/M/K euro parsing, and `(league, season)`-scoped `xref_team` canonical resolution
     vs orphan `NULL`.
"""
from __future__ import annotations

import importlib.util
import json
from datetime import datetime
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

sqlglot = pytest.importorskip('sqlglot')
duckdb = pytest.importorskip('duckdb')

ROOT = Path(__file__).resolve().parents[3]
SILVER_DIR = ROOT / 'dags' / 'sql' / 'silver'
GOLD_DIR = ROOT / 'dags' / 'sql' / 'gold'
BRONZE_FIXTURE_PATH = ROOT / 'tests' / 'fixtures' / 'bronze_schemas.json'
AUDIT_SCRIPT_PATH = ROOT / 'scripts' / 'audit_silver_charter.py'

EXPECTED_SILVER_EMPTY = {
    'sofascore_venue_empty',
    'sofifa_player_profile_empty',
}
EXPECTED_GOLD_EMPTY = {
    'fct_match_officials_empty',
    'fct_player_fifa_rating_empty',
    'fct_player_market_value_empty',
    'fct_player_salary_empty',
    'fct_player_unavailable_empty',
    'fct_transfer_empty',
}

BRONZE_DDL_TYPES = {
    'varchar': 'VARCHAR',
    'integer': 'INTEGER',
    'bigint': 'BIGINT',
    'double': 'DOUBLE',
    'boolean': 'BOOLEAN',
    'date': 'DATE',
    'timestamp(6)': 'TIMESTAMP',
}


def _load_audit():
    spec = importlib.util.spec_from_file_location('audit_silver_charter_sql_contracts', AUDIT_SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


AUDIT = _load_audit()
FIXTURE_TABLES = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding='utf-8'))['tables']


def _primary_for_empty(empty_path: Path) -> Path:
    stem = empty_path.stem
    assert stem.endswith('_empty'), empty_path
    base = stem[:-len('_empty')]
    for candidate in (empty_path.parent / f'{base}.sql', empty_path.parent / f'{base}.sql.j2'):
        if candidate.exists():
            return candidate
    raise AssertionError(f'missing primary SQL sibling for {empty_path}')


def _all_empty_cases() -> list[tuple[str, Path, Path]]:
    cases = []
    for layer, directory in (('silver', SILVER_DIR), ('gold', GOLD_DIR)):
        for emp in sorted(directory.glob('*_empty.sql')):
            cases.append((layer, emp, _primary_for_empty(emp)))
    return cases


def _transpile_for_duckdb(raw_sql: str) -> str:
    rendered = sqlglot.transpile(raw_sql, read='trino', write='duckdb')[0]
    return (
        rendered
        .replace('iceberg.bronze.', 'bronze.')
        .replace('iceberg.silver.', 'silver.')
        .replace('iceberg.gold.', 'gold.')
    )


def _create_bronze_table(con, fq_table: str, rows: list[dict] = ()) -> None:
    columns = FIXTURE_TABLES[fq_table]['columns']
    ddl = ', '.join(f'"{col}" {BRONZE_DDL_TYPES[dtype]}' for col, dtype in columns.items())
    con.execute(f'CREATE TABLE {fq_table} ({ddl})')
    if rows:
        col_list = ', '.join(f'"{col}"' for col in columns)
        placeholders = ', '.join('?' for _ in columns)
        con.executemany(
            f'INSERT INTO {fq_table} ({col_list}) VALUES ({placeholders})',
            [[row.get(col) for col in columns] for row in rows],
        )


# ---------------------------------------------------------------------------
# 1. All 8 `*_empty.sql` fallback contracts (2 Silver + 6 Gold)
# ---------------------------------------------------------------------------


class TestEmptyFallbackSqlContracts:
    def test_exact_inventory_of_empty_fallbacks(self):
        silver_stems = {p.stem for p in SILVER_DIR.glob('*_empty.sql')}
        gold_stems = {p.stem for p in GOLD_DIR.glob('*_empty.sql')}
        assert silver_stems == EXPECTED_SILVER_EMPTY
        assert gold_stems == EXPECTED_GOLD_EMPTY

    @pytest.mark.parametrize(
        'layer,empty_path,primary_path',
        _all_empty_cases(),
        ids=[f'{layer}:{emp.stem}' for layer, emp, _ in _all_empty_cases()],
    )
    def test_empty_parses_executes_zero_rows_and_matches_primary_columns(
        self, layer: str, empty_path: Path, primary_path: Path,
    ):
        empty_raw = empty_path.read_text(encoding='utf-8')
        primary_raw = primary_path.read_text(encoding='utf-8')

        # 1) Valid single Trino SELECT statement (no DDL/DML).
        parsed = sqlglot.parse_one(empty_raw, read='trino')
        assert isinstance(parsed, sqlglot.exp.Select)

        # 2) Execute in DuckDB over populated spine tables -> MUST return 0 rows.
        con = duckdb.connect(':memory:')
        try:
            con.execute('CREATE SCHEMA bronze; CREATE SCHEMA silver; CREATE SCHEMA gold;')
            con.execute(
                'CREATE TABLE silver.xref_player ('
                'canonical_id VARCHAR, source VARCHAR, source_id VARCHAR, '
                'league VARCHAR, season VARCHAR, confidence VARCHAR)'
            )
            con.execute(
                "INSERT INTO silver.xref_player VALUES "
                "('fb_1', 'fbref', '1', 'ENG-Premier League', '2425', 'exact')"
            )
            con.execute(
                'CREATE TABLE gold.dim_match (match_id VARCHAR, league VARCHAR, season VARCHAR)'
            )
            con.execute(
                "INSERT INTO gold.dim_match VALUES ('m_1', 'ENG-Premier League', '2425')"
            )

            cur = con.execute(_transpile_for_duckdb(empty_raw))
            rows = cur.fetchall()
            executed_cols = [desc[0] for desc in cur.description]
        finally:
            con.close()

        assert rows == [], f'{empty_path.name} must yield 0 rows even when spine is non-empty'

        # 3) Exact column names & column order match primary `.sql[.j2]`.
        primary_cols = AUDIT.extract_select_columns(primary_raw)
        ast_empty_cols = AUDIT.extract_select_columns(empty_raw)
        assert executed_cols == ast_empty_cols
        assert executed_cols == primary_cols, (
            f'{empty_path.name} columns diverge from {primary_path.name}:\n'
            f'  primary: {primary_cols}\n'
            f'  empty  : {executed_cols}'
        )
        assert '_silver_created_at' not in executed_cols
        assert '_gold_created_at' not in executed_cols

        # 4) Charter R8 parity check passes on the primary file.
        findings = (
            AUDIT.audit_file(primary_path)
            if layer == 'silver'
            else AUDIT.audit_gold_file(primary_path)
        )
        assert [f for f in findings if f['rule'] == 'R8'] == []


# ---------------------------------------------------------------------------
# 2. SoFIFA Silver SQL templates (`sofifa_edition_lookup`, `sofifa_league_lookup`,
#    `sofifa_team_profile`)
# ---------------------------------------------------------------------------


class TestSofifaEditionLookupSql:
    SQL_PATH = SILVER_DIR / 'sofifa_edition_lookup.sql'

    def _run(self, version_rows: list[dict]) -> tuple[list[dict], list[str]]:
        con = duckdb.connect(':memory:')
        try:
            con.execute('CREATE SCHEMA bronze')
            _create_bronze_table(con, 'bronze.sofifa_versions', version_rows)
            cur = con.execute(_transpile_for_duckdb(self.SQL_PATH.read_text(encoding='utf-8')))
            cols = [d[0] for d in cur.description]
            out = [dict(zip(cols, r)) for r in cur.fetchall()]
        finally:
            con.close()
        return out, cols

    def test_columns_dedup_and_null_filtering(self):
        rows, cols = self._run([
            {
                'version_id': 240001,
                'fifa_edition': 'FIFA 24',
                'update': 'Sep 22, 2023',
                '_ingested_at': datetime(2026, 6, 1, 10, 0, 0),
                '_batch_id': 'b1',
                '_entity_type': 'versions',
                '_source': 'sofifa',
            },
            {
                'version_id': 240001,
                'fifa_edition': 'FC 24',
                'update': 'Jun 12, 2024',
                '_ingested_at': datetime(2026, 6, 2, 10, 0, 0),
                '_batch_id': 'b2',
                '_entity_type': 'versions',
                '_source': 'sofifa',
            },
            {
                'version_id': 260005,
                'fifa_edition': 'FC 26',
                'update': 'Oct 15, 2025',
                '_ingested_at': datetime(2026, 6, 3, 10, 0, 0),
                '_batch_id': 'b3',
                '_entity_type': 'versions',
                '_source': 'sofifa',
            },
            {
                'version_id': None,
                'fifa_edition': 'BROKEN',
                'update': 'Jan 1, 2026',
                '_ingested_at': datetime(2026, 6, 4, 10, 0, 0),
                '_batch_id': 'b4',
                '_entity_type': 'versions',
                '_source': 'sofifa',
            },
        ])
        assert cols == ['version_id', 'fifa_edition', 'update_label', '_bronze_ingested_at']
        assert len(rows) == 2
        by_id = {r['version_id']: r for r in rows}
        assert set(by_id) == {240001, 260005}
        assert by_id[240001]['fifa_edition'] == 'FC 24'
        assert by_id[240001]['update_label'] == 'Jun 12, 2024'
        assert by_id[240001]['_bronze_ingested_at'] == datetime(2026, 6, 2, 10, 0, 0)
        assert not AUDIT.has_unsanctioned_error(
            'sofifa_edition_lookup', AUDIT.audit_file(self.SQL_PATH),
        )


class TestSofifaLeagueLookupSql:
    SQL_PATH = SILVER_DIR / 'sofifa_league_lookup.sql'

    def _run(self, league_rows: list[dict]) -> tuple[list[dict], list[str]]:
        con = duckdb.connect(':memory:')
        try:
            con.execute('CREATE SCHEMA bronze')
            _create_bronze_table(con, 'bronze.sofifa_leagues', league_rows)
            cur = con.execute(_transpile_for_duckdb(self.SQL_PATH.read_text(encoding='utf-8')))
            cols = [d[0] for d in cur.description]
            out = [dict(zip(cols, r)) for r in cur.fetchall()]
        finally:
            con.close()
        return out, cols

    def test_columns_dedup_type_cast_and_null_filtering(self):
        rows, cols = self._run([
            {
                'league': 'ENG-Premier League',
                'league_id': 13,
                '_ingested_at': datetime(2026, 6, 1, 8, 0, 0),
                '_batch_id': 'b1',
                '_entity_type': 'leagues',
                '_source': 'sofifa',
            },
            {
                'league': 'ENG-Premier League',
                'league_id': 1300,
                '_ingested_at': datetime(2026, 6, 5, 8, 0, 0),
                '_batch_id': 'b2',
                '_entity_type': 'leagues',
                '_source': 'sofifa',
            },
            {
                'league': 'ESP-La Liga',
                'league_id': 53,
                '_ingested_at': datetime(2026, 6, 5, 8, 0, 0),
                '_batch_id': 'b2',
                '_entity_type': 'leagues',
                '_source': 'sofifa',
            },
            {
                'league': None,
                'league_id': 999,
                '_ingested_at': datetime(2026, 6, 6, 8, 0, 0),
                '_batch_id': 'b3',
                '_entity_type': 'leagues',
                '_source': 'sofifa',
            },
        ])
        assert cols == ['league', 'sofifa_league_id', '_bronze_ingested_at']
        assert len(rows) == 2
        by_league = {r['league']: r for r in rows}
        assert by_league['ENG-Premier League']['sofifa_league_id'] == 1300
        assert isinstance(by_league['ENG-Premier League']['sofifa_league_id'], int)
        assert by_league['ESP-La Liga']['sofifa_league_id'] == 53
        assert not AUDIT.has_unsanctioned_error(
            'sofifa_league_lookup', AUDIT.audit_file(self.SQL_PATH),
        )


class TestSofifaTeamProfileSql:
    SQL_PATH = SILVER_DIR / 'sofifa_team_profile.sql'

    def _run(
        self,
        team_rows: list[dict],
        rating_rows: list[dict],
        xref_rows: list[tuple] = (),
    ) -> tuple[list[dict], list[str]]:
        con = duckdb.connect(':memory:')
        try:
            con.execute('CREATE SCHEMA bronze; CREATE SCHEMA silver;')
            _create_bronze_table(con, 'bronze.sofifa_teams', team_rows)
            _create_bronze_table(con, 'bronze.sofifa_team_ratings', rating_rows)
            con.execute(
                'CREATE TABLE silver.xref_team ('
                'canonical_id VARCHAR, source VARCHAR, source_id VARCHAR, '
                'league VARCHAR, season VARCHAR, confidence VARCHAR)'
            )
            if xref_rows:
                con.executemany(
                    'INSERT INTO silver.xref_team VALUES (?, ?, ?, ?, ?, ?)',
                    xref_rows,
                )
            cur = con.execute(_transpile_for_duckdb(self.SQL_PATH.read_text(encoding='utf-8')))
            cols = [d[0] for d in cur.description]
            out = [dict(zip(cols, r)) for r in cur.fetchall()]
        finally:
            con.close()
        return out, cols

    def test_dedup_season_slug_money_parsing_and_xref_resolution(self):
        teams = [
            # Duplicate Arsenal FIFA 24: older ingest loses, newer ingest wins.
            {
                'team_id': 1,
                'fifa_edition': 'FIFA 24',
                'league': 'ENG-Premier League',
                'team': 'Arsenal Old',
                'update': 'u1',
                '_ingested_at': datetime(2026, 6, 1, 9, 0, 0),
                '_batch_id': 'b1',
                '_entity_type': 'teams',
                '_source': 'sofifa',
            },
            {
                'team_id': 1,
                'fifa_edition': 'FIFA 24',
                'league': 'ENG-Premier League',
                'team': 'Arsenal',
                'update': 'u2',
                '_ingested_at': datetime(2026, 6, 2, 9, 0, 0),
                '_batch_id': 'b2',
                '_entity_type': 'teams',
                '_source': 'sofifa',
            },
            # Orphan club in FC 26 ('FC 26' -> '2526') with K budget and M worth.
            {
                'team_id': 2,
                'fifa_edition': 'FC 26',
                'league': 'ENG-Premier League',
                'team': 'Promoted Town',
                'update': 'u1',
                '_ingested_at': datetime(2026, 6, 2, 9, 0, 0),
                '_batch_id': 'b2',
                '_entity_type': 'teams',
                '_source': 'sofifa',
            },
            # Single-digit boundary ('FIFA 10' -> '0910') verifying LPAD 2-digit slug.
            {
                'team_id': 3,
                'fifa_edition': 'FIFA 10',
                'league': 'ESP-La Liga',
                'team': 'Real Madrid',
                'update': 'u1',
                '_ingested_at': datetime(2026, 6, 2, 9, 0, 0),
                '_batch_id': 'b2',
                '_entity_type': 'teams',
                '_source': 'sofifa',
            },
            # Null team_id must be dropped.
            {
                'team_id': None,
                'fifa_edition': 'FIFA 24',
                'league': 'ENG-Premier League',
                'team': 'Ghost FC',
                'update': 'u1',
                '_ingested_at': datetime(2026, 6, 3, 9, 0, 0),
                '_batch_id': 'b3',
                '_entity_type': 'teams',
                '_source': 'sofifa',
            },
        ]
        ratings = [
            # Older rating for Arsenal FIFA 24 (should lose dedup).
            {
                'team_id': 1,
                'fifa_edition': 'FIFA 24',
                'league': 'ENG-Premier League',
                'team': 'Arsenal',
                'overall': '80',
                'attack': '80',
                'midfield': '80',
                'defence': '80',
                'transfer_budget': '€10M',
                'club_worth': '€1.0B',
                'players': '25',
                'starting_xi_average_age': '25.0',
                'update': 'u1',
                '_ingested_at': datetime(2026, 6, 1, 9, 0, 0),
                '_batch_id': 'b1',
                '_entity_type': 'team_ratings',
                '_source': 'sofifa',
            },
            # Winning rating for Arsenal FIFA 24: €120.5M budget, €2.5B worth.
            {
                'team_id': 1,
                'fifa_edition': 'FIFA 24',
                'league': 'ENG-Premier League',
                'team': 'Arsenal',
                'overall': '85',
                'attack': '86',
                'midfield': '85',
                'defence': '84',
                'transfer_budget': '€120.5M',
                'club_worth': '€2.5B',
                'players': '28',
                'starting_xi_average_age': '24.6',
                'update': 'u2',
                '_ingested_at': datetime(2026, 6, 2, 10, 0, 0),
                '_batch_id': 'b2',
                '_entity_type': 'team_ratings',
                '_source': 'sofifa',
            },
            # Promoted Town FC 26: €250K budget, €45M worth.
            {
                'team_id': 2,
                'fifa_edition': 'FC 26',
                'league': 'ENG-Premier League',
                'team': 'Promoted Town',
                'overall': '71',
                'attack': '70',
                'midfield': '72',
                'defence': '71',
                'transfer_budget': '€250K',
                'club_worth': '€45M',
                'players': '24',
                'starting_xi_average_age': '26.2',
                'update': 'u1',
                '_ingested_at': datetime(2026, 6, 2, 10, 0, 0),
                '_batch_id': 'b2',
                '_entity_type': 'team_ratings',
                '_source': 'sofifa',
            },
        ]
        xref = [
            # Exact match for Arsenal in (ENG-Premier League, 2324).
            ('team_arsenal', 'sofifa', 'Arsenal', 'ENG-Premier League', '2324', 'name_alias'),
            # Different season for Arsenal -> must NOT fan out onto 2324 row!
            ('team_arsenal_wrong_season', 'sofifa', 'Arsenal', 'ENG-Premier League', '2425', 'name_alias'),
            # Different league for Arsenal -> must NOT match!
            ('team_arsenal_wrong_league', 'sofifa', 'Arsenal', 'ESP-La Liga', '2324', 'name_alias'),
            # Orphan entry for Promoted Town -> filtered by `confidence <> 'orphan'`, so canonical_id stays NULL.
            ('sf_promoted_town', 'sofifa', 'Promoted Town', 'ENG-Premier League', '2526', 'orphan'),
        ]

        rows, cols = self._run(teams, ratings, xref)
        assert cols == [
            'team_id', 'canonical_id', 'team_name',
            'overall', 'attack', 'midfield', 'defence',
            'transfer_budget_eur', 'club_worth_eur', 'squad_size', 'starting_xi_average_age',
            'fifa_edition', '_bronze_ingested_at', 'league', 'season',
        ]
        assert cols[-2:] == ['league', 'season']
        assert len(rows) == 3

        by_key = {(r['team_id'], r['fifa_edition']): r for r in rows}

        ars = by_key[(1, 'FIFA 24')]
        assert ars['season'] == '2324'
        assert ars['team_name'] == 'Arsenal'
        assert ars['canonical_id'] == 'team_arsenal'
        assert (ars['overall'], ars['attack'], ars['midfield'], ars['defence']) == (85, 86, 85, 84)
        assert ars['transfer_budget_eur'] == 120_500_000
        assert ars['club_worth_eur'] == 2_500_000_000
        assert ars['squad_size'] == 28
        assert ars['starting_xi_average_age'] == pytest.approx(24.6)

        prom = by_key[(2, 'FC 26')]
        assert prom['season'] == '2526'
        assert prom['canonical_id'] is None  # orphan excluded -> NULL canonical_id
        assert prom['team_name'] == 'Promoted Town'
        assert prom['transfer_budget_eur'] == 250_000
        assert prom['club_worth_eur'] == 45_000_000

        rm = by_key[(3, 'FIFA 10')]
        assert rm['season'] == '0910'
        assert rm['team_name'] == 'Real Madrid'
        assert rm['canonical_id'] is None
        assert rm['overall'] is None  # LEFT JOIN ratings tolerated when ratings row absent

        # Non-null invariants across all emitted rows.
        for r in rows:
            assert r['team_id'] is not None
            assert r['team_name'] is not None
            assert r['league'] is not None
            assert r['season'] is not None and len(r['season']) == 4

        findings = AUDIT.audit_file(self.SQL_PATH)
        assert [f for f in findings if f['sev'] == 'ERROR'] == []
