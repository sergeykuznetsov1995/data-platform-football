"""Focused SQL contract tests for the frozen Transfermarkt native-v2 Gold models.

Legacy Silver `*_v2.sql` tests were retired with the 16 obsolete SQL files in
#2848 (Charter §8 core schema registration).
"""
from __future__ import annotations

from pathlib import Path

import pytest


sqlglot = pytest.importorskip('sqlglot')
duckdb = pytest.importorskip('duckdb')


ROOT = Path(__file__).resolve().parents[3]
GOLD = ROOT / 'dags' / 'sql' / 'gold'


def _text(path: Path) -> str:
    return path.read_text(encoding='utf-8')


def _duckdb_sql(path: Path) -> str:
    rendered = sqlglot.transpile(_text(path), read='trino', write='duckdb')[0]
    return rendered.replace('iceberg.bronze.', 'bronze.').replace(
        'iceberg.silver.', 'silver.',
    ).replace('iceberg.gold.', 'gold.')


def test_team_season_value_uses_current_squad_snapshot():
    sql = ' '.join(_text(GOLD / 'transfermarkt_team_season_market_value_v2.sql').lower().split())
    for relation in (
        'iceberg.silver.transfermarkt_squad_memberships_v2',
        'iceberg.silver.transfermarkt_player_attribute_observations_v2',
        'iceberg.silver.xref_team',
    ):
        assert relation in sql
    for legacy_input in (
        'market_value_points', 'competition_editions', 'player_team_season_assignment',
        'edition_end_date', 'assignment_status',
    ):
        assert legacy_input not in sql
    assert (
        'partition by player_id, league, season '
        'order by observed_at desc, _bronze_ingested_at desc, club_id asc'
    ) in sql
    assert (
        'partition by competition_id, edition_id, club_id, player_id '
        'order by observed_at desc, _bronze_ingested_at desc, _batch_id desc, source_body_hash desc'
    ) in sql
    assert 'x.league = p.league' in sql
    assert 'x.season = p.season' in sql
    assert 'ambiguous_players_excluded' in sql


def test_team_season_value_current_snapshot_executes():
    import duckdb

    with duckdb.connect() as con:
        con.execute("CREATE SCHEMA silver")
        con.execute("""
            CREATE TABLE silver.transfermarkt_squad_memberships_v2 (
                competition_id VARCHAR, edition_id VARCHAR, club_id VARCHAR, club_name VARCHAR,
                player_id VARCHAR, observed_at TIMESTAMP, _bronze_ingested_at TIMESTAMP,
                league VARCHAR, season VARCHAR
            )
        """)
        con.execute("""
            INSERT INTO silver.transfermarkt_squad_memberships_v2 VALUES
                ('eng', '25', 'a', 'Club A', 'p1', '2026-08-01', '2026-08-02', 'ENG', '2526'),
                ('eng', '25', 'b', 'Club B', 'p2', '2025-08-01', '2025-08-02', 'ENG', '2526'),
                ('eng', '25', 'a', 'Club A', 'p2', '2026-08-01', '2026-08-02', 'ENG', '2526'),
                ('eng', '25', 'o', 'Orphan Club', 'p3', '2026-08-01', '2026-08-02', 'ENG', '2526'),
                ('wc', '26', 'w', 'World Team', 'wc1', '2027-01-01', '2027-01-02', 'WORLD', '2026')
        """)
        con.execute("""
            CREATE TABLE silver.transfermarkt_player_attribute_observations_v2 (
                competition_id VARCHAR, edition_id VARCHAR, club_id VARCHAR, player_id VARCHAR,
                market_value_eur BIGINT, observed_at TIMESTAMP, _bronze_ingested_at TIMESTAMP,
                _batch_id VARCHAR, source_body_hash VARCHAR
            )
        """)
        con.execute("""
            INSERT INTO silver.transfermarkt_player_attribute_observations_v2 VALUES
                ('eng', '25', 'a', 'p1', 10000000, '2025-08-01', '2025-08-02', '1', 'a'),
                ('eng', '25', 'a', 'p1', 20000000, '2026-08-01', '2026-08-02', '2', 'b'),
                ('eng', '24', 'a', 'p1', 90000000, '2026-09-01', '2026-09-02', '3', 'c'),
                ('eng', '25', 'b', 'p2', 100000000, '2025-08-01', '2025-08-02', '1', 'd'),
                ('eng', '25', 'a', 'p2', 5000000, '2026-08-01', '2026-08-02', '2', 'e'),
                ('eng', '25', 'o', 'p3', NULL, '2026-08-01', '2026-08-02', '2', 'f'),
                ('wc', '26', 'w', 'wc1', 50000000, '2027-01-01', '2027-01-02', '3', 'g')
        """)
        con.execute("""
            CREATE TABLE silver.xref_team (
                source VARCHAR, source_id VARCHAR, canonical_id VARCHAR,
                confidence VARCHAR, league VARCHAR, season VARCHAR
            )
        """)
        con.execute("""
            INSERT INTO silver.xref_team VALUES
                ('transfermarkt', 'Club A', 'team_a', 'exact', 'ENG', '2526'),
                ('transfermarkt', 'Club A', 'unused', 'orphan', 'ENG', '2526'),
                ('transfermarkt', 'Club A', 'older_team', 'exact', 'ENG', '2425'),
                ('transfermarkt', 'Club A', 'other_team', 'exact', 'OTHER', '2526'),
                ('transfermarkt', 'Orphan Club', 'unmatched', 'orphan', 'ENG', '2526'),
                ('transfermarkt', 'World Team', 'world_team', 'exact', 'WORLD', '2026')
        """)
        result = con.execute(_duckdb_sql(GOLD / 'transfermarkt_team_season_market_value_v2.sql'))
        assert [column[0] for column in result.description] == [
            'team_id', 'team_name', 'squad_market_value_eur', 'valued_players',
            'assigned_players', 'ambiguous_players_excluded', 'league', 'season',
        ]
        assert sorted(result.fetchall()) == [
            ('team_a', 'Club A', 25_000_000, 2, 2, 0, 'ENG', '2526'),
            ('tm_orphan_club', 'Orphan Club', None, 0, 1, 0, 'ENG', '2526'),
            ('world_team', 'World Team', 50_000_000, 1, 1, 0, 'WORLD', '2026'),
        ]


def test_transfer_gold_v2_primary_key_and_upcoming_contract():
    sql = _text(GOLD / 'fct_transfer_v2.sql')
    assert 't.transfer_id' in sql
    assert 't.event_season' in sql
    assert 't.is_upcoming' in sql
    assert 'WHERE t.transfer_date IS NOT NULL' not in sql
    assert 't.league' not in sql and 't.season' not in sql


def test_manager_v2_rejects_many_coach_ids_per_canonical():
    sql = _text(GOLD / 'dim_manager_v2.sql')
    assert 'COUNT(*) OVER (PARTITION BY canonical_id)' in sql
    assert 'coach_ids_per_canonical = 1' in sql
    assert 'transfermarkt_coach_profiles_v2' in sql
    assert 'transfermarkt_coach_stints_v2' not in sql
