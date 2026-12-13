"""
Unit tests for scripts/audit_silver_charter.py — Layer A AST checks & Layer B schema checks.

Strategy
--------
``audit_silver_charter`` is a top-level script (not a package), so we load it
via ``importlib.util`` from its absolute path. ``audit_schema(cur, table)`` is
pure given a cursor whose ``DESCRIBE`` result we fake — no Trino, no network.

What we cover
-------------
S2 sanctioned year-start allowlist (#373 / #404):
- any Silver table with bigint ``season`` yields an **ERROR**.
- a table with proper varchar ``season`` yields no S2 finding.

Charter §8 core schemas:
- FotMob (#2016): context columns replace league/season (S1), declared columns
  and types are checked (S4), R7 blocks undeclared SQL files.
- ClubElo (#2041): the real seasonless/leagueless schema — global tables, no
  league/season, source ids (game_id, segment_id) without S3.
- Transfermarkt native v2 (SGR-P1-06): `transfermarkt_*_v2` routed to
  `transfermarkt_v2` core schema while legacy v1 tables stay under §4.

AST static checks (SGR-P1-07):
- CTE-wrapped `xref_*` join missing `league` or `season` -> R3 ERROR.
- Multi-`xref` query where 1st join is valid and 2nd misses `league` -> R3 ERROR.
- Jinja `.sql.j2` template with `{{ placeholder }}` / `{% if %}` + `xref_*` join.
- Broadened R1 rollup check on coarser non-`season`-named tables.
- Sibling `*_empty.sql` column mismatch -> R8 ERROR.
- Single-timestamp `ROW_NUMBER()` without tie-breaker -> R9 WARN.
- Direct `CAST(double_col AS VARCHAR)` float-ID hazard -> R10 WARN.
- Gold `audit_gold_xref_joins` / `audit_gold_file` (`xref_*` fan-out & `_canonical` leaks).
- Full repo `main(['--check'])` across all `silver_sql_files()` -> exit 0.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = REPO_ROOT / 'scripts' / 'audit_silver_charter.py'


def _load_module():
    spec = importlib.util.spec_from_file_location('audit_silver_charter', _SCRIPT_PATH)
    assert spec is not None and spec.loader is not None, f'cannot load {_SCRIPT_PATH}'
    mod = importlib.util.module_from_spec(spec)
    sys.modules['audit_silver_charter'] = mod
    spec.loader.exec_module(mod)
    return mod


mod = _load_module()


class _FakeCursor:
    """Returns a canned DESCRIBE result: list of (column, type) rows."""

    def __init__(self, cols):
        self._cols = cols

    def execute(self, sql):
        pass

    def fetchall(self):
        # audit_schema reads r[0] (name) and r[1] (type) only.
        return [(name, dtype) for name, dtype in self._cols]


def _s2(findings):
    return [f for f in findings if f['rule'] == 'S2']


class TestS2SeasonYearStartAllowlist:
    def test_year_start_table_with_bigint_season_is_warn(self):
        # #404: the SEASON_YEAR_START_OK allowlist is retired — a bigint season
        # is now a hard ERROR for EVERY Silver table (formerly-allowlisted ones too).
        cols = [('_silver_created_at', 'timestamp(6) with time zone'),
                ('league', 'varchar'), ('season', 'bigint')]
        findings = mod.audit_schema(_FakeCursor(cols), 'fbref_player_match_stats')
        s2 = _s2(findings)
        assert len(s2) == 1
        assert s2[0]['sev'] == 'ERROR'
        assert 'expected varchar slug' in s2[0]['detail']

    def test_non_allowlisted_table_with_bigint_season_is_error(self):
        cols = [('_silver_created_at', 'timestamp(6) with time zone'),
                ('league', 'varchar'), ('season', 'bigint')]
        findings = mod.audit_schema(_FakeCursor(cols), 'some_other_table')
        s2 = _s2(findings)
        assert len(s2) == 1
        assert s2[0]['sev'] == 'ERROR'

    def test_varchar_season_yields_no_s2(self):
        cols = [('_silver_created_at', 'timestamp(6) with time zone'),
                ('league', 'varchar'), ('season', 'varchar')]
        findings = mod.audit_schema(_FakeCursor(cols), 'fbref_player_match_stats')
        assert _s2(findings) == []


class TestUnsanctionedErrorGate:
    """has_unsanctioned_error — the --check gate condition (#372)."""

    def test_error_on_unsanctioned_table_trips_gate(self):
        findings = [{'rule': 'R6', 'sev': 'ERROR', 'detail': 'file contains DDL'}]
        assert mod.has_unsanctioned_error('some_new_table', findings) is True

    def test_error_on_sanctioned_table_does_not_trip_gate(self):
        # whoscored_player_season_aggregate is a registry EXCEPTION — sanctioned,
        # must not block (the 4 *_team_season rollups were migrated out in #370).
        findings = [{'rule': 'R1', 'sev': 'ERROR', 'detail': 'season-grain rollup'}]
        assert mod.has_unsanctioned_error('whoscored_player_season_aggregate', findings) is False

    def test_migrated_team_season_no_longer_sanctioned(self):
        # #370 team-wave: the 4 *_team_season rollups moved to Gold; their silver
        # SQL was deleted, so they are no longer in the registry. fbref_team_season_profile
        # stays in Silver but is now COMPLIANT (season-from-season conform, not a rollup).
        for t in ('fotmob_team_season', 'understat_team_season',
                  'whoscored_team_season', 'sofascore_team_season',
                  'fbref_team_season_profile'):
            assert t not in mod.SANCTIONED

    def test_no_findings_does_not_trip_gate(self):
        assert mod.has_unsanctioned_error('some_new_table', []) is False

    def test_warn_only_does_not_trip_gate(self):
        findings = [{'rule': 'R2', 'sev': 'WARN', 'detail': 'reads silver.x'}]
        assert mod.has_unsanctioned_error('some_new_table', findings) is False

    def test_resolved_table_no_longer_sanctioned(self):
        # sofascore_team_match resolved (#367): removed from registry, now COMPLIANT.
        findings = [{'rule': 'R2', 'sev': 'WARN', 'detail': 'reads silver.x'}]
        # WARN-only → COMPLIANT-ish, gate not tripped:
        assert mod.has_unsanctioned_error('sofascore_team_match', findings) is False
        # but a hypothetical ERROR on it WOULD now trip (no longer sanctioned):
        err = [{'rule': 'R6', 'sev': 'ERROR', 'detail': 'ddl'}]
        assert mod.has_unsanctioned_error('sofascore_team_match', err) is True
        # verdict: clean findings on a non-registry table → COMPLIANT.
        assert mod.verdict_of('sofascore_team_match', []) == ('COMPLIANT', '')


class TestFallbackFilesExcluded:
    """`*_empty.sql` fallbacks are not standalone tables — excluded from scan (#369)."""

    def test_sofifa_empty_fallback_not_in_registry(self):
        # Resolved #369: removed from SANCTIONED (was INVESTIGATE 'possible dead stub').
        assert 'sofifa_player_profile_empty' not in mod.SANCTIONED

    def test_silver_sql_files_excludes_empty_fallbacks(self):
        stems = {f.name.replace('.sql.j2', '').replace('.sql', '')
                 for f in mod.silver_sql_files()}
        # The empty fallback must not surface as a phantom table...
        assert 'sofifa_player_profile_empty' not in stems
        # ...while the real table it materializes is still audited.
        assert 'sofifa_player_profile' in stems
        # No `*_empty` stem leaks through the filter.
        assert not any(s.endswith(mod.FALLBACK_SUFFIX) for s in stems)


# ---- Charter §8: FotMob core schema (#2016) --------------------------------

_FOTMOB_CORE = {
    'context_columns': ['competition_id', 'source_season_key'],
    'lineage_columns': [{'name': '_bronze_ingested_at', 'type': 'TIMESTAMP(6)'}],
    'tables': {
        'fotmob_matches': {
            'scope': 'context',
            'columns': [
                {'name': 'competition_id', 'type': 'BIGINT'},
                {'name': 'source_season_key', 'type': 'VARCHAR'},
                {'name': 'match_id', 'type': 'BIGINT'},
                {'name': 'kickoff_utc', 'type': 'TIMESTAMP(6) WITH TIME ZONE'},
            ],
            'raw_json': [{'name': 'h2h_json'}],
        },
        'fotmob_players': {
            'scope': 'global',
            'columns': [{'name': 'player_id', 'type': 'BIGINT'}],
        },
    },
}

_MATCHES_OK = [('competition_id', 'bigint'), ('source_season_key', 'varchar'),
               ('match_id', 'bigint'), ('kickoff_utc', 'timestamp(6) with time zone'),
               ('h2h_json', 'varchar'), ('_bronze_ingested_at', 'timestamp(6)'),
               ('_silver_created_at', 'timestamp(6)')]


_CORES = {'fotmob': _FOTMOB_CORE}


def _schema(table, cols, cores=_CORES):
    return mod.audit_schema(_FakeCursor(cols), table, cores)


class TestFotmobCoreSchema:
    def test_declared_context_table_without_league_season_is_clean(self):
        assert _schema('fotmob_matches', _MATCHES_OK) == []

    def test_global_profile_needs_no_context_columns(self):
        cols = [('player_id', 'bigint'), ('_bronze_ingested_at', 'timestamp(6)'),
                ('_silver_created_at', 'timestamp(6)')]
        assert _schema('fotmob_players', cols) == []

    def test_missing_context_column_is_error(self):
        cols = [c for c in _MATCHES_OK if c[0] != 'source_season_key']
        rules = {(f['rule'], f['sev']) for f in _schema('fotmob_matches', cols)}
        assert ('S1', 'ERROR') in rules and ('S4', 'ERROR') in rules

    def test_type_drift_is_error(self):
        cols = [(n, 'varchar' if n == 'competition_id' else t) for n, t in _MATCHES_OK]
        found = _schema('fotmob_matches', cols)
        assert [f['sev'] for f in found if f['rule'] == 'S4'] == ['ERROR']

    def test_undeclared_column_is_warn(self):
        found = _schema('fotmob_matches', _MATCHES_OK + [('extra_col', 'varchar')])
        assert [(f['rule'], f['sev']) for f in found] == [('S4', 'WARN')]

    def test_other_sources_keep_league_season_and_bare_id_rules(self):
        # The FotMob rules must not weaken the charter for any other source.
        found = _schema('sofascore_shots', [('shot_id', 'bigint'),
                                            ('_silver_created_at', 'timestamp(6)')])
        rules = {(f['rule'], f['sev']) for f in found}
        assert ('S1', 'ERROR') in rules and ('S3', 'WARN') in rules

    def test_undeclared_fotmob_table_falls_back_to_standard_rules(self):
        found = _schema('fotmob_shots', [('shot_id', 'bigint'),
                                         ('_silver_created_at', 'timestamp(6)')])
        assert {f['rule'] for f in found} >= {'S1', 'S3'}


class TestFotmobCoreLayerA:
    def _audit(self, tmp_path, stem):
        f = tmp_path / f'{stem}.sql.j2'
        f.write_text('SELECT match_id FROM iceberg.bronze.fotmob_matches_current\n')
        return mod.audit_file(f, _CORES)

    def test_undeclared_fotmob_file_is_unsanctioned_error(self, tmp_path):
        found = self._audit(tmp_path, 'fotmob_match_extras')
        assert [f['rule'] for f in found if f['sev'] == 'ERROR'] == ['R7']
        assert mod.has_unsanctioned_error('fotmob_match_extras', found)

    def test_declared_fotmob_file_skips_naming_heuristic(self, tmp_path):
        # 'fotmob_players' has a grain token anyway; use a declared name without one.
        cores = {'fotmob': {'tables': {'fotmob_standings': {'scope': 'context'}}}}
        f = tmp_path / 'fotmob_standings.sql'
        f.write_text('SELECT 1 AS x FROM iceberg.bronze.fotmob_standings_current\n')
        assert mod.audit_file(f, cores) == []

    def test_non_fotmob_naming_rule_unchanged(self, tmp_path):
        f = tmp_path / 'sofascore_standings.sql'
        f.write_text('SELECT 1 AS x FROM iceberg.bronze.sofascore_standings\n')
        assert [f_['rule'] for f_ in mod.audit_file(f, _CORES)] == ['R5']

    def test_registered_core_schema_sources(self):
        # #2016 FotMob, #2041 ClubElo, SGR-P1-06 Transfermarkt native v2.
        assert set(mod.CORE_SCHEMAS) == {'fotmob', 'clubelo', 'transfermarkt_v2'}
        loaded = mod.load_core_schemas()
        for src in ('fotmob', 'clubelo', 'transfermarkt_v2'):
            assert loaded[src] and loaded[src]['tables'], src

    def test_missing_schema_file_loads_empty(self, tmp_path):
        assert mod._load_yaml(tmp_path / 'absent.yaml') == {}


# ---- Charter §8: ClubElo core schema (#2041) --------------------------------

# The real registered schema (seasonless/leagueless: context_columns [], all global).
_CLUBELO_CORE = mod.load_core_schemas()['clubelo']


def _clubelo_cols(table, drop=(), extra=()):
    """A clean DESCRIBE of a declared table: declared + lineage + runner columns."""
    cols = [(c['name'], c['type'].lower()) for c in _CLUBELO_CORE['tables'][table]['columns']]
    cols += [(c['name'], c['type'].lower()) for c in _CLUBELO_CORE['lineage_columns']]
    cols.append(('_silver_created_at', 'timestamp(6)'))
    return [c for c in cols if c[0] not in drop] + list(extra)


class TestClubeloCoreSchema:
    """Layer B against the real schema: global tables need neither league/season nor ids."""

    def _schema(self, table, cols):
        return mod.audit_schema(_FakeCursor(cols), table, {'clubelo': _CLUBELO_CORE})

    def test_all_declared_tables_clean_without_league_season(self):
        for table in _CLUBELO_CORE['tables']:
            assert self._schema(table, _clubelo_cols(table)) == [], table

    def test_source_ids_game_id_segment_id_do_not_trip_s3(self):
        # §8: ids are source ids, the bare-*_id heuristic (S3) is not applied.
        fixture = self._schema('clubelo_fixture', _clubelo_cols('clubelo_fixture'))
        assert ('game_id', 'bigint') in _clubelo_cols('clubelo_fixture')
        assert fixture == []
        assert ('segment_id', 'integer') in _clubelo_cols('clubelo_club_elo_history')

    def test_missing_silver_created_at_is_error(self):
        cols = _clubelo_cols('clubelo_club_rating_daily', drop=('_silver_created_at',))
        found = self._schema('clubelo_club_rating_daily', cols)
        assert [(f['rule'], f['sev']) for f in found] == [('S1', 'ERROR')]

    def test_type_drift_is_error(self):
        cols = [(n, 'bigint' if n == 'elo' else t) for n, t in _clubelo_cols('clubelo_club_rating_daily')]
        found = self._schema('clubelo_club_rating_daily', cols)
        assert [(f['rule'], f['sev']) for f in found if f['rule'] == 'S4'] == [('S4', 'ERROR')]

    def test_undeclared_column_is_warn(self):
        cols = _clubelo_cols('clubelo_club', extra=[('extra_col', 'varchar')])
        found = self._schema('clubelo_club', cols)
        assert [(f['rule'], f['sev']) for f in found] == [('S4', 'WARN')]

    def test_undeclared_clubelo_table_falls_back_to_standard_rules(self):
        # Not declared in the schema → §4 applies again: league/season + bare ids.
        cols = [('game_id', 'bigint'), ('_silver_created_at', 'timestamp(6)')]
        rules = {(f['rule'], f['sev']) for f in self._schema('clubelo_extra', cols)}
        assert ('S1', 'ERROR') in rules and ('S3', 'WARN') in rules


class TestClubeloCoreLayerA:
    def _audit(self, tmp_path, stem):
        f = tmp_path / f'{stem}.sql'
        f.write_text('SELECT club_key FROM iceberg.bronze.clubelo_rank_snapshot\n')
        return mod.audit_file(f, {'clubelo': _CLUBELO_CORE})

    def test_all_declared_stems_pass_cleanly(self, tmp_path):
        # Declared names skip R5 — e.g. clubelo_club has no grain token.
        for stem in _CLUBELO_CORE['tables']:
            assert self._audit(tmp_path, stem) == [], stem

    def test_undeclared_clubelo_file_is_unsanctioned_error(self, tmp_path):
        found = self._audit(tmp_path, 'clubelo_extra')
        assert [f['rule'] for f in found if f['sev'] == 'ERROR'] == ['R7']
        assert mod.has_unsanctioned_error('clubelo_extra', found)

    def test_non_registered_sources_keep_naming_rule(self, tmp_path):
        f = tmp_path / 'sofascore_clubs.sql'
        f.write_text('SELECT 1 AS x FROM iceberg.bronze.sofascore_league_table\n')
        assert [f_['rule'] for f_ in mod.audit_file(f, {'clubelo': _CLUBELO_CORE})] == ['R5']


# ---- Charter §8: Transfermarkt Native v2 (`SGR-P1-06`) ----------------------

_TM_V2_CORE = mod.load_core_schemas()['transfermarkt_v2']


class TestTransfermarktV2CoreRouting:
    def test_only_v2_tables_route_to_transfermarkt_v2_core_schema(self):
        assert len(_TM_V2_CORE['tables']) == 12
        for table in _TM_V2_CORE['tables']:
            assert mod.core_source_for_table(table) == 'transfermarkt_v2'
        assert mod.core_source_for_table('transfermarkt_undeclared_v2') == 'transfermarkt_v2'
        for legacy_v1 in (
            'transfermarkt_players',
            'transfermarkt_transfers',
            'transfermarkt_market_value_history',
            'transfermarkt_coaches',
        ):
            assert mod.core_source_for_table(legacy_v1) is None

    def test_undeclared_v2_table_trips_r7_while_legacy_v1_does_not(self, tmp_path):
        v2_extra = tmp_path / 'transfermarkt_rumours_v2.sql'
        v2_extra.write_text('SELECT player_id FROM iceberg.bronze.transfermarkt_players\n')
        v2_findings = mod.audit_file(v2_extra)
        assert [f['rule'] for f in v2_findings if f['sev'] == 'ERROR'] == ['R7']

        v1_file = tmp_path / 'transfermarkt_players.sql'
        v1_file.write_text('SELECT player_id, league, season FROM iceberg.bronze.transfermarkt_players\n')
        v1_findings = mod.audit_file(v1_file)
        assert 'R7' not in {f['rule'] for f in v1_findings}

    def test_audit_core_sql_detects_column_and_cast_drift(self, tmp_path):
        bad_sql = tmp_path / 'transfermarkt_competitions_v2.sql'
        bad_sql.write_text(
            'SELECT CAST(competition_id AS BIGINT) AS competition_id '
            'FROM iceberg.bronze.transfermarkt_competitions\n'
        )
        findings = mod.audit_core_sql(bad_sql, _TM_V2_CORE, 'transfermarkt_competitions_v2')
        s4_errors = [f for f in findings if f['rule'] == 'S4' and f['sev'] == 'ERROR']
        assert any('missing declared column slug' in f['detail'] for f in s4_errors)
        assert any('cast as bigint, declared varchar' in f['detail'] for f in s4_errors)


# ---- AST Blind-Spot Fixes (`SGR-P1-07`) ------------------------------------


class TestAstXrefAndJinjaAudits:
    def test_cte_wrapped_xref_join_missing_season_is_caught_as_r3(self, tmp_path):
        f = tmp_path / 'sofascore_team_profile.sql'
        f.write_text(
            """
            WITH xr AS (
                SELECT canonical_id, source_id, league, season
                FROM iceberg.silver.xref_team
                WHERE source = 'sofascore'
            )
            SELECT t.team_id AS team_id_raw, xr.canonical_id AS team_id_canonical, t.league, t.season
            FROM iceberg.bronze.sofascore_league_table t
            LEFT JOIN xr
              ON xr.source_id = t.team
             AND xr.league = t.league
            """
        )
        findings = mod.audit_file(f)
        r3 = [x for x in findings if x['rule'] == 'R3']
        assert len(r3) == 1
        assert r3[0]['sev'] == 'ERROR'
        assert 'season' in r3[0]['detail']

    def test_cte_dropping_season_from_projection_is_caught_as_r3(self, tmp_path):
        f = tmp_path / 'sofascore_player_profile.sql'
        f.write_text(
            """
            WITH xr AS (
                SELECT canonical_id, source_id, league
                FROM iceberg.silver.xref_player
                WHERE source = 'sofascore'
            )
            SELECT p.player_id AS player_id_raw, xr.canonical_id AS player_id_canonical, p.league, p.season
            FROM iceberg.bronze.sofascore_player_profile p
            LEFT JOIN xr
              ON xr.source_id = p.player_id
             AND xr.league = p.league
            """
        )
        findings = mod.audit_file(f)
        r3 = [x for x in findings if x['rule'] == 'R3']
        assert len(r3) == 1
        assert r3[0]['sev'] == 'ERROR'

    def test_multi_xref_query_second_join_missing_league_is_caught(self, tmp_path):
        # Proves the old `break`-after-first-xref blind spot is eliminated.
        f = tmp_path / 'understat_player_match.sql'
        f.write_text(
            """
            SELECT
                s.player_id AS player_id_raw,
                xp.canonical_id AS player_id_canonical,
                xt.canonical_id AS team_id_canonical,
                s.league,
                s.season
            FROM iceberg.bronze.understat_player_match_stats s
            LEFT JOIN iceberg.silver.xref_player xp
              ON xp.source = 'understat'
             AND xp.source_id = CAST(s.player_id AS VARCHAR)
             AND xp.league = s.league
             AND xp.season = CAST(s.season AS VARCHAR)
            LEFT JOIN iceberg.silver.xref_team xt
              ON xt.source = 'understat'
             AND xt.source_id = s.team
             AND xt.season = CAST(s.season AS VARCHAR)
            """
        )
        findings = mod.audit_file(f)
        r3 = [x for x in findings if x['rule'] == 'R3']
        assert len(r3) == 1
        assert r3[0]['sev'] == 'ERROR'
        assert 'xref_team' in r3[0]['detail']
        assert 'league' in r3[0]['detail']

    def test_jinja_sql_j2_template_with_placeholders_and_xref_is_audited(self, tmp_path):
        bad_j2 = tmp_path / 'capology_player_salaries.sql.j2'
        bad_j2.write_text(
            """
            WITH aliases AS (
                SELECT raw_name, canonical_name
                FROM (VALUES
                    {{ team_aliases_values_sql }}
                ) AS t(raw_name, canonical_name)
            )
            SELECT s.player_slug, xp.canonical_id AS player_id_canonical, s.league, s.season
            FROM iceberg.bronze.capology_salaries s
            LEFT JOIN aliases a ON a.raw_name = s.club
            {% if enable_xref %}
            LEFT JOIN iceberg.silver.xref_player xp
              ON xp.source = 'capology'
             AND xp.source_id = s.player_slug
             AND xp.league = s.league
            {% endif %}
            WHERE {{ salary_scope }}
            """
        )
        bad_findings = mod.audit_file(bad_j2)
        assert [x['rule'] for x in bad_findings if x['rule'] == 'R3'] == ['R3']

        good_j2 = tmp_path / 'capology_team_salaries.sql.j2'
        good_j2.write_text(
            bad_j2.read_text().replace(
                'AND xp.league = s.league',
                'AND xp.league = s.league AND xp.season = s.season',
            )
        )
        good_findings = mod.audit_file(good_j2)
        assert [x for x in good_findings if x['rule'] == 'R3'] == []


class TestR8EmptyFallbackParityR9TiebreakerR10FloatCastAndBroadenedR1:
    def test_sibling_empty_sql_column_mismatch_trips_r8_error(self, tmp_path):
        primary = tmp_path / 'sofifa_player_profile.sql'
        empty = tmp_path / 'sofifa_player_profile_empty.sql'
        primary.write_text(
            'SELECT player_id AS player_id_raw, overall, league, season '
            'FROM iceberg.bronze.sofifa_player_ratings\n'
        )
        empty.write_text(
            'SELECT CAST(NULL AS BIGINT) AS player_id_raw, '
            'CAST(NULL AS VARCHAR) AS league, CAST(NULL AS VARCHAR) AS season '
            'WHERE 1 = 0\n'
        )
        findings = mod.audit_file(primary)
        r8 = [f for f in findings if f['rule'] == 'R8']
        assert len(r8) == 1
        assert r8[0]['sev'] == 'ERROR'
        assert mod.has_unsanctioned_error('sofifa_player_profile', findings) is True

        # Matching column list & order clears R8.
        empty.write_text(
            'SELECT CAST(NULL AS BIGINT) AS player_id_raw, '
            'CAST(NULL AS INTEGER) AS overall, '
            'CAST(NULL AS VARCHAR) AS league, CAST(NULL AS VARCHAR) AS season '
            'WHERE 1 = 0\n'
        )
        assert [f for f in mod.audit_file(primary) if f['rule'] == 'R8'] == []

    def test_row_number_without_tiebreaker_emits_r9_warn(self, tmp_path):
        no_tie = tmp_path / 'sofascore_player_profile.sql'
        no_tie.write_text(
            """
            SELECT player_id, league, season
            FROM (
                SELECT player_id, league, season,
                       ROW_NUMBER() OVER (PARTITION BY id ORDER BY _ingested_at DESC) AS rn
                FROM iceberg.bronze.sofascore_player_profile
            )
            WHERE rn = 1
            """
        )
        findings = mod.audit_file(no_tie)
        r9 = [f for f in findings if f['rule'] == 'R9']
        assert len(r9) == 1
        assert r9[0]['sev'] == 'WARN'
        assert mod.has_unsanctioned_error('sofascore_player_profile', findings) is False

        with_tie = tmp_path / 'sofascore_team_profile.sql'
        with_tie.write_text(
            no_tie.read_text().replace(
                'ORDER BY _ingested_at DESC',
                'ORDER BY _ingested_at DESC, _batch_id DESC',
            )
        )
        assert [f for f in mod.audit_file(with_tie) if f['rule'] == 'R9'] == []

    def test_direct_double_to_varchar_cast_emits_r10_warn(self, tmp_path):
        # `home_team_id` in bronze.sofascore_schedule is typed `double` in bronze_schemas.json.
        bad = tmp_path / 'sofascore_match_profile.sql'
        bad.write_text(
            'SELECT CAST(home_team_id AS VARCHAR) AS home_team_id_raw, league, season '
            'FROM iceberg.bronze.sofascore_schedule\n'
        )
        r10 = [f for f in mod.audit_file(bad) if f['rule'] == 'R10']
        assert len(r10) == 1
        assert r10[0]['sev'] == 'WARN'

        safe = tmp_path / 'sofascore_match_history.sql'
        safe.write_text(
            'SELECT CAST(CAST(home_team_id AS BIGINT) AS VARCHAR) AS home_team_id_raw, league, season '
            'FROM iceberg.bronze.sofascore_schedule\n'
        )
        assert [f for f in mod.audit_file(safe) if f['rule'] == 'R10'] == []

        # Non-ID DOUBLE metric columns (e.g. `fee_value` in diagnostic `_conform_issues_json`)
        # must NOT false-positive R10.
        metric = tmp_path / 'fotmob_fee_diagnostic_profile.sql'
        metric.write_text(
            'SELECT CAST(fee_value AS VARCHAR) AS fee_raw, league, season '
            'FROM iceberg.bronze.fotmob_transfers_current\n'
        )
        assert [f for f in mod.audit_file(metric) if f['rule'] == 'R10'] == []

    def test_broadened_r1_catches_non_season_named_rollup_over_match_source(self, tmp_path):
        # Table stem lacks 'season' ('profile' grain) yet aggregates over a *_match_* table.
        rollup = tmp_path / 'fbref_player_career_profile.sql'
        rollup.write_text(
            """
            SELECT player_id, SUM(goals) AS total_goals, league, MAX(season) AS season
            FROM iceberg.bronze.fbref_player_match_stats
            GROUP BY player_id, league
            """
        )
        r1 = [f for f in mod.audit_file(rollup) if f['rule'] == 'R1']
        assert len(r1) == 1
        assert r1[0]['sev'] == 'ERROR'


class TestGoldAuditModeAndFullRepoGate:
    def test_audit_gold_xref_joins_flags_unsafe_xref_and_canonical_leak(self, tmp_path):
        bad_gold = tmp_path / 'fct_bad_example.sql'
        bad_gold.write_text(
            """
            SELECT
                s.match_id_canonical,
                xp.canonical_id AS player_id,
                s.league,
                s.season
            FROM iceberg.silver.sofascore_player_ratings s
            LEFT JOIN iceberg.silver.xref_player xp
              ON xp.source = 'sofascore'
             AND xp.source_id = s.player_id_raw
             AND xp.league = s.league
            """
        )
        results = mod.audit_gold_xref_joins(tmp_path)
        rules = {(f['rule'], f['sev']) for f in results['fct_bad_example']}
        assert ('R3', 'ERROR') in rules
        assert ('G1', 'ERROR') in rules

    def test_full_repo_silver_charter_check_gate_passes(self):
        cores = mod.load_core_schemas()
        for sql_file in mod.silver_sql_files():
            stem = sql_file.name.replace('.sql.j2', '').replace('.sql', '')
            findings = mod.audit_file(sql_file, cores)
            core_src = mod.core_source_for_table(stem)
            if core_src is not None and stem in mod.core_tables(cores, core_src):
                findings.extend(mod.audit_core_sql(sql_file, cores[core_src], stem))
            assert not mod.has_unsanctioned_error(stem, findings), (stem, findings)
        assert mod.main(['--check']) == 0


class TestRound1ReviewRegressions:
    """Regression suite covering Round 1 review findings (Important 1-3, Minor 1-5)."""

    # ---- Important 1: AST R3 false-negative tightening ----------------------

    @pytest.mark.parametrize(
        'cte_where',
        [
            'WHERE league IS NOT NULL AND season IS NOT NULL',
            "WHERE league IN ('ENG-Premier League', 'ESP-La Liga') AND season >= '2122'",
            "WHERE league = 'ENG-Premier League' OR league = 'ESP-La Liga'",
        ],
    )
    def test_cte_non_pinning_where_does_not_suppress_r3(self, tmp_path, cte_where):
        f = tmp_path / 'sofascore_player_profile.sql'
        f.write_text(
            f"""
            WITH xr AS (
                SELECT canonical_id, source_id, league, season
                FROM iceberg.silver.xref_player
                {cte_where}
            )
            SELECT p.player_id AS player_id_raw, xr.canonical_id AS player_id_canonical, p.league, p.season
            FROM iceberg.bronze.sofascore_player_profile p
            LEFT JOIN xr ON xr.source_id = p.player_id
            """
        )
        r3 = [x for x in mod.audit_file(f) if x['rule'] == 'R3']
        assert len(r3) == 1 and r3[0]['sev'] == 'ERROR'
        assert 'league' in r3[0]['detail'] and 'season' in r3[0]['detail']

    def test_cte_single_literal_conjunctive_equality_pins_dimension(self, tmp_path):
        f = tmp_path / 'sofascore_player_profile.sql'
        f.write_text(
            """
            WITH xr AS (
                SELECT canonical_id, source_id
                FROM iceberg.silver.xref_player
                WHERE source = 'sofascore'
                  AND league = 'ENG-Premier League'
                  AND season = '2425'
            )
            SELECT p.player_id AS player_id_raw, xr.canonical_id AS player_id_canonical, p.league, p.season
            FROM iceberg.bronze.sofascore_player_profile p
            LEFT JOIN xr ON xr.source_id = p.player_id
            """
        )
        assert [x for x in mod.audit_file(f) if x['rule'] == 'R3'] == []

    def test_unqualified_outer_where_on_fact_table_does_not_suppress_r3(self, tmp_path):
        f = tmp_path / 'sofascore_player_profile.sql'
        f.write_text(
            """
            SELECT p.player_id AS player_id_raw, xp.canonical_id AS player_id_canonical, p.league, p.season
            FROM iceberg.bronze.sofascore_player_profile p
            LEFT JOIN iceberg.silver.xref_player xp
              ON xp.source = 'sofascore'
             AND xp.source_id = p.player_id
            WHERE league IS NOT NULL
              AND season IS NOT NULL
            """
        )
        r3 = [x for x in mod.audit_file(f) if x['rule'] == 'R3']
        assert len(r3) == 1 and 'league' in r3[0]['detail'] and 'season' in r3[0]['detail']

    def test_nested_subquery_referencing_same_alias_does_not_suppress_r3(self, tmp_path):
        f = tmp_path / 'sofascore_player_profile.sql'
        f.write_text(
            """
            SELECT p.player_id AS player_id_raw, xp.canonical_id AS player_id_canonical, p.league, p.season
            FROM iceberg.bronze.sofascore_player_profile p
            LEFT JOIN iceberg.silver.xref_player xp
              ON xp.source = 'sofascore'
             AND xp.source_id = p.player_id
            WHERE p.player_id IN (
                SELECT xp.player_id
                FROM iceberg.bronze.sofascore_player_season_stats xp
                WHERE xp.league = 'ENG-Premier League' AND xp.season = '2425'
            )
            """
        )
        r3 = [x for x in mod.audit_file(f) if x['rule'] == 'R3']
        assert len(r3) == 1 and 'league' in r3[0]['detail'] and 'season' in r3[0]['detail']

    # ---- Important 2 & Minor 3: Regex fallback without sqlglot --------------

    def test_regex_fallback_cte_multiline_with_nested_parens_catches_r3(self, tmp_path, monkeypatch):
        monkeypatch.setattr(mod, '_try_sqlglot', lambda: (None, None))
        f = tmp_path / 'sofascore_team_profile.sql'
        f.write_text(
            """
            WITH xr AS (
                SELECT
                    COALESCE(canonical_id, 'unknown') AS canonical_id,
                    TRIM(source_id) AS source_id,
                    league,
                    season
                FROM iceberg.silver.xref_team
                WHERE source = 'sofascore'
            )
            SELECT t.team_id AS team_id_raw, xr.canonical_id AS team_id_canonical, t.league, t.season
            FROM iceberg.bronze.sofascore_league_table t
            LEFT JOIN xr
              ON xr.source_id = COALESCE(t.team, '')
             AND xr.league = t.league
            """
        )
        r3 = [x for x in mod.audit_file(f) if x['rule'] == 'R3']
        assert len(r3) == 1 and 'season' in r3[0]['detail']

    def test_regex_fallback_multi_xref_and_end_of_cte_boundary(self, tmp_path, monkeypatch):
        monkeypatch.setattr(mod, '_try_sqlglot', lambda: (None, None))
        # Direct xref join at end of CTE 1 missing `season`; CTE 2 / outer SELECT
        # mention `xp.season` / `league` / `season` after `)` — must NOT bleed across `)`.
        f = tmp_path / 'understat_player_match.sql'
        f.write_text(
            """
            WITH step1 AS (
                SELECT s.player_id, xp.canonical_id, s.team, s.league, s.season
                FROM iceberg.bronze.understat_player_match_stats s
                LEFT JOIN iceberg.silver.xref_player xp
                  ON xp.source = 'understat'
                 AND xp.source_id = CAST(s.player_id AS VARCHAR)
                 AND xp.league = s.league
            ),
            step2 AS (
                SELECT xp.player_id, xp.canonical_id, xt.canonical_id AS team_id, xp.league, xp.season
                FROM step1 xp
                LEFT JOIN iceberg.silver.xref_team xt
                  ON xt.source = 'understat'
                 AND xt.source_id = xp.team
                 AND xt.season = xp.season
            )
            SELECT player_id AS player_id_raw, canonical_id AS player_id_canonical,
                   team_id AS team_id_canonical, league, season
            FROM step2
            """
        )
        r3 = [x for x in mod.audit_file(f) if x['rule'] == 'R3']
        assert len(r3) == 2
        details = ' | '.join(x['detail'] for x in r3)
        assert 'xref_player' in details and 'xref_team' in details

    def test_regex_fallback_r9_with_nested_parens_in_partition_by(self, tmp_path, monkeypatch):
        sql = """
        SELECT team_id, league, season
        FROM (
            SELECT team_id, league, season,
                   ROW_NUMBER() OVER (
                       PARTITION BY league, season, COALESCE(team_id, team)
                       ORDER BY _ingested_at DESC
                   ) AS rn
            FROM iceberg.bronze.sofascore_league_table
        )
        WHERE rn = 1
        """
        f = tmp_path / 'sofascore_league_profile.sql'
        f.write_text(sql)
        # AST mode:
        assert len([x for x in mod.audit_file(f) if x['rule'] == 'R9']) == 1
        # Regex fallback mode:
        monkeypatch.setattr(mod, '_try_sqlglot', lambda: (None, None))
        r9 = [x for x in mod.audit_file(f) if x['rule'] == 'R9']
        assert len(r9) == 1 and r9[0]['sev'] == 'WARN'

    # ---- Important 3: `--gold --table <gold_table>` CLI routing -------------

    def test_gold_table_cli_flag_routes_cleanly(self, tmp_path, monkeypatch):
        gold_dir = tmp_path / 'gold_sql'
        gold_dir.mkdir()
        (gold_dir / 'dim_team.sql').write_text("SELECT 'arsenal' AS team_id\n", encoding='utf-8')
        (gold_dir / 'fct_broken_xref.sql').write_text(
            """
            SELECT s.player_id_raw AS player_id, s.league, s.season
            FROM iceberg.silver.sofascore_player_ratings s
            LEFT JOIN iceberg.silver.xref_player xp
              ON xp.source = 'sofascore'
             AND xp.source_id = s.player_id_raw
             AND xp.league = s.league
            """,
            encoding='utf-8',
        )
        monkeypatch.setattr(mod, 'GOLD_SQL_DIR', gold_dir)

        assert mod.main(['--gold', '--table', 'dim_team', '--check']) == 0
        assert mod.main(['--gold', '--table', 'gold.dim_team', '--check']) == 0
        assert mod.main(['--gold', '--table', 'fct_broken_xref', '--check']) == 1
        out_md = tmp_path / 'gold_fct_broken_xref.md'
        assert mod.main(['--gold', '--table', 'fct_broken_xref', '--output', str(out_md)]) == 0
        assert '`gold.fct_broken_xref`' in out_md.read_text(encoding='utf-8')

        with pytest.raises(SystemExit):
            mod.main(['--table', 'dim_team', '--check'])
        with pytest.raises(SystemExit):
            mod.main(['--gold', '--table', 'nonexistent_gold_table_xyz', '--check'])

    # ---- Minor 1, 2, 4, 5 regressions ---------------------------------------

    def test_audit_core_sql_reports_order_error_even_when_undeclared_warn_present(self, tmp_path):
        # Minor 1: extra undeclared column (WARN) must NOT suppress out-of-order S4 ERROR.
        core = {
            'context_columns': [],
            'lineage_columns': [],
            'tables': {
                'clubelo_mini': {
                    'scope': 'global',
                    'columns': [
                        {'name': 'club_key', 'type': 'VARCHAR'},
                        {'name': 'name', 'type': 'VARCHAR'},
                    ],
                },
            },
        }
        f = tmp_path / 'clubelo_mini.sql'
        f.write_text('SELECT name, club_key, extra_col FROM iceberg.bronze.clubelo_rank_snapshot\n')
        findings = mod.audit_core_sql(f, core, 'clubelo_mini')
        sevs = [(x['rule'], x['sev']) for x in findings]
        assert ('S4', 'WARN') in sevs
        assert ('S4', 'ERROR') in sevs

    def test_inline_subquery_qualified_star_xref_join_audited(self, tmp_path):
        # Minor 2: `SELECT x.*` inside an inline subquery relation.
        bad = tmp_path / 'sofascore_team_profile.sql'
        bad.write_text(
            """
            SELECT t.team_id AS team_id_raw, sub.canonical_id AS team_id_canonical, t.league, t.season
            FROM iceberg.bronze.sofascore_league_table t
            LEFT JOIN (
                SELECT x.* FROM iceberg.silver.xref_team x WHERE x.source = 'sofascore'
            ) sub
              ON sub.source_id = t.team
             AND sub.league = t.league
            """
        )
        assert len([x for x in mod.audit_file(bad) if x['rule'] == 'R3']) == 1

        good = tmp_path / 'sofascore_team_history.sql'
        good.write_text(bad.read_text() + ' AND sub.season = t.season\n')
        assert [x for x in mod.audit_file(good) if x['rule'] == 'R3'] == []

    @pytest.mark.parametrize(
        'match_src',
        [
            'iceberg.bronze.fotmob_matches_current',
            'iceberg.silver.understat_shots',
            'iceberg.silver.fbref_match_lineups',
            'iceberg.silver.whoscored_events_spadl',
        ],
    )
    def test_r1_detects_rollup_over_matches_shots_lineups_and_spadl(self, tmp_path, match_src):
        # Minor 4: `_MATCH_GRAIN_NAME` / `_MATCH_GRAIN_SRC` aligned with `grain_of()`.
        f = tmp_path / 'sofascore_player_career_profile.sql'
        f.write_text(
            f"""
            SELECT player_id, COUNT(*) AS cnt, league, MAX(season) AS season
            FROM {match_src}
            GROUP BY player_id, league
            """
        )
        r1 = [x for x in mod.audit_file(f) if x['rule'] == 'R1']
        assert len(r1) == 1 and r1[0]['sev'] == 'ERROR'

    def test_extract_select_columns_resolves_values_table_alias_columns(self):
        # Minor 5: `SELECT * FROM (VALUES ...) AS t(c1, c2, ...)` resolves alias column list.
        sql = "SELECT * FROM (VALUES ('ENG', 'Premier League', 1)) AS t(league, competition_name, tier)"
        assert mod.extract_select_columns(sql) == ['league', 'competition_name', 'tier']
