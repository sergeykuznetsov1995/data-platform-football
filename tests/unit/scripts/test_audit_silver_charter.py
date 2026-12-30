"""
Unit tests for scripts/audit_silver_charter.py — Layer B rule S2 (season type).

Strategy
--------
``audit_silver_charter`` is a top-level script (not a package), so we load it
via ``importlib.util`` from its absolute path. ``audit_schema(cur, table)`` is
pure given a cursor whose ``DESCRIBE`` result we fake — no Trino, no network.

What we cover
-------------
S2 sanctioned year-start allowlist (#373):
- a year-start table (e.g. fbref_player_match_stats) with bigint ``season``
  yields a **WARN**, not an ERROR.
- a non-allowlisted table with bigint ``season`` still yields an **ERROR**.
- a table with proper varchar ``season`` yields no S2 finding.

Charter §8 core schemas:
- FotMob (#2016): context columns replace league/season (S1), declared columns
  and types are checked (S4), R7 blocks undeclared SQL files.
- ClubElo (#2041): the real seasonless/leagueless schema — global tables, no
  league/season, source ids (game_id, segment_id) without S3.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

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

    def test_error_on_sanctioned_table_does_not_trip_gate(self, monkeypatch):
        # whoscored_player_season_aggregate was retired in #2854; verify the
        # gate still respects any active SANCTIONED registry entry.
        assert 'whoscored_player_season_aggregate' not in mod.SANCTIONED
        monkeypatch.setitem(
            mod.SANCTIONED,
            'hypothetical_sanctioned_table',
            ('EXCEPTION', 'test registry entry'),
        )
        findings = [{'rule': 'R1', 'sev': 'ERROR', 'detail': 'season-grain rollup'}]
        assert mod.has_unsanctioned_error('hypothetical_sanctioned_table', findings) is False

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
        # The FotMob rules must not weaken the charter for any non-core source.
        found = _schema('understat_shots', [('shot_id', 'bigint'),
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
        f = tmp_path / 'understat_standings.sql'
        f.write_text('SELECT 1 AS x FROM iceberg.bronze.understat_standings\n')
        assert [f_['rule'] for f_ in mod.audit_file(f, _CORES)] == ['R5']

    def test_registered_core_schema_sources(self):
        # #2016 FotMob, #2041 ClubElo, #2703 ESPN, #2713 FBref, #2827 SofaScore,
        # #2848 Transfermarkt, #2854 WhoScored.
        assert set(mod.CORE_SCHEMAS) == {
            'fotmob', 'clubelo', 'espn', 'fbref', 'sofascore', 'transfermarkt', 'whoscored',
        }
        loaded = mod.load_core_schemas()
        for src in ('fotmob', 'clubelo', 'espn', 'fbref', 'sofascore', 'transfermarkt', 'whoscored'):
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
        f = tmp_path / 'understat_clubs.sql'
        f.write_text('SELECT 1 AS x FROM iceberg.bronze.understat_clubs\n')
        assert [f_['rule'] for f_ in mod.audit_file(f, {'clubelo': _CLUBELO_CORE})] == ['R5']


# ---- Charter §8: FBref core schema (#2713) ----------------------------------

_FBREF_CORE = mod.load_core_schemas()['fbref']


def _fbref_cols(table, drop=(), extra=()):
    """A clean DESCRIBE of a declared FBref Silver table: declared + lineage + runner columns."""
    cols = [(c['name'], c['type'].lower()) for c in _FBREF_CORE['tables'][table]['columns']]
    cols += [(c['name'], c['type'].lower()) for c in _FBREF_CORE['lineage_columns']]
    cols.append(('_silver_created_at', 'timestamp(6)'))
    return [c for c in cols if c[0] not in drop] + list(extra)


class TestFbrefCoreSchema:
    """Layer B against the real FBref schema: 19 tables, context/global + S4 types."""

    def _schema(self, table, cols):
        return mod.audit_schema(_FakeCursor(cols), table, {'fbref': _FBREF_CORE})

    def test_all_19_declared_tables_clean(self):
        assert len(_FBREF_CORE['tables']) == 19
        for table in _FBREF_CORE['tables']:
            assert self._schema(table, _fbref_cols(table)) == [], table

    def test_source_ids_do_not_trip_s3(self):
        # §8: source ids (match_id, team_id, player_id, squad_id) skip S3 bare-*_id warn.
        assert self._schema('fbref_matches', _fbref_cols('fbref_matches')) == []
        assert self._schema('fbref_squad_rosters', _fbref_cols('fbref_squad_rosters')) == []

    def test_missing_context_or_silver_created_at_is_error(self):
        cols = _fbref_cols('fbref_matches', drop=('source_competition_id',))
        found = self._schema('fbref_matches', cols)
        assert ('S1', 'ERROR') in {(f['rule'], f['sev']) for f in found}

        cols_global = _fbref_cols('fbref_squad_rosters', drop=('_silver_created_at',))
        found_global = self._schema('fbref_squad_rosters', cols_global)
        assert [(f['rule'], f['sev']) for f in found_global] == [('S1', 'ERROR')]

    def test_type_drift_is_error(self):
        cols = [(n, 'bigint' if n == 'home_goals' else t) for n, t in _fbref_cols('fbref_matches')]
        found = self._schema('fbref_matches', cols)
        assert [(f['rule'], f['sev']) for f in found if f['rule'] == 'S4'] == [('S4', 'ERROR')]

    def test_undeclared_column_is_warn(self):
        cols = _fbref_cols('fbref_standings', extra=[('extra_col', 'varchar')])
        found = self._schema('fbref_standings', cols)
        assert [(f['rule'], f['sev']) for f in found] == [('S4', 'WARN')]

    def test_undeclared_fbref_table_falls_back_to_standard_rules(self):
        cols = [('match_id', 'varchar'), ('_silver_created_at', 'timestamp(6)')]
        rules = {(f['rule'], f['sev']) for f in self._schema('fbref_extra', cols)}
        assert ('S1', 'ERROR') in rules and ('S3', 'WARN') in rules


class TestFbrefCoreLayerA:
    def _audit(self, tmp_path, stem):
        f = tmp_path / f'{stem}.sql.j2'
        f.write_text('SELECT match_id FROM iceberg.bronze.fbref_match_team_stats\n')
        return mod.audit_file(f, {'fbref': _FBREF_CORE})

    def test_all_19_declared_stems_pass_cleanly(self, tmp_path):
        for stem in _FBREF_CORE['tables']:
            assert self._audit(tmp_path, stem) == [], stem

    def test_undeclared_fbref_file_is_unsanctioned_error(self, tmp_path):
        found = self._audit(tmp_path, 'fbref_extra')
        assert [f['rule'] for f in found if f['sev'] == 'ERROR'] == ['R7']
        assert mod.has_unsanctioned_error('fbref_extra', found)


# ---- Charter §8: ESPN core schema (#2703) -----------------------------------

_ESPN_CORE = mod.load_core_schemas()['espn']


def _espn_cols(table, drop=(), extra=()):
    """A clean DESCRIBE of a declared ESPN table: declared + raw_json + lineage + runner."""
    spec = _ESPN_CORE['tables'][table]
    cols = [(c['name'], c['type'].lower()) for c in spec['columns']]
    cols += [(r['name'], r.get('type', 'VARCHAR').lower()) for r in spec.get('raw_json', [])]
    cols += [(c['name'], c['type'].lower()) for c in _ESPN_CORE['lineage_columns']]
    cols.append(('_silver_created_at', 'timestamp(6)'))
    return [c for c in cols if c[0] not in drop] + list(extra)


class TestEspnCoreSchema:
    """Layer B against the real 7-table ESPN schema: context (competition_slug, season_year)."""

    def _schema(self, table, cols):
        return mod.audit_schema(_FakeCursor(cols), table, {'espn': _ESPN_CORE})

    def test_all_7_declared_tables_clean_without_league_season(self):
        assert len(_ESPN_CORE['tables']) == 7
        for table in _ESPN_CORE['tables']:
            assert self._schema(table, _espn_cols(table)) == [], table

    def test_no_legacy_espn_sanctioned_exceptions(self):
        assert not any(t.startswith('espn_') for t in mod.SANCTIONED)

    def test_missing_context_column_is_error(self):
        cols = _espn_cols('espn_matches', drop=('season_year',))
        rules = {(f['rule'], f['sev']) for f in self._schema('espn_matches', cols)}
        assert ('S1', 'ERROR') in rules and ('S4', 'ERROR') in rules

    def test_type_drift_is_error(self):
        cols = [(n, 'double' if n == 'total_shots' else t) for n, t in _espn_cols('espn_match_teams')]
        found = self._schema('espn_match_teams', cols)
        assert [(f['rule'], f['sev']) for f in found if f['rule'] == 'S4'] == [('S4', 'ERROR')]

    def test_undeclared_column_is_warn(self):
        cols = _espn_cols('espn_match_plays', extra=[('extra_col', 'varchar')])
        found = self._schema('espn_match_plays', cols)
        assert [(f['rule'], f['sev']) for f in found] == [('S4', 'WARN')]


class TestEspnCoreLayerA:
    def _audit(self, tmp_path, stem):
        f = tmp_path / f'{stem}.sql'
        f.write_text('SELECT event_id FROM iceberg.bronze.espn_match\n')
        return mod.audit_file(f, {'espn': _ESPN_CORE})

    def test_all_7_declared_stems_pass_cleanly(self, tmp_path):
        for stem in _ESPN_CORE['tables']:
            assert self._audit(tmp_path, stem) == [], stem

    def test_undeclared_espn_file_is_unsanctioned_error(self, tmp_path):
        for bad in ('espn_lineup', 'espn_matchsheet', 'espn_extra'):
            found = self._audit(tmp_path, bad)
            assert [f['rule'] for f in found if f['sev'] == 'ERROR'] == ['R7'], bad
            assert mod.has_unsanctioned_error(bad, found), bad


# ---- Charter §8: WhoScored core schema (#2854) ------------------------------

_WHOSCORED_CORE = mod.load_core_schemas()['whoscored']


def _whoscored_cols(table, drop=(), extra=()):
    """A clean DESCRIBE of a declared WhoScored Silver table."""
    spec = _WHOSCORED_CORE['tables'][table]
    cols = [(c['name'], c['type'].lower()) for c in spec['columns']]
    cols += [(r['name'], r.get('type', 'VARCHAR').lower()) for r in spec.get('raw_json', [])]
    cols += [(c['name'], c['type'].lower()) for c in _WHOSCORED_CORE['lineage_columns']]
    cols.append(('_silver_created_at', 'timestamp(6)'))
    return [c for c in cols if c[0] not in drop] + list(extra)


class TestWhoscoredCoreSchema:
    """Layer B against the real 22-table WhoScored schema (#2854)."""

    def _schema(self, table, cols):
        return mod.audit_schema(_FakeCursor(cols), table, {'whoscored': _WHOSCORED_CORE})

    def test_all_22_declared_tables_clean(self):
        assert len(_WHOSCORED_CORE['tables']) == 22
        for table in _WHOSCORED_CORE['tables']:
            assert self._schema(table, _whoscored_cols(table)) == [], table

    def test_global_tables_need_no_league_season(self):
        assert self._schema('whoscored_competitions', _whoscored_cols('whoscored_competitions')) == []
        assert self._schema('whoscored_player_profiles', _whoscored_cols('whoscored_player_profiles')) == []

    def test_missing_context_or_silver_created_at_is_error(self):
        cols = _whoscored_cols('whoscored_matches', drop=('season',))
        rules = {(f['rule'], f['sev']) for f in self._schema('whoscored_matches', cols)}
        assert ('S1', 'ERROR') in rules and ('S4', 'ERROR') in rules

        cols_ts = _whoscored_cols('whoscored_stage_standings', drop=('_silver_created_at',))
        assert [(f['rule'], f['sev']) for f in self._schema('whoscored_stage_standings', cols_ts)] == [
            ('S1', 'ERROR')
        ]

    def test_type_drift_is_error(self):
        cols = [(n, 'varchar' if n == 'game_id' else t) for n, t in _whoscored_cols('whoscored_matches')]
        found = self._schema('whoscored_matches', cols)
        assert [(f['rule'], f['sev']) for f in found if f['rule'] == 'S4'] == [('S4', 'ERROR')]

    def test_undeclared_column_is_warn(self):
        cols = _whoscored_cols('whoscored_stages', extra=[('extra_col', 'varchar')])
        found = self._schema('whoscored_stages', cols)
        assert [(f['rule'], f['sev']) for f in found] == [('S4', 'WARN')]

    def test_undeclared_whoscored_table_falls_back_to_standard_rules(self):
        cols = [('game_id', 'bigint'), ('_silver_created_at', 'timestamp(6)')]
        rules = {(f['rule'], f['sev']) for f in self._schema('whoscored_extra', cols)}
        assert ('S1', 'ERROR') in rules and ('S3', 'WARN') in rules


class TestWhoscoredCoreLayerA:
    def _audit(self, tmp_path, stem):
        f = tmp_path / f'{stem}.sql.j2'
        f.write_text('SELECT game_id FROM iceberg.bronze.whoscored_events_current\n')
        return mod.audit_file(f, {'whoscored': _WHOSCORED_CORE})

    def test_all_22_declared_stems_pass_cleanly(self, tmp_path):
        for stem in _WHOSCORED_CORE['tables']:
            assert self._audit(tmp_path, stem) == [], stem

    def test_retired_and_undeclared_whoscored_files_fail_r7(self, tmp_path):
        for bad in (
            'whoscored_events_spadl',
            'whoscored_lineup',
            'whoscored_player_match_aggregate',
            'whoscored_player_season_aggregate',
            'whoscored_player_unavailable',
            'whoscored_team_match',
            'whoscored_extra',
        ):
            found = self._audit(tmp_path, bad)
            assert [f['rule'] for f in found if f['sev'] == 'ERROR'] == ['R7'], bad
            assert mod.has_unsanctioned_error(bad, found), bad

    def test_filter_sql_files_by_source(self, tmp_path):
        files = [
            tmp_path / 'espn_matches.sql',
            tmp_path / 'espn_match_plays.sql',
            tmp_path / 'fotmob_matches.sql.j2',
            tmp_path / 'xref_match.sql',
        ]
        espn_only = mod.filter_sql_files(files, source='espn')
        assert [f.name for f in espn_only] == ['espn_matches.sql', 'espn_match_plays.sql']
        assert mod.filter_sql_files([tmp_path / 'fotmob_matches.sql.j2'], source='espn') == []

    def test_r3_flags_retired_xref_reference(self, tmp_path):
        sql_file = tmp_path / 'understat_example_match.sql'
        sql_file.write_text(
            'SELECT * FROM iceberg.bronze.understat_shots s '
            'JOIN iceberg.silver.xref_team x '
            'ON x.league = s.league AND x.season = s.season',
            encoding='utf-8',
        )
        findings = mod.audit_file(sql_file)
        assert any(f['rule'] == 'R3' and f['sev'] == 'ERROR' for f in findings)


# ---- Charter §8: SofaScore core schema (#2827) ------------------------------

_SOFASCORE_CORE = mod.load_core_schemas()['sofascore']


def _sofascore_cols(table, drop=(), extra=()):
    """A clean DESCRIBE of a declared SofaScore Silver table."""
    spec = _SOFASCORE_CORE['tables'][table]
    cols = [(c['name'], c['type'].lower()) for c in spec['columns']]
    cols += [(r['name'], r.get('type', 'VARCHAR').lower()) for r in spec.get('raw_json', [])]
    cols += [(c['name'], c['type'].lower()) for c in _SOFASCORE_CORE['lineage_columns']]
    cols.append(('_silver_created_at', 'timestamp(6)'))
    return [c for c in cols if c[0] not in drop] + list(extra)


class TestSofascoreCoreSchema:
    """Layer B against the real 18-table SofaScore schema (#2827)."""

    def _schema(self, table, cols):
        return mod.audit_schema(_FakeCursor(cols), table, {'sofascore': _SOFASCORE_CORE})

    def test_all_18_declared_tables_clean(self):
        assert len(_SOFASCORE_CORE['tables']) == 18
        for table in _SOFASCORE_CORE['tables']:
            assert self._schema(table, _sofascore_cols(table)) == [], table

    def test_source_ids_do_not_trip_s3(self):
        assert self._schema('sofascore_matches', _sofascore_cols('sofascore_matches')) == []
        assert self._schema('sofascore_referee_profiles', _sofascore_cols('sofascore_referee_profiles')) == []

    def test_missing_context_or_silver_created_at_is_error(self):
        cols = _sofascore_cols('sofascore_matches', drop=('source_season_id',))
        rules = {(f['rule'], f['sev']) for f in self._schema('sofascore_matches', cols)}
        assert ('S1', 'ERROR') in rules and ('S4', 'ERROR') in rules

        cols_ts = _sofascore_cols('sofascore_standings', drop=('_silver_created_at',))
        assert [(f['rule'], f['sev']) for f in self._schema('sofascore_standings', cols_ts)] == [
            ('S1', 'ERROR')
        ]

    def test_type_drift_is_error(self):
        cols = [(n, 'varchar' if n == 'match_id' else t) for n, t in _sofascore_cols('sofascore_matches')]
        found = self._schema('sofascore_matches', cols)
        assert [(f['rule'], f['sev']) for f in found if f['rule'] == 'S4'] == [('S4', 'ERROR')]

    def test_undeclared_column_is_warn(self):
        cols = _sofascore_cols('sofascore_rounds', extra=[('extra_col', 'varchar')])
        found = self._schema('sofascore_rounds', cols)
        assert [(f['rule'], f['sev']) for f in found] == [('S4', 'WARN')]

    def test_undeclared_sofascore_table_falls_back_to_standard_rules(self):
        cols = [('match_id', 'bigint'), ('_silver_created_at', 'timestamp(6)')]
        rules = {(f['rule'], f['sev']) for f in self._schema('sofascore_extra', cols)}
        assert ('S1', 'ERROR') in rules and ('S3', 'WARN') in rules


class TestSofascoreCoreLayerA:
    def _audit(self, tmp_path, stem):
        f = tmp_path / f'{stem}.sql.j2'
        f.write_text('SELECT match_id FROM iceberg.bronze.sofascore_events\n')
        return mod.audit_file(f, {'sofascore': _SOFASCORE_CORE})

    def test_all_18_declared_stems_pass_cleanly(self, tmp_path):
        for stem in _SOFASCORE_CORE['tables']:
            assert self._audit(tmp_path, stem) == [], stem

    def test_retired_and_undeclared_sofascore_files_fail_r7(self, tmp_path):
        for bad in (
            'sofascore_league_table',
            'sofascore_player_match_aggregate',
            'sofascore_player_profile',
            'sofascore_player_ratings',
            'sofascore_player_season_aggregate',
            'sofascore_shots',
            'sofascore_team_match',
            'sofascore_venue',
            'sofascore_extra',
        ):
            found = self._audit(tmp_path, bad)
            assert [f['rule'] for f in found if f['sev'] == 'ERROR'] == ['R7'], bad
            assert mod.has_unsanctioned_error(bad, found), bad


# ---- Charter §8: Transfermarkt core schema (#2848) --------------------------

_TRANSFERMARKT_CORE = mod.load_core_schemas()['transfermarkt']


def _transfermarkt_cols(table, drop=(), extra=()):
    """A clean DESCRIBE of a declared Transfermarkt Silver table."""
    spec = _TRANSFERMARKT_CORE['tables'][table]
    cols = [(c['name'], c['type'].lower()) for c in spec['columns']]
    cols += [(r['name'], r.get('type', 'VARCHAR').lower()) for r in spec.get('raw_json', [])]
    cols += [(c['name'], c['type'].lower()) for c in _TRANSFERMARKT_CORE['lineage_columns']]
    cols.append(('_silver_created_at', 'timestamp(6)'))
    return [c for c in cols if c[0] not in drop] + list(extra)


class TestTransfermarktCoreSchema:
    """Layer B against the real 16-table Transfermarkt schema (#2848)."""

    def _schema(self, table, cols):
        return mod.audit_schema(_FakeCursor(cols), table, {'transfermarkt': _TRANSFERMARKT_CORE})

    def test_all_16_declared_tables_clean(self):
        assert len(_TRANSFERMARKT_CORE['tables']) == 16
        for table in _TRANSFERMARKT_CORE['tables']:
            assert self._schema(table, _transfermarkt_cols(table)) == [], table

    def test_source_ids_do_not_trip_s3(self):
        assert self._schema('transfermarkt_players', _transfermarkt_cols('transfermarkt_players')) == []
        assert self._schema('transfermarkt_clubs', _transfermarkt_cols('transfermarkt_clubs')) == []

    def test_missing_silver_created_at_is_error(self):
        cols = _transfermarkt_cols('transfermarkt_competitions', drop=('_silver_created_at',))
        assert [(f['rule'], f['sev']) for f in self._schema('transfermarkt_competitions', cols)] == [
            ('S1', 'ERROR')
        ]

    def test_transfer_id_type_drift_is_error(self):
        cols = [
            (n, 'bigint' if n == 'transfer_id' else t)
            for n, t in _transfermarkt_cols('transfermarkt_transfer_events')
        ]
        found = self._schema('transfermarkt_transfer_events', cols)
        assert [(f['rule'], f['sev']) for f in found if f['rule'] == 'S4'] == [('S4', 'ERROR')]

    def test_undeclared_column_is_warn(self):
        cols = _transfermarkt_cols('transfermarkt_coach_stints', extra=[('extra_col', 'varchar')])
        found = self._schema('transfermarkt_coach_stints', cols)
        assert [(f['rule'], f['sev']) for f in found] == [('S4', 'WARN')]

    def test_undeclared_transfermarkt_table_falls_back_to_standard_rules(self):
        cols = [('player_id', 'bigint'), ('_silver_created_at', 'timestamp(6)')]
        rules = {(f['rule'], f['sev']) for f in self._schema('transfermarkt_extra', cols)}
        assert ('S1', 'ERROR') in rules and ('S3', 'WARN') in rules


class TestTransfermarktCoreLayerA:
    def _audit(self, tmp_path, stem):
        f = tmp_path / f'{stem}.sql'
        f.write_text('SELECT player_id FROM iceberg.bronze.transfermarkt_squad_memberships\n')
        return mod.audit_file(f, {'transfermarkt': _TRANSFERMARKT_CORE})

    def test_all_16_declared_stems_pass_cleanly(self, tmp_path):
        for stem in _TRANSFERMARKT_CORE['tables']:
            assert self._audit(tmp_path, stem) == [], stem

    def test_retired_and_undeclared_transfermarkt_files_fail_r7(self, tmp_path):
        for bad in (
            'transfermarkt_coaches',
            'transfermarkt_coach_profiles_v2',
            'transfermarkt_coach_stints_v2',
            'transfermarkt_competition_editions_v2',
            'transfermarkt_competitions_v2',
            'transfermarkt_market_value_history',
            'transfermarkt_market_value_points_v2',
            'transfermarkt_player_attribute_observations_v2',
            'transfermarkt_player_attributes_v2',
            'transfermarkt_player_contract_observations_v2',
            'transfermarkt_player_team_season_assignment_v2',
            'transfermarkt_player_xref_global_v2',
            'transfermarkt_squad_memberships_v2',
            'transfermarkt_transfer_events_v2',
            'transfermarkt_transfers',
            'transfermarkt_extra',
        ):
            found = self._audit(tmp_path, bad)
            assert [f['rule'] for f in found if f['sev'] == 'ERROR'] == ['R7'], bad
            assert mod.has_unsanctioned_error(bad, found), bad


# ---- Charter §8: WhoScored core schema (#2854) ------------------------------

_WHOSCORED_CORE = mod.load_core_schemas()['whoscored']


def _whoscored_cols(table, drop=(), extra=()):
    """A clean DESCRIBE of a declared WhoScored Silver table."""
    spec = _WHOSCORED_CORE['tables'][table]
    cols = [(c['name'], c['type'].lower()) for c in spec['columns']]
    cols += [(r['name'], r.get('type', 'VARCHAR').lower()) for r in spec.get('raw_json', [])]
    cols += [(c['name'], c['type'].lower()) for c in _WHOSCORED_CORE['lineage_columns']]
    cols.append(('_silver_created_at', 'timestamp(6)'))
    return [c for c in cols if c[0] not in drop] + list(extra)


class TestWhoscoredCoreSchema:
    """Layer B against the real 22-table WhoScored schema (#2854)."""

    def _schema(self, table, cols):
        return mod.audit_schema(_FakeCursor(cols), table, {'whoscored': _WHOSCORED_CORE})

    def test_all_22_declared_tables_clean(self):
        assert len(_WHOSCORED_CORE['tables']) == 22
        for table in _WHOSCORED_CORE['tables']:
            assert self._schema(table, _whoscored_cols(table)) == [], table

    def test_global_tables_need_no_league_season(self):
        assert self._schema('whoscored_competitions', _whoscored_cols('whoscored_competitions')) == []
        assert self._schema('whoscored_player_profiles', _whoscored_cols('whoscored_player_profiles')) == []

    def test_missing_context_or_silver_created_at_is_error(self):
        cols = _whoscored_cols('whoscored_matches', drop=('season',))
        rules = {(f['rule'], f['sev']) for f in self._schema('whoscored_matches', cols)}
        assert ('S1', 'ERROR') in rules and ('S4', 'ERROR') in rules

        cols_ts = _whoscored_cols('whoscored_stage_standings', drop=('_silver_created_at',))
        assert [(f['rule'], f['sev']) for f in self._schema('whoscored_stage_standings', cols_ts)] == [
            ('S1', 'ERROR')
        ]

    def test_type_drift_is_error(self):
        cols = [(n, 'varchar' if n == 'game_id' else t) for n, t in _whoscored_cols('whoscored_matches')]
        found = self._schema('whoscored_matches', cols)
        assert [(f['rule'], f['sev']) for f in found if f['rule'] == 'S4'] == [('S4', 'ERROR')]

    def test_undeclared_column_is_warn(self):
        cols = _whoscored_cols('whoscored_stages', extra=[('extra_col', 'varchar')])
        found = self._schema('whoscored_stages', cols)
        assert [(f['rule'], f['sev']) for f in found] == [('S4', 'WARN')]

    def test_undeclared_whoscored_table_falls_back_to_standard_rules(self):
        cols = [('game_id', 'bigint'), ('_silver_created_at', 'timestamp(6)')]
        rules = {(f['rule'], f['sev']) for f in self._schema('whoscored_extra', cols)}
        assert ('S1', 'ERROR') in rules and ('S3', 'WARN') in rules


class TestWhoscoredCoreLayerA:
    def _audit(self, tmp_path, stem):
        f = tmp_path / f'{stem}.sql.j2'
        f.write_text('SELECT game_id FROM iceberg.bronze.whoscored_events_current\n')
        return mod.audit_file(f, {'whoscored': _WHOSCORED_CORE})

    def test_all_22_declared_stems_pass_cleanly(self, tmp_path):
        for stem in _WHOSCORED_CORE['tables']:
            assert self._audit(tmp_path, stem) == [], stem

    def test_retired_and_undeclared_whoscored_files_fail_r7(self, tmp_path):
        for bad in (
            'whoscored_events_spadl',
            'whoscored_lineup',
            'whoscored_player_match_aggregate',
            'whoscored_player_season_aggregate',
            'whoscored_player_unavailable',
            'whoscored_team_match',
            'whoscored_extra',
        ):
            found = self._audit(tmp_path, bad)
            assert [f['rule'] for f in found if f['sev'] == 'ERROR'] == ['R7'], bad
            assert mod.has_unsanctioned_error(bad, found), bad
