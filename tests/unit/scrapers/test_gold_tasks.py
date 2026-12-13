"""
Unit tests for Gold Transformation Tasks (dags/utils/gold_tasks.py).

Covers:
  * run_gold_transform fallback / require_silver graceful-degrade flow.
  * validate_gold_quality module imports cleanly without a live Trino.
"""

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

# dags/utils/__init__.py uses "from utils.config import ..." which only works
# inside the container where dags/ is on PYTHONPATH. Add it here for host tests.
_dags_dir = str(Path(__file__).resolve().parents[3] / 'dags')
if _dags_dir not in sys.path:
    sys.path.insert(0, _dags_dir)


def _import_gold_tasks():
    import utils.gold_tasks as mod
    return mod


class TestModuleImports:
    """gold_tasks must import without a live Trino."""

    def test_validate_gold_quality_importable(self):
        """validate_gold_quality is callable + the symbol exists. Don't run
        it (needs Trino) — just assert no ImportError on the module."""
        mod = _import_gold_tasks()
        assert callable(mod.validate_gold_quality)
        assert callable(mod.run_gold_transform)


class TestRunGoldTransformFallback:
    """fallback_sql_file + require_silver: graceful degrade when an optional
    Silver dependency (e.g. whoscored_player_unavailable) is missing."""

    def test_no_fallback_when_all_silver_present(self, tmp_path):
        mod = _import_gold_tasks()
        sql_file = tmp_path / "main.sql"
        sql_file.write_text("SELECT 1 AS x")
        fb_file = tmp_path / "fb.sql"
        fb_file.write_text("SELECT 2 AS x")

        with patch.object(mod, 'check_bronze_table_exists', return_value=True) as mock_exists, \
             patch.object(mod, 'run_silver_transform',
                          return_value={'status': 'success', 'rows': 10}) as mock_run:
            result = mod.run_gold_transform(
                sql_file=str(sql_file),
                table_name='fct_player_unavailable',
                fallback_sql_file=str(fb_file),
                require_silver=['whoscored_player_unavailable'],
            )

        # All required tables present → main sql_file used, no fallback flag
        assert 'fallback' not in result
        mock_run.assert_called_once()
        assert mock_run.call_args.kwargs['sql_file'] == str(sql_file)
        assert mock_run.call_args.kwargs['schema'] == 'gold'
        mock_exists.assert_called_once_with(
            table_name='whoscored_player_unavailable', schema='silver',
        )

    def test_fallback_used_when_silver_missing(self, tmp_path):
        mod = _import_gold_tasks()
        sql_file = tmp_path / "main.sql"
        sql_file.write_text("SELECT 1 AS x")
        fb_file = tmp_path / "fb.sql"
        fb_file.write_text("SELECT NULL AS x")

        # check_bronze_table_exists returns False → fallback path
        with patch.object(mod, 'check_bronze_table_exists', return_value=False), \
             patch.object(mod, 'run_silver_transform',
                          return_value={'status': 'success', 'rows': 0}) as mock_run:
            result = mod.run_gold_transform(
                sql_file=str(sql_file),
                table_name='fct_player_unavailable',
                fallback_sql_file=str(fb_file),
                require_silver=['whoscored_player_unavailable'],
            )

        # Fallback fired → result carries fallback=True + reason
        assert result.get('fallback') is True
        assert 'whoscored_player_unavailable' in result.get('fallback_reason', '')
        # run_silver_transform was called with the FALLBACK SQL, schema=gold
        mock_run.assert_called_once()
        assert mock_run.call_args.kwargs['sql_file'] == str(fb_file)
        assert mock_run.call_args.kwargs['schema'] == 'gold'

    def test_no_check_when_fallback_args_omitted(self, tmp_path):
        """fallback_sql_file=None → backward-compat path: no Silver check."""
        mod = _import_gold_tasks()
        sql_file = tmp_path / "main.sql"
        sql_file.write_text("SELECT 1 AS x")

        with patch.object(mod, 'check_bronze_table_exists') as mock_exists, \
             patch.object(mod, 'run_silver_transform',
                          return_value={'status': 'success', 'rows': 5}) as mock_run:
            result = mod.run_gold_transform(
                sql_file=str(sql_file),
                table_name='dim_team',
            )

        # Existence check must NOT be called when fallback isn't configured
        mock_exists.assert_not_called()
        assert 'fallback' not in result
        mock_run.assert_called_once()
        assert mock_run.call_args.kwargs['schema'] == 'gold'

    def test_add_timestamp_propagated_to_silver_transform(self, tmp_path):
        """add_timestamp must be forwarded — callers re-selecting a table
        that already carries _silver_created_at pass False."""
        mod = _import_gold_tasks()
        sql_file = tmp_path / "main.sql"
        sql_file.write_text("SELECT m.* FROM iceberg.silver.some_table m")

        with patch.object(mod, 'run_silver_transform',
                          return_value={'status': 'success', 'rows': 1}) as mock_run:
            mod.run_gold_transform(
                sql_file=str(sql_file),
                table_name='some_table_copy',
                add_timestamp=False,
            )

        assert mock_run.call_args.kwargs['add_timestamp'] is False

    def test_fallback_refuses_to_wipe_populated_gold_table(self, tmp_path):
        mod = _import_gold_tasks()
        import utils.silver_tasks as st

        sql_file = tmp_path / "main.sql"
        sql_file.write_text("SELECT 1 AS x")
        fb_file = tmp_path / "fct_player_unavailable_empty.sql"
        fb_file.write_text("SELECT NULL AS x WHERE FALSE")

        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_conn.cursor.return_value = mock_cur
        # check_bronze_table_exists(silver) -> [], then inside run_silver_transform:
        # CREATE SCHEMA -> [], SHOW TABLES(gold) -> [['fct_player_unavailable']], COUNT(*) -> [[125]]
        mock_cur.fetchall.side_effect = [
            [],
            [],
            [['fct_player_unavailable']],
            [[125]],
        ]

        with patch.object(st, '_get_trino_connection', return_value=mock_conn):
            with pytest.raises(RuntimeError, match="Refusing empty fallback overwrite"):
                mod.run_gold_transform(
                    sql_file=str(sql_file),
                    table_name='fct_player_unavailable',
                    fallback_sql_file=str(fb_file),
                    require_silver=['whoscored_player_unavailable'],
                )

    def test_j2_rendered_tempfile_cleaned_up_even_on_failure(self, tmp_path):
        mod = _import_gold_tasks()
        tmp_sql = tmp_path / "rendered_fct_team_match.sql"
        tmp_sql.write_text("SELECT 1 AS league, '2526' AS season")

        with patch.object(mod, '_render_source_priority', return_value=str(tmp_sql)), \
             patch.object(mod, 'run_silver_transform', side_effect=RuntimeError("CTAS boom")):
            with pytest.raises(RuntimeError, match="CTAS boom"):
                mod.run_gold_transform(
                    sql_file="dags/sql/gold/fct_team_match.sql.j2",
                    table_name='fct_team_match',
                )

        assert not tmp_sql.exists()

    def test_direct_empty_sql_forwards_allow_empty_overwrite(self, tmp_path):
        mod = _import_gold_tasks()
        import utils.silver_tasks as st

        fb_file = tmp_path / "fct_player_unavailable_empty.sql"
        fb_file.write_text("SELECT NULL AS x WHERE FALSE")

        # Direct call without fallback_sql_file/require_silver: default
        # allow_empty_overwrite=False refuses to wipe populated Gold table.
        mock_conn = MagicMock()
        mock_cur = MagicMock()
        mock_conn.cursor.return_value = mock_cur
        mock_cur.fetchall.side_effect = [
            [],
            [['fct_player_unavailable']],
            [[42]],
        ]
        with patch.object(st, '_get_trino_connection', return_value=mock_conn):
            with pytest.raises(RuntimeError, match="Refusing empty fallback overwrite"):
                mod.run_gold_transform(
                    sql_file=str(fb_file),
                    table_name='fct_player_unavailable',
                )

        # Direct call with allow_empty_overwrite=True forwards flag and succeeds.
        mock_conn2 = MagicMock()
        mock_cur2 = MagicMock()
        mock_conn2.cursor.return_value = mock_cur2
        mock_cur2.fetchall.side_effect = [[], [], [[0]]]
        with patch.object(st, '_get_trino_connection', return_value=mock_conn2):
            res = mod.run_gold_transform(
                sql_file=str(fb_file),
                table_name='fct_player_unavailable',
                allow_empty_overwrite=True,
            )
        assert res['status'] == 'success' and res['rows'] == 0

    def test_partition_j2_rendered_tempfile_cleaned_up_on_failure(self, tmp_path):
        mod = _import_gold_tasks()
        import utils.silver_tasks as st

        tmp_sql = tmp_path / "rendered_partition_fct.sql"
        tmp_sql.write_text("SELECT 'ENG-Premier League' AS league, '2526' AS season")

        with patch.object(mod, '_render_source_priority', return_value=str(tmp_sql)), \
             patch.object(st, '_get_trino_connection', side_effect=RuntimeError("connect boom")):
            with pytest.raises(RuntimeError, match="connect boom"):
                mod.run_gold_partition_insert_wrapped(
                    sql_file="dags/sql/gold/fct_team_match.sql.j2",
                    table_name='fct_team_match',
                    partition_values={'league': 'ENG-Premier League', 'season': '2526'},
                )

        assert not tmp_sql.exists()


class TestSeasonAuditCoverageDenominator:
    """#1590: the season audit spine widened from FBref∩FotMob to all FBref
    rows, so a coverage check that counted NULL diffs as passed would be
    diluted by unmeasured rows (100 mismatches + 10 000 unmeasured rows =
    99 % "green"). Every audit_diff coverage check on these marts must
    restrict its denominator to measured rows."""

    _AUDITS = ('gold.fct_player_season_stats_audit',
               'gold.fct_keeper_season_stats_audit')

    def _captured_checks(self):
        import utils.data_quality as dq

        class _Stop(Exception):
            pass

        captured = {}

        def _fake_run_checks(checks, **_kwargs):
            captured['checks'] = list(checks)
            raise _Stop

        mod = _import_gold_tasks()
        with patch.object(dq, 'run_checks', _fake_run_checks):
            with pytest.raises(_Stop):
                mod.validate_gold_quality()
        return captured['checks']

    def test_audit_coverage_checks_exclude_unmeasured_rows(self):
        audit_cov = [
            c for c in self._captured_checks()
            if c.kind == 'coverage' and c.params['table'] in self._AUDITS
        ]
        assert len(audit_cov) == 8, [c.name for c in audit_cov]
        for c in audit_cov:
            cond = c.params['condition']
            col = cond.split('ABS(', 1)[1].split(')', 1)[0]
            assert 'IS NULL' not in cond, c.name
            assert c.params['where'] == f'{col} IS NOT NULL', c.name

    def test_dilution_regression(self):
        """Semantics check on the runner: 100 mismatches among 110 measured
        rows plus 10 000 unmeasured rows must NOT pass."""
        from utils.data_quality import _run_coverage

        check = next(
            c for c in self._captured_checks()
            if c.kind == 'coverage'
            and c.params['table'] == 'gold.fct_player_season_stats_audit'
        )
        seen = {}

        def _fake_fetchone(_conn, sql):
            seen['sql'] = sql
            # measured-only denominator: 110 rows, 10 within threshold
            return (110, 10) if ' WHERE ' in sql else (10_110, 10_010)

        with patch('utils.data_quality._fetchone', _fake_fetchone):
            result = _run_coverage(None, check)
        assert ' WHERE ' in seen['sql'] and 'IS NOT NULL' in seen['sql']
        assert result['passed'] is False
