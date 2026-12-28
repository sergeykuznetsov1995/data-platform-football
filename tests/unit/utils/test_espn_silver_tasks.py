"""Unit tests for ``dags/utils/espn_silver_tasks.py`` (#2706, epic #2702)."""

from __future__ import annotations

import ast
import json
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

import utils.espn_silver_tasks as mod

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
CORE_SCHEMA_PATH = REPO_ROOT / "configs" / "medallion" / "espn_silver" / "core_schema.yaml"
COMPOSE_PATH = REPO_ROOT / "compose.yaml"


def _mock_conn(results_sequence):
    conn = MagicMock()
    cursor = MagicMock()
    conn.cursor.return_value = cursor
    cursor.fetchall.side_effect = list(results_sequence)
    return conn, cursor


def _healthy_silver_rows():
    return [
        ("espn_matches", 100, 100, 0),
        ("espn_match_teams", 200, 200, 0),
        ("espn_match_lineups", 3600, 3600, 0),
        ("espn_match_events", 1200, 1200, 0),
        ("espn_match_plays", 5000, 5000, 0),
        ("espn_match_team_deep_stats", 3000, 3000, 0),
        ("espn_match_player_deep_stats", 15000, 15000, 0),
    ]


def _healthy_bronze_map():
    return [
        [(100, 100, 0)],
        [(200, 200, 0)],
        [(3600, 3600, 0)],
        [(1200, 1200, 0)],
        [(5000, 5000, 0)],
        [(3000, 3000, 0)],
        [(15000, 15000, 0)],
    ]


def _healthy_range_dq_rows():
    return [(name, 0) for name in mod.EXPECTED_RANGE_DQ_CHECKS]


class TestCoreSchemaAndModuleIsolation:
    def test_table_specs_match_core_schema_yaml(self):
        schema = yaml.safe_load(CORE_SCHEMA_PATH.read_text(encoding="utf-8"))
        declared = schema["tables"]

        spec_names = [spec.table_name for spec in mod.ESPN_SILVER_TABLES]
        assert spec_names == list(declared.keys())
        assert len(spec_names) == 7

        for spec in mod.ESPN_SILVER_TABLES:
            cfg = declared[spec.table_name]
            assert spec.natural_key == tuple(cfg["natural_key"])
            assert spec.partition_columns == tuple(cfg["partitioning"])
            assert spec.bronze_source in cfg["sources"]
            assert (REPO_ROOT / spec.sql_file).is_file(), spec.sql_file

    def test_no_top_level_airflow_scrapers_trino_or_silver_tasks_imports(self):
        tree = ast.parse(Path(mod.__file__).read_text(encoding="utf-8"))
        top_modules: set[str] = set()
        for node in tree.body:
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top_modules.add(alias.name.split(".")[0])
            elif isinstance(node, ast.ImportFrom) and node.module:
                top_modules.add(node.module)
        forbidden_prefixes = ("airflow", "scrapers", "trino", "utils.silver_tasks")
        for imported in top_modules:
            assert not any(
                imported == p or imported.startswith(f"{p}.")
                for p in forbidden_prefixes
            ), imported


class TestCredentialsConnectionAndCompose:
    def test_missing_or_blank_password_fails_closed(self, monkeypatch):
        monkeypatch.delenv("TRINO_SRC_ESPN_PASSWORD", raising=False)
        monkeypatch.setenv("TRINO_PASSWORD", "shared-airflow-secret")

        with pytest.raises(RuntimeError, match="TRINO_SRC_ESPN_PASSWORD"):
            mod.espn_silver_password()

        monkeypatch.setenv("TRINO_SRC_ESPN_PASSWORD", "   ")
        with pytest.raises(RuntimeError, match="TRINO_SRC_ESPN_PASSWORD"):
            mod.espn_silver_password()

    def test_open_trino_connection_enforces_src_espn_principal_and_session_props(
        self, monkeypatch
    ):
        import trino

        monkeypatch.setenv("TRINO_SRC_ESPN_PASSWORD", "espn-secret")
        monkeypatch.setenv("TRINO_USER", "airflow")
        monkeypatch.setenv("TRINO_PASSWORD", "shared-secret")
        monkeypatch.delenv("TRINO_PORT", raising=False)

        captured = {}
        fake_conn = MagicMock()
        fake_cursor = MagicMock()
        fake_cursor.fetchall.return_value = [("src_espn",)]
        fake_conn.cursor.return_value = fake_cursor

        def fake_connect(**kwargs):
            captured.update(kwargs)
            return fake_conn

        monkeypatch.setattr(trino.dbapi, "connect", fake_connect)

        conn = mod._open_trino_connection()
        assert conn is fake_conn
        assert captured["user"] == "src_espn"
        assert captured["port"] == 8443
        assert captured["http_scheme"] == "https"
        assert captured["verify"] is False
        assert captured["source"] == "espn:silver"
        assert captured["session_properties"]["enable_dynamic_filtering"] == "false"
        assert captured["session_properties"]["task_max_writer_count"] == "4"
        assert captured["auth"]._username == "src_espn"
        assert captured["auth"]._password == "espn-secret"
        fake_cursor.execute.assert_called_once_with("SELECT current_user")

    def test_open_trino_connection_rejects_foreign_user_or_principal_mismatch(
        self, monkeypatch
    ):
        import trino

        with pytest.raises(RuntimeError, match="src_espn"):
            mod._open_trino_connection(user="airflow")

        monkeypatch.setenv("TRINO_SRC_ESPN_PASSWORD", "espn-secret")
        fake_conn = MagicMock()
        fake_cursor = MagicMock()
        fake_cursor.fetchall.return_value = [("airflow",)]
        fake_conn.cursor.return_value = fake_cursor
        monkeypatch.setattr(trino.dbapi, "connect", lambda **kw: fake_conn)

        with pytest.raises(RuntimeError, match="Trino principal mismatch"):
            mod._open_trino_connection()
        fake_conn.close.assert_called_once()

    def test_compose_forwards_trino_src_espn_password_fail_closed(self):
        recipe = yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))
        env = recipe["x-airflow-common"]["environment"]
        assert env["TRINO_SRC_ESPN_PASSWORD"] == (
            "${TRINO_SRC_ESPN_PASSWORD:?set ESPN source Trino password}"
        )
        assert env["TRINO_PASSWORD"] == "${TRINO_PASSWORD}"
        assert "TRINO_USER" not in env


class TestValidatorsAndPredicates:
    def test_param_validators(self):
        assert mod.normalize_competitions(None) == ()
        assert mod.normalize_competitions(["eng.1", "aus.1", "eng.1"]) == (
            "aus.1",
            "eng.1",
        )
        with pytest.raises(ValueError, match="competitions"):
            mod.normalize_competitions("eng.1")
        with pytest.raises(ValueError, match="Invalid competition slug"):
            mod.normalize_competitions(["bad slug!"])

        assert mod.normalize_season_years([2026, 2025, 2026]) == (2025, 2026)
        with pytest.raises(ValueError, match="season_years"):
            mod.normalize_season_years([True])
        with pytest.raises(ValueError, match="out of range"):
            mod.normalize_season_years([1899])

        assert mod.normalize_batch_size(None) == 20
        assert mod.normalize_batch_size(15) == 15
        with pytest.raises(ValueError, match="max_partitions_per_batch"):
            mod.normalize_batch_size(0)
        with pytest.raises(ValueError, match="max_partitions_per_batch"):
            mod.normalize_batch_size(True)

        assert mod.normalize_full_rebuild(None) is False
        assert mod.normalize_full_rebuild(True) is True
        with pytest.raises(ValueError, match="full_rebuild"):
            mod.normalize_full_rebuild("true")

    def test_partitions_where_renders_sargable_predicates(self):
        assert (
            mod.partitions_where([("eng.1", 2025)])
            == "competition_slug = 'eng.1' AND season_year = 2025"
        )
        assert (
            mod.partitions_where([("eng.1", 2026), ("eng.1", 2025)])
            == "competition_slug = 'eng.1' AND season_year IN (2025, 2026)"
        )
        multi = mod.partitions_where([("aus.1", 2026), ("eng.1", 2025)])
        assert "competition_slug IN ('aus.1', 'eng.1')" in multi
        assert "season_year IN (2025, 2026)" in multi
        assert "(competition_slug = 'aus.1' AND season_year = 2026)" in multi
        assert "(competition_slug = 'eng.1' AND season_year = 2025)" in multi


class TestDetectDirtyPartitions:
    def test_diff_partition_slices_detects_all_dirty_reasons(self):
        bronze = {
            ("eng.1", 2025): mod.PartitionWatermark(10, "2026-12-19 10:00:00.000000"),
            ("aus.1", 2026): mod.PartitionWatermark(20, "2026-12-19 11:00:00.000000"),
            ("esp.1", 2025): mod.PartitionWatermark(30, "2026-12-19 12:00:00.000000"),
            ("ger.1", 2025): mod.PartitionWatermark(40, "2026-12-19 13:00:00.000000"),
            ("ita.1", 2025): mod.PartitionWatermark(50, "2026-12-19 14:00:00.000000"),
        }
        silver = {
            # Clean match
            ("eng.1", 2025): mod.PartitionWatermark(10, "2026-12-19 10:00:00.000000"),
            # Row count mismatch
            ("aus.1", 2026): mod.PartitionWatermark(19, "2026-12-19 11:00:00.000000"),
            # Timestamp mismatch
            ("esp.1", 2025): mod.PartitionWatermark(30, "2026-12-19 11:59:59.000000"),
            # SQL SHA mismatch
            ("ger.1", 2025): mod.PartitionWatermark(40, "2026-12-19 13:00:00.000000"),
            # ita.1 missing from Silver
            # fra.1 vanished from Bronze
            ("fra.1", 2024): mod.PartitionWatermark(5, "2026-12-19 09:00:00.000000"),
        }
        shas = {
            ("eng.1", 2025): "sha-new",
            ("aus.1", 2026): "sha-new",
            ("esp.1", 2025): "sha-new",
            ("ger.1", 2025): "sha-old",
        }
        dirty, vanished = mod.diff_partition_slices(
            live_exists=True,
            bronze_slice=bronze,
            silver_slice=silver,
            state_sql_shas=shas,
            sql_sha256="sha-new",
            full_rebuild=False,
        )
        assert dirty == [
            ("aus.1", 2026),
            ("esp.1", 2025),
            ("ger.1", 2025),
            ("ita.1", 2025),
        ]
        assert vanished == [("fra.1", 2024)]

        dirty_full, _ = mod.diff_partition_slices(
            live_exists=True,
            bronze_slice=bronze,
            silver_slice=silver,
            state_sql_shas=shas,
            sql_sha256="sha-new",
            full_rebuild=True,
        )
        assert dirty_full == sorted(bronze)

    def test_detect_dirty_partitions_queries_with_canary_filters(self):
        conn, cursor = _mock_conn(
            [
                [("espn_matches",)],  # table_exists
                [("eng.1", 2025, 380, datetime(2026, 12, 19, 10, 0, 0))],  # bronze slice
                [("eng.1", 2025, 380, "2026-12-19 10:00:00.000000")],  # silver slice
                [("eng.1", 2025, mod.template_sql_sha256("dags/sql/silver/espn_matches.sql"))],
            ]
        )
        plan = mod.detect_dirty_partitions(
            conn,
            "espn_matches",
            competitions=("eng.1",),
            season_years=(2025,),
        )
        assert plan.dirty_partitions == ()
        assert plan.vanished_partitions == ()
        bronze_sql = cursor.execute.call_args_list[1][0][0]
        assert "competition_slug IN ('eng.1')" in bronze_sql
        assert "season_year IN (2025)" in bronze_sql


class TestRebuildDirtyPartitions:
    def test_skips_unchanged_without_writes(self):
        conn, cursor = _mock_conn([])
        plan = mod.DirtyPartitionPlan(
            table_name="espn_matches",
            sql_sha256="abc",
            live_exists=True,
            dirty_partitions=(),
            vanished_partitions=(),
            bronze_slice={("eng.1", 2025): mod.PartitionWatermark(10, "2026-12-19 10:00:00.000000")},
            silver_slice={("eng.1", 2025): mod.PartitionWatermark(10, "2026-12-19 10:00:00.000000")},
        )
        out = mod.rebuild_dirty_partitions(conn, "espn_matches", plan)
        assert out["status"] == "skipped_unchanged"
        assert cursor.execute.call_count == 0

    def test_creates_empty_table_when_zero_dirty_and_not_live_exists(self):
        conn, cursor = _mock_conn([[]])
        plan = mod.DirtyPartitionPlan(
            table_name="espn_match_plays",
            sql_sha256="abc",
            live_exists=False,
            dirty_partitions=(),
            vanished_partitions=(),
            bronze_slice={},
            silver_slice={},
        )
        out = mod.rebuild_dirty_partitions(conn, "espn_match_plays", plan)
        assert out["status"] == "created_empty"
        sql = cursor.execute.call_args_list[0][0][0]
        assert "CREATE TABLE IF NOT EXISTS iceberg.silver.espn_match_plays" in sql
        assert "partitioning = ARRAY['competition_slug', 'season_year']" in sql
        assert "WHERE FALSE" in sql

    def test_batched_rebuild_with_completeness_guard_and_delete_insert(self):
        # 3 dirty partitions with batch_size=2 -> 2 batches (2 + 1).
        plan = mod.DirtyPartitionPlan(
            table_name="espn_matches",
            sql_sha256="sha1",
            live_exists=True,
            dirty_partitions=(("aus.1", 2026), ("eng.1", 2025), ("esp.1", 2025)),
            vanished_partitions=(),
            bronze_slice={
                ("aus.1", 2026): mod.PartitionWatermark(100, "2026-12-19 10:00:00.000000"),
                ("eng.1", 2025): mod.PartitionWatermark(200, "2026-12-19 10:00:00.000000"),
                ("esp.1", 2025): mod.PartitionWatermark(150, "2026-12-19 10:00:00.000000"),
            },
            silver_slice={},
        )
        live_desc = [
            ("competition_slug", "varchar", ""),
            ("season_year", "integer", ""),
            ("event_id", "bigint", ""),
            ("_silver_created_at", "timestamp(6) with time zone", ""),
        ]
        show_create = [
            (
                "CREATE TABLE iceberg.silver.espn_matches (\n"
                "  competition_slug varchar\n"
                ") WITH (partitioning = ARRAY['competition_slug', 'season_year'])",
            )
        ]
        results = [
            [],  # _read_build_state_shas
            # Batch 1
            [],  # DROP stage
            [],  # CREATE stage
            [(300, 300, 0, 0)],  # hygiene
            [("aus.1", 2026, 100), ("eng.1", 2025, 200)],  # stage counts
            live_desc,  # DESCRIBE live
            show_create,  # SHOW CREATE live (fallback because Extra == "")
            live_desc,  # DESCRIBE stage
            [],  # DELETE live
            [],  # INSERT live
            [],  # INSERT build_state
            [],  # DROP stage (finally)
            # Batch 2
            [],  # DROP stage
            [],  # CREATE stage
            [(150, 150, 0, 0)],  # hygiene
            [("esp.1", 2025, 150)],  # stage counts
            live_desc,  # DESCRIBE live
            show_create,  # SHOW CREATE live
            live_desc,  # DESCRIBE stage
            [],  # DELETE live
            [],  # INSERT live
            [],  # INSERT build_state
            [],  # DROP stage (finally)
        ]
        conn, cursor = _mock_conn(results)
        out = mod.rebuild_dirty_partitions(
            conn, "espn_matches", plan, max_partitions_per_batch=2, dag_run_id="run-1"
        )
        assert out["status"] == "rebuilt"
        assert out["batches"] == 2
        assert out["partition_rows"] == {
            "aus.1:2026": 100,
            "eng.1:2025": 200,
            "esp.1:2025": 150,
        }
        sqls = [call[0][0] for call in cursor.execute.call_args_list]
        assert sum(s.startswith("DELETE FROM iceberg.silver.espn_matches") for s in sqls) == 2
        assert sum(s.startswith("INSERT INTO iceberg.silver.espn_matches") for s in sqls) == 2

    @pytest.mark.parametrize(
        "hygiene_row,stage_counts,expected_err",
        [
            ((10, 9, 0, 0), [("eng.1", 2025, 10)], "duplicate natural keys"),
            ((10, 10, 2, 0), [("eng.1", 2025, 10)], "NULL natural key"),
            ((10, 10, 0, 1), [("eng.1", 2025, 10)], "out-of-scope"),
            ((0, 0, 0, 0), [], "refused empty stage"),
            ((90, 90, 0, 0), [("eng.1", 2025, 90)], "completeness guard failed"),
        ],
    )
    def test_guards_fail_closed_before_live_delete_and_drop_stage(
        self, hygiene_row, stage_counts, expected_err
    ):
        plan = mod.DirtyPartitionPlan(
            table_name="espn_matches",
            sql_sha256="sha1",
            live_exists=True,
            dirty_partitions=(("eng.1", 2025),),
            vanished_partitions=(),
            bronze_slice={
                ("eng.1", 2025): mod.PartitionWatermark(100, "2026-12-19 10:00:00.000000"),
            },
            silver_slice={
                ("eng.1", 2025): mod.PartitionWatermark(100, "2026-12-19 09:00:00.000000"),
            },
        )
        results = [
            [],  # _read_build_state_shas
            [],  # DROP stage
            [],  # CREATE stage
            [hygiene_row],  # hygiene
        ]
        if hygiene_row[0] == hygiene_row[1] and hygiene_row[2] == 0 and hygiene_row[3] == 0:
            results.append(stage_counts)
        results.append([])  # DROP stage in finally

        conn, cursor = _mock_conn(results)
        with pytest.raises(Exception, match=expected_err):
            mod.rebuild_dirty_partitions(conn, "espn_matches", plan)

        sqls = [call[0][0] for call in cursor.execute.call_args_list]
        assert not any(s.startswith("DELETE FROM iceberg.silver.espn_matches") for s in sqls)
        assert not any(s.startswith("INSERT INTO iceberg.silver.espn_matches") for s in sqls)
        assert sqls[-1] == "DROP TABLE IF EXISTS iceberg.silver.espn_matches__silver_stage"

    def test_schema_drift_fails_closed_unless_unfiltered_full_rebuild(self):
        plan = mod.DirtyPartitionPlan(
            table_name="espn_matches",
            sql_sha256="sha2",
            live_exists=True,
            dirty_partitions=(("eng.1", 2025),),
            vanished_partitions=(),
            bronze_slice={("eng.1", 2025): mod.PartitionWatermark(10, "2026-12-19 10:00:00.000000")},
            silver_slice={("eng.1", 2025): mod.PartitionWatermark(10, "2026-12-19 10:00:00.000000")},
        )
        live_desc = [("competition_slug", "varchar"), ("season_year", "integer")]
        stage_desc = [
            ("competition_slug", "varchar"),
            ("season_year", "integer"),
            ("new_col", "varchar"),
        ]
        conn, cursor = _mock_conn(
            [
                [],  # _read_build_state_shas
                [],  # DROP stage
                [],  # CREATE stage
                [(10, 10, 0, 0)],
                [("eng.1", 2025, 10)],
                live_desc,
                stage_desc,
                [],  # DROP stage (finally)
            ]
        )
        with pytest.raises(Exception, match="schema mismatch"):
            mod.rebuild_dirty_partitions(conn, "espn_matches", plan, full_rebuild=False)
        sqls = [call[0][0] for call in cursor.execute.call_args_list]
        assert not any(s.startswith("DELETE FROM iceberg.silver.espn_matches") for s in sqls)

        # Unfiltered full_rebuild=True recreates table safely (and handles #741 drift).
        conn2, cursor2 = _mock_conn(
            [
                [],  # _read_build_state_shas
                [],  # DROP stage
                [],  # CREATE stage
                [(10, 10, 0, 0)],
                [("eng.1", 2025, 10)],
                live_desc,
                stage_desc,
                [],  # CREATE OR REPLACE empty
                [],  # DELETE stale build_state
                [],  # INSERT live
                [],  # INSERT build_state
                [],  # DROP stage (finally)
            ]
        )
        out = mod.rebuild_dirty_partitions(conn2, "espn_matches", plan, full_rebuild=True)
        assert out["status"] == "rebuilt"
        sqls2 = [call[0][0] for call in cursor2.execute.call_args_list]
        assert any("CREATE OR REPLACE TABLE iceberg.silver.espn_matches" in s for s in sqls2)
        assert not any(s.startswith("DELETE FROM iceberg.silver.espn_matches\nWHERE") for s in sqls2)


class TestReconcileEspnSilverWithBronze:
    def _run_reconcile(
        self,
        monkeypatch,
        bronze_results,
        silver_rows,
        range_rows,
        *,
        params=None,
        null_part_rows=None,
    ):
        bronze_seq = []
        for spec, res in zip(mod.ESPN_SILVER_TABLES, bronze_results):
            if spec.fencing in mod._RECONCILE_PARTITION_CHUNKED_FENCING:
                bronze_seq.append([("eng.1", 2025)])
                bronze_seq.append(res)
            elif spec.table_name in mod._RECONCILE_YEAR_CHUNKED_TABLES:
                bronze_seq.append([(2025,)])
                bronze_seq.append(res)
            else:
                bronze_seq.append(res)

        silver_by_name = {row[0]: [(row[1], row[2], row[3])] for row in silver_rows}
        silver_seq = []
        chunked_names = []
        for spec in mod.ESPN_SILVER_TABLES:
            res = silver_by_name[spec.table_name]
            if spec.fencing in mod._RECONCILE_PARTITION_CHUNKED_FENCING:
                chunked_names.append(spec.table_name)
                silver_seq.append([("eng.1", 2025)])
                silver_seq.append(res)
            elif spec.table_name in mod._RECONCILE_YEAR_CHUNKED_TABLES:
                chunked_names.append(spec.table_name)
                silver_seq.append([(2025,)])
                silver_seq.append(res)
            else:
                silver_seq.append(res)

        if null_part_rows is None:
            null_part_rows = [(name, 0) for name in chunked_names]

        conn, cursor = _mock_conn([*bronze_seq, *silver_seq, null_part_rows, range_rows])
        monkeypatch.setattr(mod, "_open_trino_connection", lambda: conn)
        try:
            return mod.reconcile_espn_silver_with_bronze(params=params or {}), cursor
        finally:
            conn.close.assert_called_once()

    def test_exact_seven_table_parity_and_in_flight_delta_logged(
        self, monkeypatch, caplog
    ):
        bronze = _healthy_bronze_map()
        bronze[4] = [(5042, 5000, 42)]  # 42 in-flight unfenced plays
        with caplog.at_level("INFO"):
            res, cursor = self._run_reconcile(
                monkeypatch, bronze, _healthy_silver_rows(), _healthy_range_dq_rows()
            )
        assert res["status"] == "success"
        assert res["tables"]["espn_match_plays"]["raw_bronze_keys"] == 5042
        assert res["tables"]["espn_match_plays"]["fenced_bronze_keys"] == 5000
        assert res["tables"]["espn_match_plays"]["in_flight_unfenced_keys"] == 42
        assert "in_flight_unfenced_keys=42" in caplog.text
        sqls = [call[0][0] for call in cursor.execute.call_args_list]
        assert any("deep_stats_json IS NOT NULL" in s for s in sqls)
        assert not any("distinct_keys AS (\n    SELECT DISTINCT" in s and "FROM stats" in s for s in sqls)

    def test_chunks_deep_tables_by_partition_batch_and_events_by_season_year(self, monkeypatch):
        """Deep EAV tables chunk in batches of RECONCILE_DEEP_PARTITIONS_PER_BATCH; events/lineups by year."""
        bronze_seq = [
            [(100, 100, 0)],  # espn_matches
            [(200, 200, 0)],  # espn_match_teams
            [(2024,), (2025,)], [(1600, 1600, 0)], [(2000, 2000, 0)],  # lineups (2 years)
            [(2024,), (2025,)], [(500, 500, 0)], [(700, 700, 0)],  # events (2 years)
            [("eng.1", 2026), ("esp.1", 2026), ("ger.1", 2026)], [(3000, 3000, 0)], [(2000, 2000, 0)],  # plays (3 parts -> 2 batches)
            [("eng.1", 2026), ("esp.1", 2026), ("ger.1", 2026)], [(2100, 2100, 0)], [(900, 900, 0)],  # team_deep
            [("eng.1", 2026), ("esp.1", 2026), ("ger.1", 2026)], [(10000, 10000, 0)], [(5000, 5000, 0)],  # player_deep
        ]
        silver_seq = [
            [(100, 100, 0)],
            [(200, 200, 0)],
            [(2024,), (2025,)], [(1600, 1600, 0)], [(2000, 2000, 0)],
            [(2024,), (2025,)], [(500, 500, 0)], [(700, 700, 0)],
            [("eng.1", 2026), ("esp.1", 2026), ("ger.1", 2026)], [(3000, 3000, 0)], [(2000, 2000, 0)],
            [("eng.1", 2026), ("esp.1", 2026), ("ger.1", 2026)], [(2100, 2100, 0)], [(900, 900, 0)],
            [("eng.1", 2026), ("esp.1", 2026), ("ger.1", 2026)], [(10000, 10000, 0)], [(5000, 5000, 0)],
        ]
        null_part_rows = [
            ("espn_match_lineups", 0),
            ("espn_match_events", 0),
            ("espn_match_plays", 0),
            ("espn_match_team_deep_stats", 0),
            ("espn_match_player_deep_stats", 0),
        ]
        conn, cursor = _mock_conn([*bronze_seq, *silver_seq, null_part_rows, _healthy_range_dq_rows()])
        monkeypatch.setattr(mod, "_open_trino_connection", lambda: conn)
        res = mod.reconcile_espn_silver_with_bronze(params={})
        assert res["status"] == "success"
        assert res["tables"]["espn_match_player_deep_stats"]["fenced_bronze_keys"] == 15000
        assert res["tables"]["espn_match_events"]["silver_rows"] == 1200
        sqls = [call[0][0] for call in cursor.execute.call_args_list]
        player_bronze_sqls = [
            s for s in sqls if "FROM iceberg.bronze.espn_match_lineup s" in s and "dedup_unfenced" in s
        ]
        assert len(player_bronze_sqls) == 2
        assert "'eng.1'" in player_bronze_sqls[0] and "'esp.1'" in player_bronze_sqls[0]
        assert "'ger.1'" not in player_bronze_sqls[0]
        assert "'ger.1'" in player_bronze_sqls[1]

    def test_null_partition_row_in_chunked_silver_table_fails_closed(self, monkeypatch):
        null_part_rows = [
            ("espn_match_lineups", 0),
            ("espn_match_events", 0),
            ("espn_match_plays", 0),
            ("espn_match_team_deep_stats", 0),
            ("espn_match_player_deep_stats", 2),
        ]
        with pytest.raises(Exception, match="espn_match_player_deep_stats: 2 row\\(s\\) with NULL natural key"):
            self._run_reconcile(
                monkeypatch,
                _healthy_bronze_map(),
                _healthy_silver_rows(),
                _healthy_range_dq_rows(),
                null_part_rows=null_part_rows,
            )

    def test_unexplained_key_mismatch_fails(self, monkeypatch):
        silver = _healthy_silver_rows()
        silver[1] = ("espn_match_teams", 198, 198, 0)
        with pytest.raises(Exception, match="espn_match_teams: silver_keys=198 != fenced_bronze_keys=200"):
            self._run_reconcile(
                monkeypatch, _healthy_bronze_map(), silver, _healthy_range_dq_rows()
            )

    def test_duplicate_or_null_key_or_empty_anchor_fails(self, monkeypatch):
        silver_dup = _healthy_silver_rows()
        silver_dup[2] = ("espn_match_lineups", 3601, 3600, 0)
        with pytest.raises(Exception, match="duplicate natural keys"):
            self._run_reconcile(
                monkeypatch, _healthy_bronze_map(), silver_dup, _healthy_range_dq_rows()
            )

        silver_null = _healthy_silver_rows()
        silver_null[0] = ("espn_matches", 100, 100, 2)
        with pytest.raises(Exception, match="NULL natural key or _silver_created_at"):
            self._run_reconcile(
                monkeypatch, _healthy_bronze_map(), silver_null, _healthy_range_dq_rows()
            )

        bronze_empty = _healthy_bronze_map()
        bronze_empty[0] = [(0, 0, 0)]
        silver_empty = _healthy_silver_rows()
        silver_empty[0] = ("espn_matches", 0, 0, 0)
        with pytest.raises(Exception, match="anchor silver table has 0 rows"):
            self._run_reconcile(
                monkeypatch, bronze_empty, silver_empty, _healthy_range_dq_rows()
            )

    @pytest.mark.parametrize("bad_check", mod.EXPECTED_RANGE_DQ_CHECKS)
    def test_range_dq_violation_fails(self, monkeypatch, bad_check):
        dq = [
            (name, 3 if name == bad_check else 0)
            for name in mod.EXPECTED_RANGE_DQ_CHECKS
        ]
        with pytest.raises(Exception, match=f"range DQ {bad_check}: 3 violation"):
            self._run_reconcile(
                monkeypatch, _healthy_bronze_map(), _healthy_silver_rows(), dq
            )


class TestDuckDbSqlExecution:
    """Transpile generated Trino SQL via sqlglot and execute against DuckDB."""

    def test_generated_slice_reconcile_and_dq_sql_execute_end_to_end(self):
        sqlglot = pytest.importorskip("sqlglot")
        duckdb = pytest.importorskip("duckdb")
        from scrapers.espn import bronze_schema, deep_schema

        def _duck_type(pa_type):
            import pyarrow as pa

            if pa.types.is_string(pa_type):
                return "VARCHAR"
            if pa.types.is_int32(pa_type):
                return "INTEGER"
            if pa.types.is_int64(pa_type):
                return "BIGINT"
            if pa.types.is_float64(pa_type):
                return "DOUBLE"
            if pa.types.is_boolean(pa_type):
                return "BOOLEAN"
            if pa.types.is_date32(pa_type):
                return "DATE"
            if pa.types.is_timestamp(pa_type):
                return "TIMESTAMP"
            raise AssertionError(pa_type)

        schemas = {
            "espn_match": bronze_schema.MATCH_SCHEMA,
            "espn_team_stats": bronze_schema.TEAM_STATS_SCHEMA,
            "espn_match_lineup": bronze_schema.LINEUP_SCHEMA,
            "espn_match_events": bronze_schema.EVENTS_SCHEMA,
            "espn_plays": deep_schema.PLAYS_SCHEMA,
        }
        ts = datetime(2026, 12, 19, 10, 0, 0)
        deep_json_ok = json.dumps(
            {
                "parser_version": "espn-deep-v2",
                "has_xg": True,
                "players_state": "completed",
                "statistics": {
                    "splits": {
                        "categories": [
                            {
                                "name": "offensive",
                                "stats": [
                                    {"name": "expectedGoals", "abbreviation": "xG", "value": 1.4, "displayValue": "1.4"}
                                ],
                            }
                        ]
                    }
                },
                "manifest": {"raw_uri": "s3://raw/espn/deep.json"},
            }
        )
        deep_json_noxg = json.dumps(
            {
                "parser_version": "espn-deep-v2",
                "has_xg": False,
                "players_state": "pending",
                "statistics": {
                    "splits": {
                        "categories": [
                            {
                                "name": "offensive",
                                "stats": [
                                    {"name": "expectedGoals", "abbreviation": "xG", "value": None, "displayValue": None}
                                ],
                            }
                        ]
                    }
                },
            }
        )

        con = duckdb.connect(":memory:")
        try:
            con.execute("SET TimeZone = 'UTC'")
            con.execute("CREATE SCHEMA bronze")
            con.execute("CREATE SCHEMA silver")
            for tbl, pa_schema in schemas.items():
                cols_ddl = ", ".join(
                    f'"{f.name}" {_duck_type(f.type)}' for f in pa_schema
                )
                con.execute(f"CREATE TABLE bronze.{tbl} ({cols_ddl})")

            def _ins(tbl, row_dict):
                cols = [f.name for f in schemas[tbl]]
                con.execute(
                    f"INSERT INTO bronze.{tbl} ({', '.join(cols)}) VALUES ({', '.join('?' for _ in cols)})",
                    [row_dict.get(c) for c in cols],
                )

            # Match 101: completed deep stage 1 & stage 2 (both team envelopes players_state=completed)
            _ins(
                "espn_match",
                {
                    "competition_slug": "eng.1",
                    "season_year": 2025,
                    "event_id": 101,
                    "kickoff": ts,
                    "played_final": True,
                    "home_score": 0,
                    "away_score": 0,
                    "deep_state": "completed",
                    "_batch_id": "b1",
                    "_source_fetched_at": ts,
                    "_ingested_at": ts,
                },
            )
            # Match 102: deep_state pending (plays/team_deep_stats will be unfenced in-flight)
            _ins(
                "espn_match",
                {
                    "competition_slug": "eng.1",
                    "season_year": 2025,
                    "event_id": 102,
                    "kickoff": ts,
                    "played_final": False,
                    "deep_state": "pending",
                    "_batch_id": "b1",
                    "_source_fetched_at": ts,
                    "_ingested_at": ts,
                },
            )
            for tid, side in ((10, "home"), (20, "away")):
                _ins(
                    "espn_team_stats",
                    {
                        "competition_slug": "eng.1",
                        "season_year": 2025,
                        "event_id": 101,
                        "team_id": tid,
                        "home_away": side,
                        "possession_pct": 50.0,
                        "pass_pct": 0.85,
                        "deep_stats_json": deep_json_ok,
                        "_batch_id": "b1",
                        "_source_fetched_at": ts,
                        "_ingested_at": ts,
                    },
                )
            _ins(
                "espn_team_stats",
                {
                    "competition_slug": "eng.1",
                    "season_year": 2025,
                    "event_id": 102,
                    "team_id": 30,
                    "home_away": "home",
                    "possession_pct": 40.0,
                    "pass_pct": 0.7,
                    "deep_stats_json": deep_json_noxg,
                    "_batch_id": "b1",
                    "_source_fetched_at": ts,
                    "_ingested_at": ts,
                },
            )
            _ins(
                "espn_match_lineup",
                {
                    "competition_slug": "eng.1",
                    "season_year": 2025,
                    "event_id": 101,
                    "team_id": 10,
                    "athlete_id": 1001,
                    "home_away": "home",
                    "deep_stats_json": deep_json_ok,
                    "_batch_id": "b1",
                    "_source_fetched_at": ts,
                    "_ingested_at": ts,
                },
            )
            _ins(
                "espn_match_events",
                {
                    "competition_slug": "eng.1",
                    "season_year": 2025,
                    "event_id": 101,
                    "kind": "key_event",
                    "event_key": "ev-1",
                    "_batch_id": "b1",
                    "_source_fetched_at": ts,
                    "_ingested_at": ts,
                },
            )
            # Play on fenced match 101 and unfenced match 102 + orphan match 999
            for eid, pid, xg_val in ((101, "p-1", 0.25), (102, "p-2", None), (999, "p-3", None)):
                _ins(
                    "espn_plays",
                    {
                        "competition_slug": "eng.1",
                        "season_year": 2025,
                        "event_id": eid,
                        "play_id": pid,
                        "xg": xg_val,
                        "xgot": xg_val,
                        "_batch_id": "b1",
                        "_source_fetched_at": ts,
                        "_ingested_at": ts,
                    },
                )

            def _to_duck(trino_sql: str) -> str:
                duck_sql = sqlglot.transpile(trino_sql, read="trino", write="duckdb")[0]
                return duck_sql.replace("iceberg.bronze.", "bronze.").replace(
                    "iceberg.silver.", "silver."
                )

            # Materialize all 7 Silver tables in DuckDB from production SQL templates.
            for spec in mod.ESPN_SILVER_TABLES:
                raw_sql = (REPO_ROOT / spec.sql_file).read_text(encoding="utf-8")
                silver_select = _to_duck(raw_sql)
                con.execute(
                    f"CREATE TABLE silver.{spec.table_name} AS "
                    "SELECT *, CURRENT_TIMESTAMP AS _silver_created_at "
                    f"FROM ({silver_select})"
                )

                # Verify fenced bronze slice matches Silver slice 1:1.
                b_slice = con.execute(
                    _to_duck(mod.build_fenced_bronze_slice_sql(spec, competitions=("eng.1",), season_years=(2025,)))
                ).fetchall()
                s_slice = con.execute(
                    _to_duck(mod.build_silver_slice_sql(spec, competitions=("eng.1",), season_years=(2025,)))
                ).fetchall()
                assert b_slice == s_slice, (spec.table_name, b_slice, s_slice)

                # Verify Bronze reconciliation SQL detects exact fenced & in-flight counts.
                rec = con.execute(
                    _to_duck(mod.build_bronze_reconciliation_sql(spec, competitions=("eng.1",), season_years=(2025,)))
                ).fetchone()
                raw_k, fenced_k, in_flight_k = rec
                assert raw_k - fenced_k == in_flight_k
                if spec.table_name == "espn_match_plays":
                    assert (raw_k, fenced_k, in_flight_k) == (3, 1, 2)
                elif spec.table_name == "espn_match_team_deep_stats":
                    assert (raw_k, fenced_k, in_flight_k) == (3, 2, 1)

            # Verify Silver reconciliation SQL and range DQ SQL pass with 0 violations.
            silver_rec = con.execute(
                _to_duck(mod.build_silver_reconciliation_sql(competitions=("eng.1",), season_years=(2025,)))
            ).fetchall()
            assert len(silver_rec) == 7
            for tbl_name, s_rows, d_keys, null_rows in silver_rec:
                assert s_rows == d_keys and s_rows > 0 and null_rows == 0, tbl_name

            range_res = dict(
                con.execute(
                    _to_duck(mod.build_range_dq_sql(competitions=("eng.1",), season_years=(2025,)))
                ).fetchall()
            )
            assert range_res == {name: 0 for name in mod.EXPECTED_RANGE_DQ_CHECKS}

            # Inject bad rows and verify each DQ check catches them.
            con.execute(
                "UPDATE silver.espn_match_teams SET pass_pct = 105.0 WHERE team_id = 10"
            )
            con.execute(
                "UPDATE silver.espn_match_plays SET xg = -0.1 WHERE play_id = 'p-1'"
            )
            con.execute(
                "UPDATE silver.espn_match_teams SET deep_has_xg = FALSE WHERE event_id = 101"
            )
            con.execute(
                "UPDATE silver.espn_match_team_deep_stats SET has_xg = FALSE WHERE team_id = 10"
            )
            con.execute(
                "UPDATE silver.espn_match_player_deep_stats SET has_xg = NULL WHERE athlete_id = 1001"
            )
            con.execute(
                "UPDATE silver.espn_matches SET home_score = NULL WHERE event_id = 101"
            )
            bad_res = dict(
                con.execute(
                    _to_duck(mod.build_range_dq_sql(competitions=("eng.1",), season_years=(2025,)))
                ).fetchall()
            )
            for name in mod.EXPECTED_RANGE_DQ_CHECKS:
                assert bad_res[name] >= 1, (name, bad_res)
        finally:
            con.close()

    def test_chunked_reconcile_end_to_end_across_multiple_partitions_in_duckdb(
        self, monkeypatch
    ):
        """Run reconcile_espn_silver_with_bronze end-to-end over 3 deep partitions (> batch size 2)."""
        sqlglot = pytest.importorskip("sqlglot")
        duckdb = pytest.importorskip("duckdb")
        from scrapers.espn import bronze_schema, deep_schema

        def _duck_type(pa_type):
            import pyarrow as pa

            if pa.types.is_string(pa_type):
                return "VARCHAR"
            if pa.types.is_int32(pa_type):
                return "INTEGER"
            if pa.types.is_int64(pa_type):
                return "BIGINT"
            if pa.types.is_float64(pa_type):
                return "DOUBLE"
            if pa.types.is_boolean(pa_type):
                return "BOOLEAN"
            if pa.types.is_date32(pa_type):
                return "DATE"
            if pa.types.is_timestamp(pa_type):
                return "TIMESTAMP"
            raise AssertionError(pa_type)

        schemas = {
            "espn_match": bronze_schema.MATCH_SCHEMA,
            "espn_team_stats": bronze_schema.TEAM_STATS_SCHEMA,
            "espn_match_lineup": bronze_schema.LINEUP_SCHEMA,
            "espn_match_events": bronze_schema.EVENTS_SCHEMA,
            "espn_plays": deep_schema.PLAYS_SCHEMA,
        }
        ts = datetime(2026, 12, 28, 6, 0, 0)
        deep_json_ok = json.dumps(
            {
                "parser_version": "espn-deep-v2",
                "has_xg": True,
                "players_state": "completed",
                "statistics": {
                    "splits": {
                        "categories": [
                            {
                                "name": "offensive",
                                "stats": [
                                    {"name": "expectedGoals", "abbreviation": "xG", "value": 1.1, "displayValue": "1.1"},
                                    {"name": "shots", "abbreviation": "SH", "value": 3.0, "displayValue": "3"},
                                ],
                            }
                        ]
                    }
                },
            }
        )

        con = duckdb.connect(":memory:")
        try:
            con.execute("SET TimeZone = 'UTC'")
            con.execute("CREATE SCHEMA bronze")
            con.execute("CREATE SCHEMA silver")
            for tbl, pa_schema in schemas.items():
                cols_ddl = ", ".join(f'"{f.name}" {_duck_type(f.type)}' for f in pa_schema)
                con.execute(f"CREATE TABLE bronze.{tbl} ({cols_ddl})")

            def _ins(tbl, row_dict):
                cols = [f.name for f in schemas[tbl]]
                con.execute(
                    f"INSERT INTO bronze.{tbl} ({', '.join(cols)}) VALUES ({', '.join('?' for _ in cols)})",
                    [row_dict.get(c) for c in cols],
                )

            # 3 competitions across 2 season years (exceeds RECONCILE_DEEP_PARTITIONS_PER_BATCH=2).
            for idx, (comp, yr, eid) in enumerate(
                (("eng.1", 2025, 101), ("esp.1", 2026, 201), ("ger.1", 2026, 301))
            ):
                _ins("espn_match", {
                    "competition_slug": comp, "season_year": yr, "event_id": eid,
                    "kickoff": ts, "played_final": True, "home_score": 1, "away_score": 0,
                    "deep_state": "completed", "_batch_id": "b1", "_source_fetched_at": ts, "_ingested_at": ts,
                })
                for tid, side in ((10 + idx, "home"), (20 + idx, "away")):
                    _ins("espn_team_stats", {
                        "competition_slug": comp, "season_year": yr, "event_id": eid,
                        "team_id": tid, "home_away": side, "possession_pct": 50.0, "pass_pct": 0.8,
                        "deep_stats_json": deep_json_ok, "_batch_id": "b1", "_source_fetched_at": ts, "_ingested_at": ts,
                    })
                _ins("espn_match_lineup", {
                    "competition_slug": comp, "season_year": yr, "event_id": eid,
                    "team_id": 10 + idx, "athlete_id": 1000 + idx, "home_away": "home",
                    "deep_stats_json": deep_json_ok, "_batch_id": "b1", "_source_fetched_at": ts, "_ingested_at": ts,
                })
                _ins("espn_match_events", {
                    "competition_slug": comp, "season_year": yr, "event_id": eid,
                    "kind": "key_event", "event_key": f"ev-{eid}",
                    "_batch_id": "b1", "_source_fetched_at": ts, "_ingested_at": ts,
                })
                _ins("espn_plays", {
                    "competition_slug": comp, "season_year": yr, "event_id": eid,
                    "play_id": f"p-{eid}", "xg": 0.2, "xgot": 0.1,
                    "_batch_id": "b1", "_source_fetched_at": ts, "_ingested_at": ts,
                })

            def _to_duck(trino_sql: str) -> str:
                duck_sql = sqlglot.transpile(trino_sql, read="trino", write="duckdb")[0]
                return duck_sql.replace("iceberg.bronze.", "bronze.").replace(
                    "iceberg.silver.", "silver."
                )

            for spec in mod.ESPN_SILVER_TABLES:
                raw_sql = (REPO_ROOT / spec.sql_file).read_text(encoding="utf-8")
                con.execute(
                    f"CREATE TABLE silver.{spec.table_name} AS "
                    f"SELECT *, CURRENT_TIMESTAMP AS _silver_created_at FROM ({_to_duck(raw_sql)})"
                )

            class _DuckCursor:
                def __init__(self):
                    self._rows = []

                def execute(self, sql):
                    self._rows = con.execute(_to_duck(sql)).fetchall()

                def fetchall(self):
                    return list(self._rows)

                def close(self):
                    pass

            class _DuckConn:
                def cursor(self):
                    return _DuckCursor()

                def close(self):
                    pass

            monkeypatch.setattr(mod, "_open_trino_connection", _DuckConn)
            res = mod.reconcile_espn_silver_with_bronze(params={})
            assert res["status"] == "success"
            assert res["tables"]["espn_matches"]["silver_rows"] == 3
            assert res["tables"]["espn_match_player_deep_stats"]["silver_rows"] == 6
            assert res["tables"]["espn_match_player_deep_stats"]["fenced_bronze_keys"] == 6
            assert res["tables"]["espn_match_events"]["silver_rows"] == 3

            # Inject a NULL season_year row in a chunked Silver table -> must fail closed!
            con.execute(
                "INSERT INTO silver.espn_match_player_deep_stats "
                "(competition_slug, season_year, event_id, team_id, athlete_id, stat_category, stat_name, _silver_created_at) "
                "VALUES ('eng.1', NULL, 999, 10, 1000, 'offensive', 'shots', CURRENT_TIMESTAMP)"
            )
            with pytest.raises(Exception, match="NULL natural key or _silver_created_at"):
                mod.reconcile_espn_silver_with_bronze(params={})
        finally:
            con.close()
