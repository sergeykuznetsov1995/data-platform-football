"""Offline unit & DuckDB parity tests for ``dags/utils/sofascore_silver_tasks.py`` (#2830)."""

from __future__ import annotations

import ast
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest
import sqlglot
import yaml

import utils.silver_core_runner as runner
import utils.sofascore_silver_tasks as mod

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
CORE_SCHEMA_PATH = (
    REPO_ROOT / "configs" / "medallion" / "sofascore_silver" / "core_schema.yaml"
)
SQL_TEST_DIR = REPO_ROOT / "tests" / "unit" / "sql"
if str(SQL_TEST_DIR) not in sys.path:
    sys.path.insert(0, str(SQL_TEST_DIR))

import _sofascore_silver_sql as ss_sql  # noqa: E402


class _FakeCursor:
    def __init__(self, responses=None, *, hook=None):
        self._responses = list(responses or [])
        self._hook = hook
        self.executed: list[str] = []
        self._pending = None

    def execute(self, sql: str):
        self.executed.append(sql)
        if self._hook is not None:
            out = self._hook(sql, self.executed)
            if out is not None:
                self._pending = out
                return
        self._pending = self._responses.pop(0) if self._responses else []

    def fetchall(self):
        res, self._pending = self._pending, None
        return res

    def fetchone(self):
        rows = self.fetchall()
        return rows[0] if rows else None


class _FakeCtx:
    def __init__(self, cur):
        self._cur = cur

    def __enter__(self):
        return self._cur

    def __exit__(self, *args):
        return False


class TestCoreSchemaAndIsolation:
    def test_table_specs_match_core_schema_yaml_1_to_1(self):
        schema = yaml.safe_load(CORE_SCHEMA_PATH.read_text(encoding="utf-8"))
        declared = schema["tables"]

        assert [t.table_name for t in mod.SOFASCORE_SILVER_TABLES] == list(declared.keys())
        assert len(mod.SOFASCORE_SILVER_TABLES) == 18
        assert len(mod.PARTITIONED_SILVER_TABLES) == 11
        assert len(mod.UNPARTITIONED_SILVER_TABLES) == 7

        for t in mod.SOFASCORE_SILVER_TABLES:
            cfg = declared[t.table_name]
            assert t.scope == cfg["scope"]
            assert t.partition_columns == tuple(cfg["partitioning"])
            assert t.natural_key == tuple(cfg["natural_key"])
            assert t.bronze_sources == tuple(cfg["sources"])
            assert (REPO_ROOT / t.sql_file).is_file(), t.sql_file
            if t.partition_columns:
                assert t.spec.bronze_partition_columns == ("season",)
                assert t.spec.partition_types == {"bronze_season": "varchar"}
            else:
                assert t.spec.bronze_partition_columns == ()

    def test_no_airflow_trino_scrapers_or_sealed_silver_tasks_imports(self):
        source = Path(mod.__file__).read_text(encoding="utf-8")
        tree = ast.parse(source)

        top_imports: list[str] = []
        for node in tree.body:
            if isinstance(node, ast.Import):
                top_imports.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                top_imports.append(node.module)
        for name in top_imports:
            assert not name.startswith("airflow")
            assert not name.startswith("trino")
            assert not name.startswith("scrapers")

        all_imports: list[str] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                all_imports.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                all_imports.append(node.module)
        for name in all_imports:
            assert name != "utils.silver_tasks"
            assert not name.endswith(".silver_tasks")
            assert not name.startswith("scrapers")


class TestAuthAndParams:
    def test_sofascore_trino_cursor_fails_closed_without_password_or_wrong_user(self, monkeypatch):
        import trino

        monkeypatch.delenv("TRINO_SRC_SOFASCORE_PASSWORD", raising=False)
        with pytest.raises(RuntimeError, match="TRINO_SRC_SOFASCORE_PASSWORD"):
            with mod.sofascore_trino_cursor():
                pass

        monkeypatch.setenv("TRINO_SRC_SOFASCORE_PASSWORD", "ss-secret")
        raw_cur = _FakeCursor(
            hook=lambda sql, _: (
                [] if sql.startswith("SET SESSION")
                else [(0,)] if "silver_core_admission_probe" in sql
                else [("airflow",)] if sql == "SELECT current_user"
                else []
            )
        )
        closed = []

        class FakeConn:
            def cursor(self):
                return raw_cur

            def close(self):
                closed.append(True)

        monkeypatch.setattr(trino.dbapi, "connect", lambda **kw: FakeConn())
        with pytest.raises(RuntimeError, match="Trino principal mismatch"):
            with mod.sofascore_trino_cursor(now=lambda: datetime(2026, 12, 24, 6, 15, tzinfo=timezone.utc)):
                pass
        assert closed == [True]

    def test_sofascore_trino_cursor_uses_src_sofascore_and_3gb_5gb_props(self, monkeypatch):
        import trino

        monkeypatch.setenv("TRINO_SRC_SOFASCORE_PASSWORD", "ss-secret")
        captured: dict[str, object] = {}
        raw_cur = _FakeCursor(
            hook=lambda sql, _: (
                [] if sql.startswith("SET SESSION")
                else [(0,)] if "silver_core_admission_probe" in sql
                else [("src_sofascore",)] if sql == "SELECT current_user"
                else [(1,)]
            )
        )

        class FakeConn:
            def cursor(self):
                return raw_cur

            def close(self):
                pass

        monkeypatch.setattr(trino.auth, "BasicAuthentication", lambda u, p: ("basic", u, p))
        monkeypatch.setattr(trino.dbapi, "connect", lambda **kw: captured.update(kw) or FakeConn())

        with mod.sofascore_trino_cursor(now=lambda: datetime(2026, 12, 24, 6, 15, tzinfo=timezone.utc)) as cur:
            cur.execute("SELECT 1")
            assert cur.fetchall() == [(1,)]

        assert captured["user"] == "src_sofascore"
        assert captured["source"] == "sofascore:silver"
        assert captured["session_properties"]["query_max_memory"] == "3GB"
        assert captured["session_properties"]["query_max_total_memory"] == "5GB"

    def test_param_validators(self):
        assert mod.normalize_bronze_seasons(None) == ()
        assert mod.normalize_bronze_seasons(["2526", "2425", "2526"]) == ("2425", "2526")
        with pytest.raises(ValueError, match="bronze_seasons"):
            mod.normalize_bronze_seasons("2526")
        with pytest.raises(ValueError, match="Invalid bronze_season"):
            mod.normalize_bronze_seasons(["2526; DROP TABLE"])
        assert mod.normalize_batch_size(None) == 10
        assert mod.normalize_batch_size(4) == 4
        with pytest.raises(ValueError, match="max_partitions_per_batch"):
            mod.normalize_batch_size(True)
        with pytest.raises(ValueError, match="max_partitions_per_batch"):
            mod.normalize_batch_size(51)
        assert mod.normalize_bool_param(None, "force_rebuild") is False
        assert mod.normalize_bool_param(True, "force_rebuild") is True
        with pytest.raises(ValueError, match="force_rebuild"):
            mod.normalize_bool_param("yes", "force_rebuild")


class TestSignalsAndTransform:
    def test_multisource_signals_and_heatmaps_timestamptz(self):
        matches_meta = mod.SOFASCORE_SILVER_TABLES_BY_NAME["sofascore_matches"]
        cur1 = _FakeCursor(
            [
                [("2425", 100, "2026-12-20 00:00:00", "b1", 2), ("2526", 200, "2026-12-24 00:00:00", "b2", 3)],
                [("2425", 100, "2026-12-20 00:00:00", "cs1", 2), ("2526", 200, "2026-12-24 00:00:00", "cs2", 3)],
            ]
        )
        sig1 = mod.fetch_partitioned_signals(cur1, matches_meta)

        # Updating only secondary source sofascore_match_capture_status changes 2526 signal hash!
        cur2 = _FakeCursor(
            [
                [("2425", 100, "2026-12-20 00:00:00", "b1", 2), ("2526", 200, "2026-12-24 00:00:00", "b2", 3)],
                [("2425", 100, "2026-12-20 00:00:00", "cs1", 2), ("2526", 201, "2026-12-24 05:00:00", "cs3", 4)],
            ]
        )
        sig2 = mod.fetch_partitioned_signals(cur2, matches_meta)
        assert sig1[("2425",)] == sig2[("2425",)]
        assert sig1[("2526",)] != sig2[("2526",)]
        assert sig2[("2526",)][1] == 200  # row count from primary events source

        hm_sql = mod.build_partitioned_signal_sql("sofascore_player_heatmaps")
        assert "AT_TIMEZONE(_ingested_at, 'UTC')" in hm_sql

    def test_run_transform_passes_full_signals_and_scoped_canary(self, monkeypatch):
        full_signals = {(f"{y:02d}{y+1:02d}",): (f"h{y}", 100 + y) for y in range(1, 63)}
        captured: dict[str, object] = {}

        fake_cur = _FakeCursor([[], []])  # CREATE SCHEMA silver, ops
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(fake_cur))
        monkeypatch.setattr(mod, "fetch_partitioned_signals", lambda cur, meta: full_signals)

        def fake_build_partitioned(cur, cfg, spec, **kw):
            captured["cfg"] = cfg
            captured["spec"] = spec
            captured["kw"] = kw
            return 1

        monkeypatch.setattr(runner, "build_partitioned_table", fake_build_partitioned)

        res = mod.run_sofascore_silver_transform(
            "sofascore_match_player_stats",
            params={"bronze_seasons": ["2526"], "max_partitions_per_batch": 10},
            dag_run=SimpleNamespace(run_id="canary__2526"),
        )
        assert res["status"] == "rebuilt"
        assert res["rebuilt_units"] == 1
        assert captured["cfg"].stage_before_delete is True
        # Heavy table caps batch size to 4 even if DAG param is 10
        assert captured["cfg"].max_partitions_per_batch == 4
        assert captured["spec"].bronze_partition_columns == ("season",)
        assert len(captured["kw"]["target_signals"]) == 62
        assert captured["kw"]["scope_keys"] == [("2526",)]
        assert captured["kw"]["force_rebuild"] is False
        assert captured["kw"]["allow_shrink"] is False


class TestReconciliationAndParity:
    def _duckdb_count(self, con: duckdb.DuckDBPyConnection, trino_sql: str) -> int:
        duck_sql = sqlglot.transpile(trino_sql, read="trino", write="duckdb")[0]
        duck_sql = duck_sql.replace("iceberg.bronze.", "bronze.")
        return int(con.execute(duck_sql).fetchone()[0])

    def test_18_table_bronze_reconciliation_sql_matches_c2_c3_templates_in_duckdb(self):
        """Execute every C2/C3 SQL template AND its Bronze reconciliation query on realistic rows."""
        base_kwargs = dict(
            season="2526",
            league="SS-17",
            source_tournament_id="17",
            source_season_id="76986",
        )
        fixtures = {
            "sofascore_schedule": [
                ss_sql.stamp_bronze({"game_id": 101, "status_type": "finished"}, **base_kwargs, batch_id="b1", ingested_at=ss_sql.T0),
                ss_sql.stamp_bronze({"game_id": 101, "status_type": "finished"}, **base_kwargs, batch_id="b2", ingested_at=ss_sql.T1),
                ss_sql.stamp_bronze({"game_id": 102, "status_type": "notstarted"}, **base_kwargs),
                ss_sql.stamp_bronze({"game_id": None, "status_type": "notstarted"}, **base_kwargs),
            ],
            "sofascore_events": [
                ss_sql.stamp_bronze({"match_id": "101", "id": 101}, **base_kwargs, batch_id="b1", ingested_at=ss_sql.T0),
                ss_sql.stamp_bronze({"match_id": None, "id": 103}, **base_kwargs),
                ss_sql.stamp_bronze({"match_id": "bad", "id": None}, **base_kwargs),
            ],
            "sofascore_match_capture_status": [
                ss_sql.stamp_bronze({"match_id": "101", "event_status": "ok", "capture_complete": True}, **base_kwargs, batch_id="cs1", ingested_at=ss_sql.T0),
                ss_sql.stamp_bronze({"match_id": "101", "event_status": "ok", "capture_complete": True}, **base_kwargs, batch_id="cs2", ingested_at=ss_sql.T1),
            ],
            "sofascore_event_participants": [
                ss_sql.stamp_bronze({"match_id": "101", "team_side": "home", "team_id": "1", "id": 1}, **base_kwargs),
                ss_sql.stamp_bronze({"match_id": "101", "team_side": " away ", "team_id": "2", "id": 2}, **base_kwargs),
                ss_sql.stamp_bronze({"match_id": "101", "team_side": "  ", "team_id": "3", "id": 3}, **base_kwargs),
            ],
            "sofascore_lineups": [
                ss_sql.stamp_bronze({"match_id": "101", "team_side": "home", "player_id": "11", "team_id": 1}, **base_kwargs),
                ss_sql.stamp_bronze({"match_id": "101", "team_side": "home", "player_id": "12", "team_id": 1}, **base_kwargs),
                ss_sql.stamp_bronze({"match_id": "101", "team_side": "away", "player_id": "bad", "team_id": 2}, **base_kwargs),
            ],
            "sofascore_event_player_stats": [
                ss_sql.stamp_bronze({"match_id": "101", "player_id": "11", "rating": 7.4}, **base_kwargs),
                ss_sql.stamp_bronze({"match_id": "999", "player_id": "88", "rating": None}, **base_kwargs),  # legacy orphan
            ],
            "sofascore_player_ratings": [
                ss_sql.stamp_bronze({"match_id": "999", "player_id": "88", "rating": 6.8}, **base_kwargs),
                ss_sql.stamp_bronze({"match_id": "555", "player_id": "77", "rating": 7.1}, **base_kwargs),  # extra rating row without stats
            ],
            "sofascore_match_stats": [
                ss_sql.stamp_bronze({"match_id": "101", "period": "ALL", "stat_group": "Match overview", "statistic_key": "ballPossession", "name": "Possession"}, **base_kwargs),
                ss_sql.stamp_bronze({"match_id": "101", "period": "ALL", "stat_group": "Match overview", "statistic_key": None, "stat_key": None, "key": None, "statistics_type": None, "stat_name": None, "name": "fallbackName"}, **base_kwargs),
                ss_sql.stamp_bronze({"match_id": "101", "period": "ALL", "stat_group": "Match overview", "statistic_key": None, "stat_key": None, "key": None, "statistics_type": None, "stat_name": None, "name": "  "}, **base_kwargs),
            ],
            "sofascore_incidents": [
                ss_sql.stamp_bronze({"match_id": "101", "incident_id": "inc-1", "incident_type": "goal"}, **base_kwargs),
                ss_sql.stamp_bronze({"match_id": "101", "incident_id": "inc-1", "incident_type": "goal"}, **base_kwargs, ingested_at=ss_sql.T1),
            ],
            "sofascore_event_shotmap": [
                ss_sql.stamp_bronze({"match_id": "101", "shot_id": "sh-1", "player_id": "11", "team_id": "1"}, **base_kwargs),
            ],
            "sofascore_venue": [
                ss_sql.stamp_bronze({"game_id": 101, "id": 5001, "name": "Stadium"}, **base_kwargs),
                ss_sql.stamp_bronze({"game_id": 101, "id": 5002, "name": "Stadium"}, **base_kwargs, ingested_at=ss_sql.T1),
            ],
            "sofascore_player_heatmaps": [
                ss_sql.stamp_bronze({"match_id": "101", "player_id": "11", "status": "ok"}, **base_kwargs, ingested_at=ss_sql.T0_UTC),
                ss_sql.stamp_bronze({"match_id": "101", "player_id": "12", "status": "empty"}, **base_kwargs, ingested_at=ss_sql.T0_UTC),
                ss_sql.stamp_bronze({"match_id": "101", "player_id": "13", "status": "not_found"}, **base_kwargs, ingested_at=ss_sql.T0_UTC),
            ],
            "sofascore_league_table": [
                ss_sql.stamp_bronze({"group": None, "team_id": None, "team": "Arsenal"}, season="2015-16", league="ENG-Premier League", source_tournament_id=None, source_season_id=None),
                ss_sql.stamp_bronze({"group": "Group A", "team_id": "42", "team": "Chelsea"}, **base_kwargs),
            ],
            "sofascore_rounds": [
                ss_sql.stamp_bronze({"round_id": "1", "round": 1}, **base_kwargs),
                ss_sql.stamp_bronze({"round_id": "qf:cup", "round": 2}, **base_kwargs),
            ],
            "sofascore_cup_trees": [
                ss_sql.stamp_bronze({"cup_tree_id": "ct-1", "node_id": "n-1"}, **base_kwargs),
            ],
            "sofascore_participants": [
                ss_sql.stamp_bronze({"team_id": "42", "id": 42, "name": "Arsenal"}, **base_kwargs),
                ss_sql.stamp_bronze({"team_id": "bad", "id": 43, "name": "Chelsea"}, **base_kwargs),
            ],
            "sofascore_player_season_stats": [
                ss_sql.stamp_bronze({"player_id": "11", "type": "overall", "goals": 5}, **base_kwargs),
                ss_sql.stamp_bronze({"player_id": "11", "type": "home", "goals": 3}, **base_kwargs, ingested_at=ss_sql.T1),
                ss_sql.stamp_bronze({"player_id": "12", "type": None, "goals": 1, "unique_tournament_id": 17, "sofascore_season_id": 61627}, season="2425", league="ENG-Premier League", source_tournament_id=None, source_season_id=None),
            ],
            "sofascore_player_profile": [
                ss_sql.stamp_bronze({"player_id": "11", "name": "Player A"}, **base_kwargs),
                ss_sql.stamp_bronze({"player_id": "bad", "name": "Bad ID"}, **base_kwargs),
            ],
            "sofascore_referee_profile": [
                ss_sql.stamp_bronze({"requested_referee_id": "701", "referee_id": "701", "name": "Ref A"}, **base_kwargs),
            ],
        }

        for meta in mod.SOFASCORE_SILVER_TABLES:
            silver_rows, _, _ = ss_sql.run_sofascore_sql(meta.table_name, fixtures)
            pk_tuples = {tuple(r[k] for k in meta.natural_key) for r in silver_rows}
            assert len(silver_rows) == len(pk_tuples), f"{meta.table_name}: duplicate PK in template output"

            con = duckdb.connect(":memory:")
            try:
                con.execute("SET TimeZone = 'UTC'")
                con.execute("CREATE SCHEMA bronze")
                for b_name in meta.bronze_sources:
                    cols = ss_sql.BRONZE_SCHEMAS[b_name]
                    ddl = ", ".join(f'"{c}" {ss_sql.BRONZE_DDL_TYPES[t]}' for c, t in cols.items())
                    con.execute(f"CREATE TABLE bronze.{b_name} ({ddl})")
                    rows = fixtures.get(b_name, [])
                    if rows:
                        col_names = list(cols.keys())
                        col_sql = ", ".join(f'"{c}"' for c in col_names)
                        marks = ", ".join("?" for _ in col_names)
                        payload = [[r.get(c) for c in col_names] for r in rows]
                        con.executemany(f"INSERT INTO bronze.{b_name} ({col_sql}) VALUES ({marks})", payload)

                bronze_sql = mod.build_bronze_reconciliation_sql(meta.table_name)
                expected_count = self._duckdb_count(con, bronze_sql)
                assert expected_count == len(silver_rows), (
                    f"{meta.table_name}: bronze recon expected {expected_count}, silver template returned {len(silver_rows)}"
                )
            finally:
                con.close()

    def test_reconcile_reports_audit_counters_and_fails_on_dq_violations(self, monkeypatch):
        def _healthy_hook(sql: str, executed: list[str]):
            if sql.startswith("SELECT COUNT_IF(bronze_season IS NULL OR bronze_season = '')"):
                return [(0,)]
            if "AS silver_rows" in sql:
                return [(10, 10, 0, 0)]
            if "AS expected_rows" in sql:
                return [(10,)]
            if "AS orphan_rows" in sql:
                return [(12600, 900)]
            if "AS player_ratings_rows" in sql:
                return [(120000, 2137, 500)]
            if "AS implausible_rows" in sql and "sofascore_matches" in sql:
                return [(2405,)]
            if "AS implausible_rows" in sql and "sofascore_schedule" in sql:
                return [(2405,)]
            if "AS ok_rows" in sql:
                return [(150000, 50000, 21500, 0)]
            return []

        cur = _FakeCursor(hook=_healthy_hook)
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur))

        res = mod.reconcile_sofascore_silver_with_bronze(
            params={"bronze_seasons": ["2526"], "max_partitions_per_batch": 10}
        )
        assert res["status"] == "success"
        assert len(res["tables"]) == 18
        assert res["audit_counters"] == {
            "legacy_orphan_player_stats": {"orphan_rows": 12600, "orphan_matches": 900},
            "player_ratings_fallback": {"event_player_stats": 120000, "player_ratings": 2137, "none": 500},
            "implausible_kickoff_dates": {"matches_implausible": 2405, "schedule_implausible": 2405},
            "heatmaps_status_breakdown": {"ok": 150000, "empty": 50000, "not_found": 21500, "other": 0},
        }

        def _bad_hook(sql: str, executed: list[str]):
            if "sofascore_matches" in sql and "AS silver_rows" in sql:
                return [(9, 8, 1, 1)]  # mismatch + dup + null pk + null created_at
            return _healthy_hook(sql, executed)

        bad_cur = _FakeCursor(hook=_bad_hook)
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(bad_cur))
        with pytest.raises(Exception, match="sofascore_matches: silver_rows=9 != expected_bronze_rows=10") as exc_info:
            mod.reconcile_sofascore_silver_with_bronze(params={"bronze_seasons": ["2526"]})
        msg = str(exc_info.value)
        assert "duplicate natural keys detected" in msg
        assert "NULL natural key" in msg
        assert "NULL _silver_created_at" in msg

    def test_reconcile_legacy_orphan_counter_scans_player_stats_seasons(self, monkeypatch):
        """Legacy orphan seasons absent from sofascore_matches must still be audited."""
        orphan_queries: list[str] = []

        def _hook(sql: str, executed: list[str]):
            if sql.startswith("SELECT DISTINCT season FROM iceberg.bronze.sofascore_event_player_stats"):
                return [("1314",), ("2526",)]
            if sql.startswith("SELECT DISTINCT bronze_season FROM iceberg.silver.sofascore_match_player_stats"):
                return [("1314",), ("2526",)]
            if sql.startswith("SELECT DISTINCT season FROM"):
                return [("2526",)]
            if sql.startswith("SELECT DISTINCT bronze_season FROM"):
                return [("2526",)]
            if sql.startswith("SELECT COUNT_IF(bronze_season IS NULL OR bronze_season = '')"):
                return [(0,)]
            if "AS silver_rows" in sql:
                return [(10, 10, 0, 0)]
            if "AS expected_rows" in sql:
                return [(10,)]
            if "AS orphan_rows" in sql:
                orphan_queries.append(sql)
                return [(42, 3)]
            if "AS player_ratings_rows" in sql:
                return [(10, 1, 0)]
            if "AS implausible_rows" in sql:
                return [(0,)]
            if "AS ok_rows" in sql:
                return [(5, 3, 2, 0)]
            return []

        cur = _FakeCursor(hook=_hook)
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur))

        res = mod.reconcile_sofascore_silver_with_bronze(params={})
        assert res["status"] == "success"
        assert orphan_queries and "'1314'" in orphan_queries[0]
        assert "m.bronze_season IN ('1314'" in orphan_queries[0]
        assert res["audit_counters"]["legacy_orphan_player_stats"] == {
            "orphan_rows": 42,
            "orphan_matches": 3,
        }

    def test_build_bronze_reconciliation_sql_watermark_and_validation(self):
        reg_sql = mod.build_bronze_reconciliation_sql(
            "sofascore_matches",
            bronze_seasons=["2526"],
            max_ingested_at_utc="2026-12-25T08:47:06.251000",
        )
        assert "_ingested_at <= TIMESTAMP '2026-12-25 08:47:06.251000'" in reg_sql

        hm_sql = mod.build_bronze_reconciliation_sql(
            "sofascore_match_player_heatmaps",
            bronze_seasons=["2526"],
            max_ingested_at_utc="2026-12-25 08:47:06.251000",
        )
        assert "CAST(AT_TIMEZONE(_ingested_at, 'UTC') AS TIMESTAMP(6)) <= TIMESTAMP '2026-12-25 08:47:06.251000'" in hm_sql

        gb_sql = mod.build_bronze_reconciliation_sql(
            "sofascore_rounds",
            max_ingested_at_utc="2026-12-25 08:46:42.913000",
        )
        assert "_ingested_at <= TIMESTAMP '2026-12-25 08:46:42.913000'" in gb_sql

        as_of_a = mod.build_bronze_reconciliation_sql(
            "sofascore_match_venues",
            bronze_seasons=["2526"],
            as_of_utc="2026-12-25T10:45:59.841000",
        )
        assert (
            "FROM iceberg.bronze.sofascore_venue FOR TIMESTAMP AS OF TIMESTAMP '2026-12-25 10:45:59.841000 UTC'"
            in as_of_a
        )
        assert "_ingested_at <=" not in as_of_a

        as_of_b = mod.build_bronze_reconciliation_sql(
            "sofascore_season_teams",
            as_of_utc="2026-12-25 10:45:48.658000",
        )
        assert (
            "FROM iceberg.bronze.sofascore_participants FOR TIMESTAMP AS OF TIMESTAMP '2026-12-25 10:45:48.658000 UTC'"
            in as_of_b
        )

        with pytest.raises(ValueError, match="Cannot specify both"):
            mod.build_bronze_reconciliation_sql(
                "sofascore_rounds",
                max_ingested_at_utc="2026-12-25 08:46:42.913000",
                as_of_utc="2026-12-25 08:46:42.913000",
            )

        with pytest.raises(ValueError, match="Invalid UTC timestamp"):
            mod.build_bronze_reconciliation_sql(
                "sofascore_rounds",
                as_of_utc="2026-12-25'; DROP TABLE x; --",
            )

    def test_reconcile_uses_time_travel_and_falls_back_when_snapshot_expired(self, monkeypatch):
        def _hook(wm_match: bool, extra_rows: bool = False, snapshot_expired: bool = False):
            def _fn(sql: str, executed: list[str]):
                if sql.startswith("SELECT COUNT_IF(bronze_season IS NULL OR bronze_season = '')"):
                    return [(0,)]
                if "FROM iceberg.silver.sofascore_rounds" in sql and "AS silver_rows" in sql:
                    return [(12, 12, 0, 0) if extra_rows else (8, 8, 0, 0)]
                if "AS silver_rows" in sql:
                    return [(10, 10, 0, 0)]
                if "AT_TIMEZONE(MIN(_silver_created_at)" in sql:
                    return [("2026-12-25 08:46:42.913000+00:00",)]
                if "FROM iceberg.bronze.sofascore_rounds" in sql and "AS expected_rows" in sql:
                    if "FOR TIMESTAMP AS OF" in sql:
                        if snapshot_expired:
                            raise RuntimeError("No valid snapshot found older than timestamp")
                        return [(8 if wm_match else 9,)]
                    if "_ingested_at <=" in sql:
                        return [(8 if wm_match else 9,)]
                    return [(10,)]
                if "AS expected_rows" in sql:
                    return [(10,)]
                if "AS orphan_rows" in sql:
                    return [(0, 0)]
                if "AS player_ratings_rows" in sql:
                    return [(10, 0, 0)]
                if "AS implausible_rows" in sql:
                    return [(0,)]
                if "AS ok_rows" in sql:
                    return [(0, 0, 0, 0)]
                return []
            return _fn

        # Primary path: Iceberg time travel reconciles concurrent DELETE+INSERT overwrites & appends
        cur_ok = _FakeCursor(hook=_hook(True))
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur_ok))
        res = mod.reconcile_sofascore_silver_with_bronze(params={"bronze_seasons": ["2526"]})
        assert res["tables"]["sofascore_rounds"]["concurrent_bronze_delta"] == 2
        assert any("FOR TIMESTAMP AS OF TIMESTAMP '2026-12-25 08:46:42.913000 UTC'" in q for q in cur_ok.executed)
        assert not any("_ingested_at <=" in q for q in cur_ok.executed)

        # Fallback path: expired Iceberg snapshot falls back cleanly to _ingested_at <= watermark
        cur_fb = _FakeCursor(hook=_hook(True, snapshot_expired=True))
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur_fb))
        res_fb = mod.reconcile_sofascore_silver_with_bronze(params={"bronze_seasons": ["2526"]})
        assert res_fb["tables"]["sofascore_rounds"]["concurrent_bronze_delta"] == 2
        assert any("FOR TIMESTAMP AS OF" in q for q in cur_fb.executed)
        assert any("_ingested_at <= TIMESTAMP '2026-12-25 08:46:42.913000'" in q for q in cur_fb.executed)

        # Mismatch at watermark still fails hard
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(_FakeCursor(hook=_hook(False))))
        with pytest.raises(Exception, match="sofascore_rounds: silver_rows=8 != expected_bronze_rows=10"):
            mod.reconcile_sofascore_silver_with_bronze(params={"bronze_seasons": ["2526"]})

        # Unrelated SQL/network errors propagate immediately without fallback
        cur_err = _FakeCursor(hook=_hook(True))
        def _boom(sql: str, executed: list[str]):
            if "FOR TIMESTAMP AS OF" in sql:
                raise RuntimeError("Trino connection reset by peer")
            return _hook(True)(sql, executed)
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(_FakeCursor(hook=_boom)))
        with pytest.raises(RuntimeError, match="Trino connection reset by peer"):
            mod.reconcile_sofascore_silver_with_bronze(params={"bronze_seasons": ["2526"]})

        # silver_rows > expected_bronze_rows fails hard
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(_FakeCursor(hook=_hook(True, extra_rows=True))))
        with pytest.raises(Exception, match="sofascore_rounds: silver_rows=12 != expected_bronze_rows=10"):
            mod.reconcile_sofascore_silver_with_bronze(params={"bronze_seasons": ["2526"]})

    def test_reconcile_brand_new_concurrent_bronze_season_uses_current_run_watermark(self, monkeypatch):
        """A brand-new Bronze season (0 Silver rows yet) ingested after transform start reconciles via current-run watermark."""
        def _make_hook(
            *,
            new_season_as_of_rows: int = 0,
            build_state_wm: str | None = "2027-01-02 06:17:54.825000",
            existing_season_silver_rows: int = 10,
            existing_season_min_created: str | None = "2026-12-25 08:46:42.913000+00:00",
            nonempty_null_wm_season: str | None = None,
        ):
            def _fn(sql: str, executed: list[str]):
                if sql.startswith("SELECT DISTINCT season FROM iceberg.bronze.sofascore_lineups"):
                    return [("1213",), ("2526",)]
                if sql.startswith("SELECT DISTINCT bronze_season FROM iceberg.silver.sofascore_match_lineups"):
                    return [("2526",)]
                if sql.startswith("SELECT DISTINCT season FROM"):
                    return [("2526",)]
                if sql.startswith("SELECT DISTINCT bronze_season FROM"):
                    return [("2526",)]
                if sql.startswith("SELECT COUNT_IF(bronze_season IS NULL OR bronze_season = '')"):
                    return [(0,)]
                if "FROM iceberg.ops.sofascore_silver_build_state" in sql:
                    return [(build_state_wm,)] if build_state_wm is not None else [(None,)]
                if "FROM iceberg.silver.sofascore_match_lineups" in sql and "AT_TIMEZONE(MIN(_silver_created_at)" in sql:
                    if "bronze_season = '1213'" in sql:
                        return [(None,)]
                    if nonempty_null_wm_season and f"bronze_season = '{nonempty_null_wm_season}'" in sql:
                        return [(None,)]
                    return [(existing_season_min_created,)]
                if "FROM iceberg.silver.sofascore_match_lineups" in sql and "AS silver_rows" in sql:
                    if "WHERE bronze_season IN ('1213', '2526')" in sql:
                        return [(existing_season_silver_rows, existing_season_silver_rows, 0, 0)]
                    if "WHERE bronze_season IN ('1213')" in sql:
                        return [(0, 0, 0, 0)]
                    if "WHERE bronze_season IN ('2526')" in sql:
                        return [(existing_season_silver_rows, existing_season_silver_rows, 0, 0)]
                if "FROM iceberg.bronze.sofascore_lineups" in sql and "AS expected_rows" in sql:
                    if "resolved_team_side" in sql:
                        return [(10,)]
                    if "season IN ('1213', '2526')" in sql:
                        return [(82,)]
                    if "season IN ('1213')" in sql:
                        if "FOR TIMESTAMP AS OF" in sql:
                            return [(new_season_as_of_rows,)]
                        return [(72,)]
                    if "season IN ('2526')" in sql:
                        return [(10,)]
                if "AS silver_rows" in sql:
                    return [(10, 10, 0, 0)]
                if "AS expected_rows" in sql:
                    return [(10,)]
                if "AS orphan_rows" in sql:
                    return [(0, 0)]
                if "AS player_ratings_rows" in sql:
                    return [(10, 0, 0)]
                if "AS implausible_rows" in sql:
                    return [(0,)]
                if "AS ok_rows" in sql:
                    return [(0, 0, 0, 0)]
                return []

            return _fn

        # 1) Airflow dag_run.get_task_instance path (works even when rebuilt_units == 0)
        ti_start = datetime(2027, 1, 2, 6, 17, 42, 556821, tzinfo=timezone.utc)
        dag_run = SimpleNamespace(
            run_id="scheduled__2027-01-01T06:15:00+00:00",
            get_task_instance=lambda tid: (
                SimpleNamespace(start_date=ti_start)
                if tid == "silver_transforms.match_lineups"
                else None
            ),
        )
        cur_ti = _FakeCursor(hook=_make_hook(new_season_as_of_rows=0, build_state_wm=None))
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur_ti))
        res_ti = mod.reconcile_sofascore_silver_with_bronze(params={}, dag_run=dag_run)
        assert res_ti["tables"]["sofascore_match_lineups"]["concurrent_bronze_delta"] == 72
        assert any(
            "FOR TIMESTAMP AS OF TIMESTAMP '2027-01-02 06:17:42.556821 UTC'" in q
            and "season IN ('1213')" in q
            for q in cur_ti.executed
        )
        assert not any("sofascore_silver_build_state" in q for q in cur_ti.executed)

        # 2) BUILD_STATE_TABLE current-run_id fallback path (standalone run_id without get_task_instance)
        cur_bs = _FakeCursor(hook=_make_hook(new_season_as_of_rows=0))
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur_bs))
        res_bs = mod.reconcile_sofascore_silver_with_bronze(
            params={},
            run_id="scheduled__2027-01-01T06:15:00+00:00",
        )
        assert res_bs["tables"]["sofascore_match_lineups"]["concurrent_bronze_delta"] == 72
        assert any(
            "sofascore_silver_build_state" in q
            and "table_name = 'sofascore_match_lineups'" in q
            and "run_id = 'scheduled__2027-01-01T06:15:00+00:00'" in q
            for q in cur_bs.executed
        )
        assert any(
            "FOR TIMESTAMP AS OF TIMESTAMP '2027-01-02 06:17:54.825000 UTC'" in q
            and "season IN ('1213')" in q
            for q in cur_bs.executed
        )

        # 3a) Fail-closed: pre-existing missing season (rows existed at watermark) MUST fail
        cur_existing = _FakeCursor(hook=_make_hook(new_season_as_of_rows=72))
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur_existing))
        with pytest.raises(Exception, match="sofascore_match_lineups: silver_rows=10 != expected_bronze_rows=82"):
            mod.reconcile_sofascore_silver_with_bronze(
                params={},
                run_id="scheduled__2027-01-01T06:15:00+00:00",
            )

        # 3b) Fail-closed: missing current-run watermark (build_state returns NULL or no run_id) MUST fail
        cur_no_wm = _FakeCursor(hook=_make_hook(new_season_as_of_rows=0, build_state_wm=None))
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur_no_wm))
        with pytest.raises(Exception, match="sofascore_match_lineups: silver_rows=10 != expected_bronze_rows=82"):
            mod.reconcile_sofascore_silver_with_bronze(
                params={},
                run_id="scheduled__2027-01-01T06:15:00+00:00",
            )

        cur_no_run_id = _FakeCursor(hook=_make_hook(new_season_as_of_rows=0))
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur_no_run_id))
        with pytest.raises(Exception, match="sofascore_match_lineups: silver_rows=10 != expected_bronze_rows=82"):
            mod.reconcile_sofascore_silver_with_bronze(params={})
        assert not any("sofascore_silver_build_state" in q for q in cur_no_run_id.executed)

        # 3c) Fail-closed: non-empty partition with NULL MIN(_silver_created_at) MUST NOT use new-season watermark
        def _nonempty_null_hook(sql: str, executed: list[str]):
            if "FROM iceberg.silver.sofascore_match_lineups" in sql and "WHERE bronze_season IN ('2526')" in sql and "AS silver_rows" in sql:
                return [(5, 5, 0, 0)]
            if "FROM iceberg.silver.sofascore_match_lineups" in sql and "WHERE bronze_season IN ('1213', '2526')" in sql and "AS silver_rows" in sql:
                return [(5, 5, 0, 0)]
            return _make_hook(
                new_season_as_of_rows=0,
                existing_season_silver_rows=5,
                nonempty_null_wm_season="2526",
            )(sql, executed)

        cur_null_wm = _FakeCursor(hook=_nonempty_null_hook)
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur_null_wm))
        with pytest.raises(Exception, match="sofascore_match_lineups: silver_rows=5 != expected_bronze_rows=82"):
            mod.reconcile_sofascore_silver_with_bronze(params={}, dag_run=dag_run)
        assert not any(
            "FOR TIMESTAMP AS OF" in q and "season IN ('2526')" in q
            for q in cur_null_wm.executed
        )


class TestRevisionLog:
    def test_revision_log_idempotency_and_scoped_canary(self, monkeypatch):
        cur1 = _FakeCursor(
            [
                [], [],  # schemas
                [], [],  # snapshot + revision_log DDL
                [(0,)],  # already_snapshotted == 0
                [],      # DELETE prior attempt revisions
                [],      # INSERT diffs
                [],      # CREATE OR REPLACE snapshot
                [(4,)],  # COUNT revisions
                [(861000,)],  # COUNT snapshot
            ]
        )
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur1))
        out1 = mod.record_sofascore_revision_log(
            params={}, dag_run=SimpleNamespace(run_id="scheduled__2026-12-24")
        )
        assert out1 == {
            "status": "success",
            "dag_run_id": "scheduled__2026-12-24",
            "revisions_logged": 4,
            "snapshot_rows": 861000,
            "bronze_seasons": [],
        }
        assert any(
            s.startswith("CREATE OR REPLACE TABLE iceberg.ops.sofascore_match_snapshot")
            for s in cur1.executed
        )

        # Retry after snapshot commit preserves Attempt 1 revision rows.
        cur2 = _FakeCursor(
            [
                [], [], [], [],
                [(861000,)],  # already_snapshotted > 0
                [(4,)],
                [(861000,)],
            ]
        )
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur2))
        out2 = mod.record_sofascore_revision_log(
            params={}, dag_run=SimpleNamespace(run_id="scheduled__2026-12-24")
        )
        assert out2["revisions_logged"] == 4
        assert not any("DELETE FROM" in s for s in cur2.executed)
        assert not any("INSERT INTO" in s for s in cur2.executed)

        # Scoped canary preserves out-of-scope snapshot rows atomically via __stage.
        cur3 = _FakeCursor(
            [
                [], [], [], [],
                [(0,)],
                [], [],
                [],  # DROP stage
                [],  # CREATE stage
                [],  # CREATE OR REPLACE snapshot
                [],  # finally DROP stage
                [(2,)],
                [(1500,)],
            ]
        )
        monkeypatch.setattr(mod, "sofascore_trino_cursor", lambda **kw: _FakeCtx(cur3))
        out3 = mod.record_sofascore_revision_log(
            params={"bronze_seasons": ["2526"]}, run_id="canary__2526"
        )
        assert out3["bronze_seasons"] == ["2526"]
        assert any(
            s.startswith("CREATE TABLE iceberg.ops.sofascore_match_snapshot__stage")
            and "WHERE bronze_season NOT IN ('2526')" in s
            and "WHERE bronze_season IN ('2526')" in s
            for s in cur3.executed
        )

    def test_revision_log_sql_executes_in_duckdb_with_date_score_status_diffs(self):
        con = duckdb.connect(":memory:")
        try:
            con.execute("CREATE SCHEMA silver")
            con.execute("CREATE SCHEMA ops")
            con.execute(
                """
                CREATE TABLE silver.sofascore_matches (
                    bronze_season VARCHAR,
                    match_id BIGINT,
                    match_date DATE,
                    kickoff_at_utc TIMESTAMP,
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
                    away_score_penalties INTEGER
                )
                """
            )
            snap_ddl = sqlglot.transpile(
                mod.match_snapshot_ddl(), read="trino", write="duckdb"
            )[0].replace("iceberg.ops.", "ops.").replace("WITH (format = 'PARQUET')", "")
            rev_ddl = sqlglot.transpile(
                mod.match_revision_log_ddl(), read="trino", write="duckdb"
            )[0].replace("iceberg.ops.", "ops.").replace("WITH (format = 'PARQUET')", "")
            con.execute(snap_ddl)
            con.execute(rev_ddl)

            con.execute(
                """
                INSERT INTO ops.sofascore_match_snapshot VALUES
                ('2526', 1, DATE '2026-08-15', TIMESTAMP '2026-08-15 14:00:00', 100, 'finished', 'Ended', 1, false, 2, 1, 2, 1, 2, 1, NULL, NULL, 'dr0', CURRENT_TIMESTAMP),
                ('2526', 2, DATE '2026-08-16', TIMESTAMP '2026-08-16 14:00:00', 0, 'notstarted', 'Not started', NULL, false, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'dr0', CURRENT_TIMESTAMP),
                ('2526', 3, DATE '2026-08-17', TIMESTAMP '2026-08-17 14:00:00', 100, 'finished', 'Ended', 1, false, 1, 0, 1, 0, 1, 0, NULL, NULL, 'dr0', CURRENT_TIMESTAMP),
                ('2526', 4, DATE '2026-08-18', TIMESTAMP '2026-08-18 14:00:00', 60, 'postponed', 'Postponed', NULL, false, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'dr0', CURRENT_TIMESTAMP),
                ('2526', 5, DATE '2026-08-19', TIMESTAMP '2026-08-19 14:00:00', 0, 'notstarted', 'Not started', NULL, false, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'dr0', CURRENT_TIMESTAMP)
                """
            )
            con.execute(
                """
                INSERT INTO silver.sofascore_matches VALUES
                ('2526', 1, DATE '2026-08-15', TIMESTAMP '2026-08-15 14:00:00', 100, 'finished', 'Ended', 1, false, 2, 1, 2, 1, 2, 1, NULL, NULL),
                ('2526', 2, DATE '2026-08-22', TIMESTAMP '2026-08-22 15:00:00', 0, 'notstarted', 'Not started', NULL, false, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                ('2526', 3, DATE '2026-08-17', TIMESTAMP '2026-08-17 14:00:00', 100, 'finished', 'Ended', 1, false, 2, 0, 2, 0, 2, 0, NULL, NULL),
                ('2526', 4, DATE '2026-08-18', TIMESTAMP '2026-08-18 14:00:00', 70, 'canceled', 'Canceled', NULL, false, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
                ('2526', 5, DATE '2026-08-25', TIMESTAMP '2026-08-25 18:00:00', 100, 'finished', 'Ended', 2, true, 0, 3, 0, 3, 0, 3, NULL, NULL)
                """
            )

            insert_sql = (
                sqlglot.transpile(
                    mod.build_revision_log_insert_sql(dag_run_id="dr1"),
                    read="trino",
                    write="duckdb",
                )[0]
                .replace("iceberg.ops.", "ops.")
                .replace("iceberg.silver.", "silver.")
            )
            con.execute(insert_sql)

            rows = con.execute(
                "SELECT match_id, change_kind FROM ops.sofascore_match_revision_log ORDER BY match_id"
            ).fetchall()
            assert rows == [
                (2, "date_changed"),
                (3, "score_changed"),
                (4, "status_changed"),
                (5, "date_and_score_and_status_changed"),
            ]
        finally:
            con.close()

    def test_sql_templates_avoid_trino_invalid_bigint_literal_overflow(self) -> None:
        bare_overflow = re.compile(r"(?<![.\d])9223372036854775808(?![.\d])")
        sql_dir = REPO_ROOT / "dags" / "sql" / "silver"
        offenders: list[str] = []
        for path in sorted(sql_dir.glob("sofascore_*.sql*")):
            text = path.read_text(encoding="utf-8")
            if bare_overflow.search(text):
                offenders.append(path.name)
        assert offenders == []
