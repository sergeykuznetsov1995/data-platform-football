"""Offline unit & DuckDB parity tests for ``dags/utils/whoscored_silver_tasks.py`` (#2867)."""

from __future__ import annotations

import ast
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest
import sqlglot
import yaml

import utils.silver_core_runner as runner
import utils.whoscored_silver_tasks as mod

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
CORE_SCHEMA_PATH = (
    REPO_ROOT / "configs" / "medallion" / "whoscored_silver" / "core_schema.yaml"
)
BRONZE_FIXTURE_PATH = REPO_ROOT / "tests" / "fixtures" / "bronze_schemas.json"
SQL_TEST_DIR = REPO_ROOT / "tests" / "unit" / "sql"
if str(SQL_TEST_DIR) not in sys.path:
    sys.path.insert(0, str(SQL_TEST_DIR))

import _whoscored_silver_c2_sql as ws_c2  # noqa: E402
import _whoscored_silver_c3_sql as ws_c3  # noqa: E402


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


def _strip_catalog(sql: str) -> str:
    return (
        sql.replace("iceberg.bronze.", "bronze.")
        .replace("iceberg.silver.", "silver.")
        .replace("iceberg.ops.", "ops.")
    )


def _materialize_duckdb(con: duckdb.DuckDBPyConnection, table_rows: dict[str, list[dict]]) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    con.execute("CREATE SCHEMA IF NOT EXISTS silver")
    con.execute("CREATE SCHEMA IF NOT EXISTS ops")
    fixture_tables = json.loads(BRONZE_FIXTURE_PATH.read_text(encoding="utf-8"))["tables"]
    bronze_schemas = {
        fqn.removeprefix("bronze."): {col: dtype.lower() for col, dtype in meta["columns"].items()}
        for fqn, meta in fixture_tables.items()
        if fqn.startswith("bronze.whoscored_")
    }
    for tbl, rows in table_rows.items():
        if tbl in bronze_schemas:
            schema_cols = bronze_schemas[tbl]
            col_defs = ", ".join(
                f'"{col}" {ws_c2.BRONZE_DDL_TYPES[dtype]}'
                for col, dtype in schema_cols.items()
            )
            con.execute(f"CREATE OR REPLACE TABLE bronze.{tbl} ({col_defs})")
            if rows:
                cols = list(schema_cols.keys())
                placeholders = ", ".join("?" for _ in cols)
                quoted = ", ".join(f'"{c}"' for c in cols)
                con.executemany(
                    f"INSERT INTO bronze.{tbl} ({quoted}) VALUES ({placeholders})",
                    [tuple(r.get(c) for c in cols) for r in rows],
                )


def _transpile_trino_to_duckdb(sql: str) -> str:
    duck_sql = sqlglot.transpile(sql, read="trino", write="duckdb")[0]
    duck_sql = duck_sql.replace("FROM_UTF8", "CAST")
    return _strip_catalog(duck_sql)


def _create_ws2_slice_in_duckdb(con: duckdb.DuckDBPyConnection, run_id: str = "run__1") -> None:
    sql = mod.build_ws2_latest_slice_sql(run_id)
    duck_sql = _transpile_trino_to_duckdb(sql)
    duck_sql = duck_sql.replace("WITH (format = 'PARQUET')", "").replace("WITH (format='PARQUET')", "")
    con.execute(duck_sql)


def _run_duckdb_rows(con: duckdb.DuckDBPyConnection, sql: str) -> tuple[list[str], list[tuple]]:
    rel = con.execute(_transpile_trino_to_duckdb(sql))
    cols = [d[0] for d in rel.description]
    rows = rel.fetchall()
    return cols, rows


class TestCoreSchemaAndIsolation:
    def test_table_specs_match_core_schema_yaml_1_to_1_and_wave_caps(self):
        schema = yaml.safe_load(CORE_SCHEMA_PATH.read_text(encoding="utf-8"))
        declared = schema["tables"]

        assert [t.table_name for t in mod.WHOSCORED_SILVER_TABLES] == list(declared.keys())
        assert len(mod.WHOSCORED_SILVER_TABLES) == 22
        assert len(mod.PARTITIONED_SILVER_TABLES) == 12
        assert len(mod.UNPARTITIONED_SILVER_TABLES) == 10

        for t in mod.WHOSCORED_SILVER_TABLES:
            cfg = declared[t.table_name]
            assert t.scope == cfg["scope"]
            assert t.partition_columns == tuple(cfg["partitioning"])
            assert t.natural_key == tuple(cfg["natural_key"])
            assert t.bronze_sources == tuple(cfg["sources"])
            assert (REPO_ROOT / t.sql_file).is_file(), t.sql_file
            if t.partition_columns:
                assert t.spec.bronze_partition_columns == ("league", "season")
                assert t.spec.partition_types == {"league": "varchar", "season": "varchar"}
                if t.table_name in mod.HEAVY_SILVER_TABLES:
                    assert t.max_batch_cap == 1
                else:
                    assert 15 <= t.max_batch_cap <= 20
            else:
                assert t.spec.bronze_partition_columns == ()

        assert mod.HEAVY_SILVER_TABLES == frozenset(
            {
                "whoscored_match_events",
                "whoscored_player_match_stats",
                "whoscored_team_match_stats",
            }
        )

        # Ensure whoscored_player_characteristics.position (BIGINT) is NOT in varchar_non_empty_key_cols
        pc = mod.WHOSCORED_SILVER_TABLES_BY_NAME["whoscored_player_characteristics"]
        assert pc.varchar_non_empty_key_cols == ("kind", "name")
        # Ensure preview_sections allows '' sentinel on source & heading per C1/C2
        ps = mod.WHOSCORED_SILVER_TABLES_BY_NAME["whoscored_preview_sections"]
        assert ps.varchar_non_empty_key_cols == ("league", "season", "section_type")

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

    def test_python_311_syntax_compatibility(self):
        # Live airflow-scheduler runs Python 3.11 (no PEP 701 backslashes in f-strings).
        for rel in (
            "dags/utils/whoscored_silver_tasks.py",
            "dags/dag_transform_whoscored_silver.py",
        ):
            path = REPO_ROOT / rel
            ast.parse(path.read_text(encoding="utf-8"), filename=rel, feature_version=(3, 11))


class TestAuthAndParams:
    def test_whoscored_trino_cursor_fails_closed_without_password_or_wrong_user(self, monkeypatch):
        import trino

        monkeypatch.delenv("TRINO_SRC_WHOSCORED_PASSWORD", raising=False)
        with pytest.raises(RuntimeError, match="TRINO_SRC_WHOSCORED_PASSWORD"):
            with mod.whoscored_trino_cursor():
                pass

        monkeypatch.setenv("TRINO_SRC_WHOSCORED_PASSWORD", "ws-secret")
        raw_cur = _FakeCursor(
            hook=lambda sql, _: (
                []
                if sql.startswith("SET SESSION")
                else [(0,)]
                if "silver_core_admission_probe" in sql
                else [("airflow",)]
                if sql == "SELECT current_user"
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
            with mod.whoscored_trino_cursor(
                now=lambda: datetime(2026, 12, 25, 7, 45, tzinfo=timezone.utc)
            ):
                pass
        assert closed == [True]

    def test_whoscored_trino_cursor_uses_src_whoscored_and_3gb_5gb_props(self, monkeypatch):
        import trino

        monkeypatch.setenv("TRINO_SRC_WHOSCORED_PASSWORD", "ws-secret")
        captured: dict[str, object] = {}
        raw_cur = _FakeCursor(
            hook=lambda sql, _: (
                []
                if sql.startswith("SET SESSION")
                else [(0,)]
                if "silver_core_admission_probe" in sql
                else [("src_whoscored",)]
                if sql == "SELECT current_user"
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

        with mod.whoscored_trino_cursor(
            now=lambda: datetime(2026, 12, 25, 7, 45, tzinfo=timezone.utc)
        ) as cur:
            cur.execute("SELECT 1")
            assert cur.fetchall() == [(1,)]

        assert captured["user"] == "src_whoscored"
        assert captured["source"] == "whoscored:silver"
        assert captured["session_properties"]["query_max_memory"] == "3GB"
        assert captured["session_properties"]["query_max_total_memory"] == "5GB"

    def test_param_validators(self):
        assert mod.normalize_leagues(None) == ()
        assert mod.normalize_leagues(
            ["ENG-Premier League", "TUR-Süper Lig", "GER-2. Bundesliga", "ENG-Premier League"]
        ) == ("ENG-Premier League", "GER-2. Bundesliga", "TUR-Süper Lig")
        with pytest.raises(ValueError, match="leagues"):
            mod.normalize_leagues("ENG-Premier League")
        with pytest.raises(ValueError, match="Invalid league"):
            mod.normalize_leagues(["ENG-Premier League; DROP TABLE x"])
        with pytest.raises(ValueError, match="Invalid league"):
            mod.normalize_leagues(["ENG-Premier' League"])

        assert mod.normalize_seasons(None) == ()
        assert mod.normalize_seasons(["2526", "2425", "2526"]) == ("2425", "2526")
        with pytest.raises(ValueError, match="Invalid season"):
            mod.normalize_seasons(["2526; DROP TABLE"])

        assert mod.normalize_batch_size(None) == 20
        assert mod.normalize_batch_size(1) == 1
        with pytest.raises(ValueError, match="max_partitions_per_batch"):
            mod.normalize_batch_size(True)
        with pytest.raises(ValueError, match="max_partitions_per_batch"):
            mod.normalize_batch_size(51)

        assert mod.normalize_bool_param(None, "use_game_id_buckets") is False
        assert mod.normalize_bool_param(True, "use_game_id_buckets") is True
        with pytest.raises(ValueError, match="use_game_id_buckets"):
            mod.normalize_bool_param("yes", "use_game_id_buckets")


class TestWs2SliceAndSignals:
    def test_prepare_and_ensure_ws2_slice_reuse(self, monkeypatch):
        fake_cur = _FakeCursor(
            hook=lambda sql, _: (
                [(123, 14)]
                if "COUNT(DISTINCT ROW(league, season))" in sql
                else []
            )
        )
        monkeypatch.setattr(mod, "whoscored_trino_cursor", lambda **kw: _FakeCtx(fake_cur))
        out = mod.prepare_ws2_batch_slice(dag_run=SimpleNamespace(run_id="run__abc"))
        assert out == {
            "slice_table": mod.WS2_LATEST_SLICE_TABLE,
            "run_id": "run__abc",
            "game_count": 123,
            "partition_count": 14,
        }
        assert any(
            "CREATE OR REPLACE TABLE iceberg.ops.whoscored_silver_ws2_latest_slice" in s
            for s in fake_cur.executed
        )

        # Already exists for same run_id -> reuse without rebuilding
        cur_reuse = _FakeCursor(
            hook=lambda sql, _: (
                [("whoscored_silver_ws2_latest_slice",)]
                if "information_schema.tables" in sql
                else [(123,)]
                if "slice_run_id = 'run__abc'" in sql
                else []
            )
        )
        mod._ensure_ws2_slice_for_run(cur_reuse, "run__abc")
        assert not any("CREATE OR REPLACE TABLE" in s for s in cur_reuse.executed)

        # Stale slice -> rebuilds once
        cur_stale = _FakeCursor(
            hook=lambda sql, _: (
                [("whoscored_silver_ws2_latest_slice",)]
                if "information_schema.tables" in sql
                else [(0,)]
                if "slice_run_id = 'run__new'" in sql
                else []
            )
        )
        mod._ensure_ws2_slice_for_run(cur_stale, "run__new")
        assert any("CREATE OR REPLACE TABLE" in s for s in cur_stale.executed)

    def test_ws2_signals_include_batch_hash_and_detect_incomplete_manifest(self):
        matches_meta = mod.WHOSCORED_SILVER_TABLES_BY_NAME["whoscored_matches"]
        sig_sql = mod.build_ws2_slice_signal_sql(matches_meta)
        assert "CHECKSUM(" in sig_sql
        assert "ws2_batches_hash" in sig_sql
        assert "payload_sha256" in sig_sql
        assert "parser_version" in sig_sql
        assert "'<NULL>'" in sig_sql

        cur1 = _FakeCursor(
            [
                [("ENG-Premier League", "2526", 10, 10, 10, "2026-12-25 00:00:00", "ws2-10", "aaa", 1)],
                [("ENG-Premier League", "2526", 1, 380, 1, "2026-12-25 00:00:00", "wss2-1", "s1")],
            ]
        )
        b1 = mod.fetch_partitioned_signals(cur1, matches_meta)
        assert b1.manifest_complete is True

        # Single ws2 batch hash change marks partition dirty even with same counts/timestamps.
        cur2 = _FakeCursor(
            [
                [("ENG-Premier League", "2526", 10, 10, 10, "2026-12-25 00:00:00", "ws2-10", "bbb", 1)],
                [("ENG-Premier League", "2526", 1, 380, 1, "2026-12-25 00:00:00", "wss2-1", "s1")],
            ]
        )
        b2 = mod.fetch_partitioned_signals(cur2, matches_meta)
        assert b1.signals[("ENG-Premier League", "2526")] != b2.signals[("ENG-Premier League", "2526")]

        # Non-full slice flag marks manifest incomplete.
        cur_inc = _FakeCursor(
            [
                [("ENG-Premier League", "2526", 5, 5, 5, "2026-12-25 00:00:00", "ws2-5", "aaa", 0)],
                [("ENG-Premier League", "2526", 1, 380, 1, "2026-12-25 00:00:00", "wss2-1", "s1")],
            ]
        )
        b_inc = mod.fetch_partitioned_signals(cur_inc, matches_meta)
        assert b_inc.manifest_complete is False
        assert "non-full" in (b_inc.incomplete_reason or "")

        # Empty schedule scope signal marks matches incomplete.
        cur_no_sched = _FakeCursor(
            [
                [("ENG-Premier League", "2526", 5, 5, 5, "2026-12-25 00:00:00", "ws2-5", "aaa", 1)],
                [],
            ]
        )
        b_ns = mod.fetch_partitioned_signals(cur_no_sched, matches_meta)
        assert b_ns.manifest_complete is False
        assert "schedule" in (b_ns.incomplete_reason or "")

    def test_duckdb_ws2_slice_rewrite_matches_c2_current_views_100_percent(self):
        t0 = datetime(2026, 12, 24, 10, 0, 0)
        t1 = datetime(2026, 12, 24, 11, 0, 0)
        manifest = [
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "batch_id": "ws2-new",
                "state": "success",
                "raw_uri": "s3://raw/1001-new",
                "is_opta": True,
                "is_final": True,
                "dataset_statuses_json": json.dumps(
                    {
                        "events": "available",
                        "lineups": "available",
                        "formations": "available",
                        "substitutions": "available",
                        "player_match_stats": "available",
                        "team_match_stats": "available",
                    }
                ),
                "entity_counts_json": "{}",
                "parser_version": "whoscored-parser-v9",
                "payload_sha256": "sha-new",
                "completed_at": t1,
                "fetched_at": t1,
                "_ingested_at": t1,
                "_batch_id": "mb2",
            },
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "batch_id": "ws2-old",
                "state": "success",
                "raw_uri": "s3://raw/1001-old",
                "is_opta": False,
                "is_final": False,
                "dataset_statuses_json": "{}",
                "entity_counts_json": "{}",
                "parser_version": "whoscored-parser-v8",
                "payload_sha256": "sha-old",
                "completed_at": t0,
                "fetched_at": t0,
                "_ingested_at": t0,
                "_batch_id": "mb1",
            },
        ]
        sched = [
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "region_id": 252,
                "tournament_id": 2,
                "source_season_id": 100,
                "stage_id": 200,
                "_scope_batch_id": "wss2-1",
                "_batch_id": "sb1",
                "_ingested_at": t1,
            }
        ]
        matches_rows = [
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "game": "2026-12-24 A-B",
                "home_score": 2,
                "away_score": 1,
                "status": "FT",
                "status_code": 6,
                "_game_batch_id": "ws2-new",
                "_batch_id": "gb2",
                "_ingested_at": t1,
                "_payload_sha256": "sha-new",
                "_parser_version": "whoscored-parser-v9",
            },
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "game": "2026-12-24 A-B",
                "home_score": 1,
                "away_score": 1,
                "status": "LIVE",
                "status_code": 2,
                "_game_batch_id": "ws2-old",
                "_batch_id": "gb1",
                "_ingested_at": t0,
                "_payload_sha256": "sha-old",
                "_parser_version": "whoscored-parser-v8",
            },
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1002,
                "game": "legacy",
                "_game_batch_id": None,
                "_batch_id": "legacy",
                "_ingested_at": t0,
            },
        ]
        formations = [
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "team_id": 10,
                "formation_index": 0,
                "formation_name": "433",
                "_game_batch_id": "ws2-new",
                "_batch_id": "gb2",
                "_ingested_at": t1,
            },
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "team_id": 10,
                "formation_index": 0,
                "formation_name": "442",
                "_game_batch_id": "ws2-old",
                "_batch_id": "gb1",
                "_ingested_at": t0,
            },
        ]
        lineups = [
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "player_id": 501,
                "shirt_no": 9.0,
                "minutes_played": 90.0,
                "_game_batch_id": "ws2-new",
                "_batch_id": "gb2",
                "_ingested_at": t1,
            }
        ]
        subs = [
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "team_id": 10,
                "player_id": 501,
                "expanded_minute": 70,
                "action": "off",
                "_game_batch_id": "ws2-new",
                "_batch_id": "gb2",
                "_ingested_at": t1,
            }
        ]
        events = [
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "source_event_id": 777,
                "team_event_id": None,
                "type": "OffsideGiven",
                "_game_batch_id": "ws2-new",
                "_batch_id": "gb2",
                "_ingested_at": t1,
            }
        ]
        pms = [
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "player_id": 501,
                "category": "shotsTotal",
                "minute": 12,
                "numeric_value": 1.0,
                "_game_batch_id": "ws2-new",
                "_batch_id": "gb2",
                "_ingested_at": t1,
            }
        ]
        tms = [
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "side": "home",
                "category": "shotZones",
                "subcategory": "box",
                "stat": "left",
                "minute": None,
                "numeric_value": 2.0,
                "_game_batch_id": "ws2-new",
                "_batch_id": "gb2",
                "_ingested_at": t1,
            },
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 1001,
                "side": "home",
                "category": "minutesWithStats",
                "subcategory": None,
                "stat": "15",
                "minute": None,
                "numeric_value": 1.0,
                "_game_batch_id": "ws2-new",
                "_batch_id": "gb2",
                "_ingested_at": t1,
            },
        ]

        con = duckdb.connect(":memory:")
        _materialize_duckdb(
            con,
            {
                "whoscored_match_ingest_manifest": manifest,
                "whoscored_schedule_current": sched,
                "whoscored_matches": matches_rows,
                "whoscored_matches_current": [r for r in matches_rows if r["_game_batch_id"] != "ws2-old"],
                "whoscored_formations": formations,
                "whoscored_formations_current": [formations[0]],
                "whoscored_lineups": lineups,
                "whoscored_lineups_current": lineups,
                "whoscored_substitutions": subs,
                "whoscored_substitutions_current": subs,
                "whoscored_events": events,
                "whoscored_events_current": events,
                "whoscored_player_match_stats": pms,
                "whoscored_player_match_stats_current": pms,
                "whoscored_team_match_stats": tms,
                "whoscored_team_match_stats_current": tms,
            },
        )
        _create_ws2_slice_in_duckdb(con, run_id="run__equiv")

        ws2_tables = [
            "whoscored_matches",
            "whoscored_match_formations",
            "whoscored_match_lineups",
            "whoscored_match_substitutions",
            "whoscored_match_events",
            "whoscored_player_match_stats",
            "whoscored_team_match_stats",
        ]
        for tname in ws2_tables:
            spec = mod.WHOSCORED_SILVER_TABLES_BY_NAME[tname].spec
            base_sql = mod.render_whoscored_silver_sql(
                spec,
                partition_scope="league = 'ENG-Premier League' AND season = '2526'",
                ws2_slice_table=None,
            )
            sliced_sql = mod.render_whoscored_silver_sql(
                spec,
                partition_scope="league = 'ENG-Premier League' AND season = '2526'",
                ws2_slice_table=mod.WS2_LATEST_SLICE_TABLE,
            )
            assert "_current" not in sliced_sql.replace("whoscored_schedule_current", "")
            assert "whoscored_match_ingest_manifest" not in sliced_sql
            base_cols, base_rows = _run_duckdb_rows(con, base_sql)
            slice_cols, slice_rows = _run_duckdb_rows(con, sliced_sql)
            assert slice_cols == base_cols, tname
            assert sorted(slice_rows) == sorted(base_rows), tname
            assert len(slice_rows) > 0, tname


class TestWaveSizingStateInvalidationAndPlanB:
    def test_heavy_wave_cap_is_1_and_light_wave_cap_is_20(self, monkeypatch):
        captured_batches: dict[str, int] = {}
        fake_cur = _FakeCursor()
        monkeypatch.setattr(mod, "whoscored_trino_cursor", lambda **kw: _FakeCtx(fake_cur))
        monkeypatch.setattr(mod, "_ensure_ws2_slice_for_run", lambda cur, rid: None)
        monkeypatch.setattr(
            mod,
            "fetch_partitioned_signals",
            lambda cur, meta: mod.PartitionedSignalBundle(
                signals={("ENG-Premier League", "2526"): ("h1", 10)},
                manifest_complete=True,
            ),
        )

        def fake_build(cur, cfg, spec, **kw):
            captured_batches[spec.table_name] = cfg.max_partitions_per_batch
            return {
                "rebuilt_units": 1,
                "dropped_gone_partitions": 0,
                "skipped_gone_partitions": 0,
                "plan_b_partitions": [],
                "manifest_complete": True,
            }

        monkeypatch.setattr(mod, "build_whoscored_partitioned_table", fake_build)

        for tbl in (
            "whoscored_match_events",
            "whoscored_player_match_stats",
            "whoscored_team_match_stats",
            "whoscored_match_lineups",
            "whoscored_schedule",
        ):
            mod.run_whoscored_silver_transform(
                tbl,
                params={"max_partitions_per_batch": 20},
                dag_run=SimpleNamespace(run_id="r1"),
            )

        assert captured_batches["whoscored_match_events"] == 1
        assert captured_batches["whoscored_player_match_stats"] == 1
        assert captured_batches["whoscored_team_match_stats"] == 1
        assert captured_batches["whoscored_match_lineups"] == 20
        assert captured_batches["whoscored_schedule"] == 20

    def test_stage_before_delete_invalidates_build_state_before_delete_and_recovers_crash(self):
        spec = mod.WHOSCORED_SILVER_TABLES_BY_NAME["whoscored_match_lineups"].spec
        cfg = mod._build_source_config(max_batch=20)
        sql_sha = runner.template_sha(cfg.sql_dir / spec.sql_file)
        pkey = ("ENG-Premier League", "2526")
        encoded_pkey = runner.encode_partition_key(pkey)
        bundle = mod.PartitionedSignalBundle(
            signals={pkey: ("sig-new", 100)},
            manifest_complete=True,
        )

        # Verify happy-path ordering: CREATE stage -> DELETE build_state -> DELETE silver -> INSERT silver -> INSERT build_state -> DROP stage
        cur = _FakeCursor(
            hook=lambda sql, _: (
                [("whoscored_match_lineups",)]
                if "information_schema.tables" in sql
                else [("league", "varchar"), ("season", "varchar")]
                if "information_schema.columns" in sql
                else [(encoded_pkey, "sig-old", 100, sql_sha)]
                if sql.startswith("SELECT partition_key, signal_hash")
                else [("ENG-Premier League", "2526", 100)]
                if "GROUP BY league, season" in sql
                else []
            )
        )
        out = mod.build_whoscored_partitioned_table(
            cur,
            cfg,
            spec,
            render_sql=lambda s, **kw: "SELECT 'ENG-Premier League' AS league, '2526' AS season",
            signal_bundle=bundle,
            run_id="run__order",
        )
        assert out["rebuilt_units"] == 1

        idx_stage = next(i for i, s in enumerate(cur.executed) if "CREATE TABLE iceberg.silver.whoscored_match_lineups_stage" in s)
        idx_state_del = next(i for i, s in enumerate(cur.executed) if "DELETE FROM iceberg.ops.whoscored_silver_build_state" in s)
        idx_live_del = next(i for i, s in enumerate(cur.executed) if "DELETE FROM iceberg.silver.whoscored_match_lineups\nWHERE" in s)
        idx_live_ins = next(i for i, s in enumerate(cur.executed) if "INSERT INTO iceberg.silver.whoscored_match_lineups\nSELECT *" in s)
        idx_state_ins = next(i for i, s in enumerate(cur.executed) if "INSERT INTO iceberg.ops.whoscored_silver_build_state" in s)
        idx_drop = max(i for i, s in enumerate(cur.executed) if "DROP TABLE IF EXISTS iceberg.silver.whoscored_match_lineups_stage" in s)

        assert idx_stage < idx_state_del < idx_live_del < idx_live_ins < idx_state_ins < idx_drop

        # Simulate crash between DELETE and INSERT -> build_state stays invalidated!
        persisted_state: dict[str, tuple[str, int, str]] = {encoded_pkey: ("sig-old", 100, sql_sha)}
        crashed = [False]

        def crash_hook(sql: str, _):
            if "information_schema.tables" in sql:
                return [("whoscored_match_lineups",)]
            if "information_schema.columns" in sql:
                return [("league", "varchar"), ("season", "varchar")]
            if sql.startswith("SELECT partition_key, signal_hash"):
                return [(k, v[0], v[1], v[2]) for k, v in persisted_state.items()]
            if "DELETE FROM iceberg.ops.whoscored_silver_build_state" in sql:
                persisted_state.clear()
                return []
            if "INSERT INTO iceberg.silver.whoscored_match_lineups\nSELECT *" in sql and not crashed[0]:
                crashed[0] = True
                raise RuntimeError("network reset between DELETE and INSERT")
            if "INSERT INTO iceberg.ops.whoscored_silver_build_state" in sql:
                persisted_state[encoded_pkey] = ("sig-new", 100, sql_sha)
                return []
            if "GROUP BY league, season" in sql:
                return [("ENG-Premier League", "2526", 100)]
            return []

        cur_crash = _FakeCursor(hook=crash_hook)
        with pytest.raises(RuntimeError, match="network reset"):
            mod.build_whoscored_partitioned_table(
                cur_crash,
                cfg,
                spec,
                render_sql=lambda s, **kw: "SELECT 'ENG-Premier League' AS league, '2526' AS season",
                signal_bundle=bundle,
                run_id="run__crash",
            )
        # Crucially, build_state was cleared BEFORE DELETE!
        assert persisted_state == {}

        # Next run with force_rebuild=False MUST rebuild the emptied partition!
        cur_retry = _FakeCursor(hook=crash_hook)
        out_retry = mod.build_whoscored_partitioned_table(
            cur_retry,
            cfg,
            spec,
            render_sql=lambda s, **kw: "SELECT 'ENG-Premier League' AS league, '2526' AS season",
            signal_bundle=bundle,
            run_id="run__retry",
            force_rebuild=False,
        )
        assert out_retry["rebuilt_units"] == 1
        assert persisted_state == {encoded_pkey: ("sig-new", 100, sql_sha)}

    def test_completeness_guard_and_incomplete_manifest_forbid_auto_drop(self):
        spec = mod.WHOSCORED_SILVER_TABLES_BY_NAME["whoscored_match_lineups"].spec
        cfg = mod._build_source_config(max_batch=20)
        sql_sha = runner.template_sha(cfg.sql_dir / spec.sql_file)
        p1 = ("ENG-Premier League", "2526")
        p2 = ("ESP-La Liga", "2526")

        # 1) Completeness guard refuses < 95% stage
        def shrink_hook(sql: str, _):
            if "information_schema.tables" in sql:
                return [("whoscored_match_lineups",)]
            if "information_schema.columns" in sql:
                return [("league", "varchar"), ("season", "varchar")]
            if sql.startswith("SELECT partition_key, signal_hash"):
                return [(runner.encode_partition_key(p1), "sig-old", 100, sql_sha)]
            if "FROM iceberg.silver.whoscored_match_lineups_stage" in sql and "GROUP BY" in sql:
                return [("ENG-Premier League", "2526", 90)]
            if "FROM iceberg.silver.whoscored_match_lineups" in sql and "GROUP BY" in sql:
                return [("ENG-Premier League", "2526", 100)]
            return []

        cur_shrink = _FakeCursor(hook=shrink_hook)
        with pytest.raises(RuntimeError, match="completeness guard"):
            mod.build_whoscored_partitioned_table(
                cur_shrink,
                cfg,
                spec,
                render_sql=lambda s, **kw: "SELECT 'ENG-Premier League' AS league, '2526' AS season",
                signal_bundle=mod.PartitionedSignalBundle(
                    signals={p1: ("sig-new", 90)}, manifest_complete=True
                ),
                run_id="run__shrink",
            )
        assert not any("DELETE FROM iceberg.silver.whoscored_match_lineups" in s for s in cur_shrink.executed)

        # 2) Incomplete manifest forbids auto-drop of gone partition p2
        cur_inc = _FakeCursor(
            hook=lambda sql, _: (
                [("whoscored_match_lineups",)]
                if "information_schema.tables" in sql
                else [("league", "varchar"), ("season", "varchar")]
                if "information_schema.columns" in sql
                else [
                    (runner.encode_partition_key(p1), "sig-1", 100, sql_sha),
                    (runner.encode_partition_key(p2), "sig-2", 100, sql_sha),
                ]
                if sql.startswith("SELECT partition_key, signal_hash")
                else []
            )
        )
        out_inc = mod.build_whoscored_partitioned_table(
            cur_inc,
            cfg,
            spec,
            render_sql=lambda s, **kw: "SELECT 'ENG-Premier League' AS league, '2526' AS season",
            signal_bundle=mod.PartitionedSignalBundle(
                signals={p1: ("sig-1", 100)},
                manifest_complete=False,
                incomplete_reason="ws2 slice contains non-full manifest flag",
            ),
            run_id="run__incomplete",
        )
        assert out_inc["dropped_gone_partitions"] == 0
        assert out_inc["skipped_gone_partitions"] == 1
        assert not any("DELETE FROM iceberg.silver.whoscored_match_lineups" in s for s in cur_inc.executed)
        assert not any("DELETE FROM iceberg.ops.whoscored_silver_build_state" in s for s in cur_inc.executed)

        # 3) Incomplete manifest refuses full-table reset on template SHA drift
        cur_drift = _FakeCursor(
            hook=lambda sql, _: (
                [("whoscored_match_lineups",)]
                if "information_schema.tables" in sql
                else [
                    (runner.encode_partition_key(p1), "sig-1", 100, "old-different-sha"),
                ]
                if sql.startswith("SELECT partition_key, signal_hash")
                else []
            )
        )
        with pytest.raises(RuntimeError, match="refusing full-table reset"):
            mod.build_whoscored_partitioned_table(
                cur_drift,
                cfg,
                spec,
                render_sql=lambda s, **kw: "SELECT 'ENG-Premier League' AS league, '2526' AS season",
                signal_bundle=mod.PartitionedSignalBundle(
                    signals={p1: ("sig-1", 100)},
                    manifest_complete=False,
                    incomplete_reason="empty slice",
                ),
                run_id="run__drift",
            )

    def test_plan_b_oom_fallback_stages_4_game_id_buckets(self):
        spec = mod.WHOSCORED_SILVER_TABLES_BY_NAME["whoscored_player_match_stats"].spec
        cfg = mod._build_source_config(max_batch=1)
        sql_sha = runner.template_sha(cfg.sql_dir / spec.sql_file)
        pkey = ("ENG-Premier League", "2526")
        oom_once = [False]

        def hook(sql: str, _):
            if "information_schema.tables" in sql:
                return [("whoscored_player_match_stats",)]
            if "information_schema.columns" in sql:
                return [("league", "varchar"), ("season", "varchar")]
            if sql.startswith("SELECT partition_key, signal_hash"):
                return [(runner.encode_partition_key(pkey), "old", 1000, sql_sha)]
            if "CREATE TABLE iceberg.silver.whoscored_player_match_stats_stage" in sql and "WITH NO DATA" not in sql:
                if not oom_once[0]:
                    oom_once[0] = True
                    raise RuntimeError("EXCEEDED_LOCAL_MEMORY_LIMIT: query exceeded 3GB")
            if "GROUP BY league, season" in sql:
                return [("ENG-Premier League", "2526", 1000)]
            return []

        cur = _FakeCursor(hook=hook)
        out = mod.build_whoscored_partitioned_table(
            cur,
            cfg,
            spec,
            render_sql=lambda s, **kw: mod.render_whoscored_silver_sql(
                s, sql_dir=cfg.sql_dir, ws2_slice_table=mod.WS2_LATEST_SLICE_TABLE, **kw
            ),
            signal_bundle=mod.PartitionedSignalBundle(
                signals={pkey: ("new", 1000)}, manifest_complete=True
            ),
            run_id="run__plan_b",
        )
        assert out["rebuilt_units"] == 1
        assert out["plan_b_partitions"] == ["ENG-Premier League/2526"]
        assert any("WITH NO DATA" in s for s in cur.executed)
        bucket_inserts = [
            s
            for s in cur.executed
            if s.startswith("INSERT INTO iceberg.silver.whoscored_player_match_stats_stage")
        ]
        assert len(bucket_inserts) == 4
        for b in range(4):
            assert f"MOD(MOD(game_id, 4) + 4, 4) = {b}" in bucket_inserts[b]

    def test_duckdb_plan_b_4_buckets_equal_unbucketed_player_match_stats(self):
        t0 = datetime(2026, 12, 24, 10, 0, 0)
        t1 = datetime(2026, 12, 24, 11, 0, 0)
        manifest = [
            {
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": gid,
                "batch_id": f"ws2-{gid}",
                "state": "success",
                "raw_uri": f"s3://raw/{gid}",
                "is_opta": True,
                "is_final": True,
                "dataset_statuses_json": "{}",
                "entity_counts_json": "{}",
                "parser_version": "whoscored-parser-v9",
                "payload_sha256": f"sha-{gid}",
                "completed_at": t1,
                "fetched_at": t1,
                "_ingested_at": t1,
                "_batch_id": "b1",
            }
            for gid in (1000, 1001, 1002, 1003, 1004, 1005, 1007)
        ]
        pms = []
        for gid in (1000, 1001, 1002, 1003, 1004, 1005, 1007):
            pms.append(
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": gid,
                    "player_id": 500 + gid,
                    "category": "shotsTotal",
                    "minute": 10,
                    "numeric_value": float(gid % 5),
                    "_game_batch_id": f"ws2-{gid}",
                    "_batch_id": "b2",
                    "_ingested_at": t1,
                }
            )
            # Duplicate row in same game/player/metric/minute — must dedup identically per bucket!
            pms.append(
                {
                    "league": "ENG-Premier League",
                    "season": "2526",
                    "game_id": gid,
                    "player_id": 500 + gid,
                    "category": "shotsTotal",
                    "minute": 10,
                    "numeric_value": 99.0,
                    "_game_batch_id": f"ws2-{gid}",
                    "_batch_id": "b1",
                    "_ingested_at": t0,
                }
            )

        con = duckdb.connect(":memory:")
        _materialize_duckdb(
            con,
            {
                "whoscored_match_ingest_manifest": manifest,
                "whoscored_player_match_stats": pms,
            },
        )
        _create_ws2_slice_in_duckdb(con)

        spec = mod.WHOSCORED_SILVER_TABLES_BY_NAME["whoscored_player_match_stats"].spec
        full_sql = mod.render_whoscored_silver_sql(
            spec, partition_scope="league = 'ENG-Premier League' AND season = '2526'"
        )
        full_cols, full_rows = _run_duckdb_rows(con, full_sql)

        bucket_rows: list[tuple] = []
        for b in range(4):
            b_sql = mod.render_whoscored_silver_sql(
                spec,
                partition_scope="league = 'ENG-Premier League' AND season = '2526'",
                game_bucket=b,
            )
            b_cols, rows = _run_duckdb_rows(con, b_sql)
            assert b_cols == full_cols
            bucket_rows.extend(rows)

        assert len(bucket_rows) == len(full_rows) == 7
        assert sorted(bucket_rows) == sorted(full_rows)


class TestReconciliationAndRevisionLog:
    def test_reconciliation_sql_parity_all_22_tables_in_duckdb(self):
        t0 = datetime(2026, 12, 24, 10, 0, 0)
        t1 = datetime(2026, 12, 24, 11, 0, 0)
        lg, sn = "ENG-Premier League", "2526"
        manifest = [
            {
                "league": lg, "season": sn, "game_id": 1001, "batch_id": "ws2-1",
                "state": "success", "raw_uri": "s3://r/1", "is_opta": True, "is_final": True,
                "dataset_statuses_json": "{}", "entity_counts_json": "{}",
                "parser_version": "whoscored-parser-v9", "payload_sha256": "s1",
                "completed_at": t1, "fetched_at": t1, "_ingested_at": t1, "_batch_id": "mb1",
            },
            {
                "league": lg, "season": sn, "game_id": 1002, "batch_id": "ws2-2",
                "state": "success", "raw_uri": "s3://r/2", "is_opta": True, "is_final": True,
                "dataset_statuses_json": "{}", "entity_counts_json": "{}",
                "parser_version": "whoscored-parser-v8", "payload_sha256": "s2",
                "completed_at": t1, "fetched_at": t1, "_ingested_at": t1, "_batch_id": "mb2",
            },
        ]
        bronze_data = {
            "whoscored_match_ingest_manifest": manifest,
            "whoscored_schedule_current": [
                {"league": lg, "season": sn, "game_id": 1001, "_scope_batch_id": "wss2-1", "_batch_id": "b1", "_ingested_at": t1},
                {"league": lg, "season": sn, "game_id": 1001, "_scope_batch_id": "wss2-1", "_batch_id": "b0", "_ingested_at": t0},
                {"league": lg, "season": sn, "game_id": 1002, "_scope_batch_id": None, "_batch_id": "legacy", "_ingested_at": t0},
            ],
            "whoscored_matches": [
                {"league": lg, "season": sn, "game_id": 1001, "status": "FT", "status_code": 6, "_game_batch_id": "ws2-1", "_batch_id": "b1", "_ingested_at": t1},
                {"league": lg, "season": sn, "game_id": 1002, "status": None, "status_code": 6, "_game_batch_id": "ws2-2", "_batch_id": "b2", "_ingested_at": t1},
                {"league": lg, "season": sn, "game_id": 9999, "status": "FT", "_game_batch_id": None, "_batch_id": "legacy", "_ingested_at": t0},
            ],
            "whoscored_formations": [
                {"league": lg, "season": sn, "game_id": 1001, "team_id": 1, "formation_index": 0, "_game_batch_id": "ws2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_lineups": [
                {"league": lg, "season": sn, "game_id": 1001, "player_id": 10, "_game_batch_id": "ws2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_substitutions": [
                {"league": lg, "season": sn, "game_id": 1001, "team_id": 1, "player_id": 10, "expanded_minute": 60, "action": "off", "_game_batch_id": "ws2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_events": [
                {"league": lg, "season": sn, "game_id": 1001, "source_event_id": 50, "team_event_id": None, "type": "OffsideGiven", "_game_batch_id": "ws2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_player_match_stats": [
                {"league": lg, "season": sn, "game_id": 1001, "player_id": 10, "category": "shots", "minute": 5, "_game_batch_id": "ws2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_team_match_stats": [
                {"league": lg, "season": sn, "game_id": 1001, "side": "home", "category": "shotZones", "subcategory": "box", "stat": "left", "minute": None, "_game_batch_id": "ws2-1", "_batch_id": "b1", "_ingested_at": t1},
                {"league": lg, "season": sn, "game_id": 1001, "side": "home", "category": "minutesWithStats", "subcategory": None, "stat": "12", "minute": None, "_game_batch_id": "ws2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_match_incidents_current": [
                {"league": lg, "season": sn, "game_id": 1001, "source_ordinal": 0, "_scope_batch_id": "wss2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_missing_players_current": [
                {"league": lg, "season": sn, "game_id": 1001, "player_id": 11, "_preview_batch_id": "wsp2-1", "_batch_id": "b1", "_ingested_at": t1},
                {"league": lg, "season": sn, "game_id": 1001, "player_id": 12, "_preview_batch_id": None, "_batch_id": "legacy", "_ingested_at": t0},
            ],
            "whoscored_preview_lineups_current": [
                {"league": lg, "season": sn, "game_id": 1001, "side": "home", "player_id": 10, "_preview_batch_id": "wsp2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_preview_sections_current": [
                {"league": lg, "season": sn, "game_id": 1001, "section_type": "news", "source": None, "heading": None, "_preview_batch_id": "wsp2-1", "_batch_id": "b1", "_ingested_at": t1},
                {"league": lg, "season": sn, "game_id": 1001, "section_type": "news", "source": "  ", "heading": "", "_preview_batch_id": "wsp2-1", "_batch_id": "b0", "_ingested_at": t0},
            ],
            "whoscored_competitions_current": [
                {"competition_id": "252:2", "_catalog_batch_id": "wsc2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_seasons_current": [
                {"competition_id": "252:2", "source_season_id": 100, "_catalog_batch_id": "wsc2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_stages_current": [
                {"stage_id": 200, "_catalog_batch_id": "wsc2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_event_type_dictionary_current": [
                {"event_type_code": 1, "event_type_name": "Pass", "_dictionary_rank": 1, "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_player_profile_versions": [
                {"player_id": 10, "_profile_batch_id": "wspr2-1", "_batch_id": "b1", "fetched_at": t1, "_ingested_at": t1},
                {"player_id": 10, "_profile_batch_id": "wspr2-0", "_batch_id": "b0", "fetched_at": t0, "_ingested_at": t0},
            ],
            "whoscored_player_characteristics_current": [
                {"player_id": 10, "kind": "strength", "name": "Passing", "position": 0, "_profile_batch_id": "wspr2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_stage_standings_current": [
                {"league": lg, "season": sn, "stage_id": 200, "table_index": 0, "block_index": 0, "row_index": 0, "_scope_batch_id": "wss2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_stage_forms_current": [
                {"league": lg, "season": sn, "stage_id": 200, "table_index": 0, "block_index": 0, "row_index": 0, "_scope_batch_id": "wss2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_stage_streaks_current": [
                {"league": lg, "season": sn, "stage_id": 200, "table_index": 0, "block_index": 0, "row_index": 0, "_scope_batch_id": "wss2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
            "whoscored_stage_performance_current": [
                {"league": lg, "season": sn, "stage_id": 200, "table_index": 0, "block_index": 0, "row_index": 0, "_scope_batch_id": "wss2-1", "_batch_id": "b1", "_ingested_at": t1},
            ],
        }
        # Mirror ws2 physical rows into *_current for C2 comparison convenience where needed
        con = duckdb.connect(":memory:")
        _materialize_duckdb(con, bronze_data)
        _create_ws2_slice_in_duckdb(con)

        for meta in mod.WHOSCORED_SILVER_TABLES:
            tname = meta.table_name
            p_keys = [(lg, sn)] if meta.partition_columns else ()
            p_scope = f"league = '{lg}' AND season = '{sn}'" if meta.partition_columns else "TRUE"
            silver_select = mod.render_whoscored_silver_sql(
                meta.spec,
                partition_scope=p_scope,
                ws2_slice_table=mod.WS2_LATEST_SLICE_TABLE if meta.generation == "ws2" else None,
            )
            con.execute(
                f"CREATE OR REPLACE TABLE silver.{tname} AS "
                "SELECT *, CURRENT_TIMESTAMP AS _silver_created_at FROM ("
                + _transpile_trino_to_duckdb(silver_select)
                + ") q"
            )
            b_sql = mod.build_bronze_reconciliation_sql(
                tname,
                partition_keys=p_keys,
                ws2_slice_table=mod.WS2_LATEST_SLICE_TABLE if meta.generation == "ws2" else None,
            )
            # Translate Trino COUNT(DISTINCT ROW(...)) into DuckDB COUNT(DISTINCT ( ... ))
            b_duck = _transpile_trino_to_duckdb(b_sql).replace("COUNT(DISTINCT ROW(", "COUNT(DISTINCT (")
            s_sql = mod.build_silver_table_reconciliation_sql(meta, partition_keys=p_keys)
            s_duck = _transpile_trino_to_duckdb(s_sql).replace("COUNT(DISTINCT ROW(", "COUNT(DISTINCT (")
            expected = con.execute(b_duck).fetchone()[0]
            s_rows, s_dist, s_bad, s_null_ts = con.execute(s_duck).fetchone()
            assert expected > 0, tname
            assert s_rows == expected, tname
            assert s_dist == s_rows, tname
            assert s_bad == 0, tname
            assert s_null_ts == 0, tname

    def test_reconciliation_heavy_tables_never_scan_globally_and_catch_defects(self, monkeypatch):
        heavy = mod.WHOSCORED_SILVER_TABLES_BY_NAME["whoscored_player_match_stats"]
        oom_once = [False]
        p1 = ("ENG-Premier League", "2526")

        def oom_hook(sql: str, _):
            if "MOD(MOD(game_id, 4)" not in sql and "COUNT(DISTINCT ROW(" in sql and not oom_once[0]:
                oom_once[0] = True
                raise RuntimeError("EXCEEDED_LOCAL_MEMORY_LIMIT")
            if "AND game_id IS NULL" in sql:
                return [(0, 0)]
            if "FROM iceberg.silver.whoscored_player_match_stats" in sql:
                return [(250, 250, 0, 0)]
            return [(250,)]

        cur_oom = _FakeCursor(hook=oom_hook)
        res = mod._eval_partition_group_with_oom_fallback(
            cur_oom, heavy, [p1], ws2_slice_table=mod.WS2_LATEST_SLICE_TABLE
        )
        assert res == [(p1, (1000, 1000, 1000, 0, 0))]
        assert any("MOD(MOD(game_id, 4) + 4, 4) = 3" in s for s in cur_oom.executed)
        assert any("AND game_id IS NULL" in s for s in cur_oom.executed)

        # Corrupted Silver row with NULL game_id MUST still be caught in Plan B fallback
        oom_once_null = [False]

        def oom_null_hook(sql: str, _):
            if "MOD(MOD(game_id, 4)" not in sql and "COUNT(DISTINCT ROW(" in sql and not oom_once_null[0]:
                oom_once_null[0] = True
                raise RuntimeError("EXCEEDED_LOCAL_MEMORY_LIMIT")
            if "AND game_id IS NULL" in sql:
                return [(2, 1)]
            if "FROM iceberg.silver.whoscored_player_match_stats" in sql:
                return [(250, 250, 0, 0)]
            return [(250,)]

        cur_oom_null = _FakeCursor(hook=oom_null_hook)
        res_null = mod._eval_partition_group_with_oom_fallback(
            cur_oom_null, heavy, [p1], ws2_slice_table=mod.WS2_LATEST_SLICE_TABLE
        )
        assert res_null == [(p1, (1000, 1002, 1000, 2, 1))]

        # Missing live VIEW whoscored_player_profile_current must FAIL audit counters
        cur_view = _FakeCursor(
            hook=lambda sql, _: (
                [(28, 28, 28)]
                if "FROM iceberg.silver.whoscored_matches" in sql
                else [(109, 0)]
                if "FROM iceberg.silver.whoscored_match_events" in sql
                else []
                if "information_schema.tables" in sql
                else []
            )
        )
        counters, probs = mod._collect_audit_counters(
            cur_view,
            leagues=(),
            seasons=(),
            events_partitions=[p1],
        )
        assert counters["live_profile_current_view_intact"] is False
        assert counters["offside_given_null_team_event_id"]["offside_given_null_team_event_id"] == 109
        assert any("whoscored_player_profile_current" in p for p in probs)

        # Non-OffsideGiven NULL team_event_id must FAIL audit counters
        cur_bad_null = _FakeCursor(
            hook=lambda sql, _: (
                [(28, 28, 28)]
                if "FROM iceberg.silver.whoscored_matches" in sql
                else [(10, 2)]
                if "FROM iceberg.silver.whoscored_match_events" in sql
                else [("VIEW",)]
                if "information_schema.tables" in sql
                else []
            )
        )
        counters2, probs2 = mod._collect_audit_counters(
            cur_bad_null, leagues=(), seasons=(), events_partitions=[p1]
        )
        assert counters2["live_profile_current_view_intact"] is True
        assert any("non-OffsideGiven" in p for p in probs2)

    def test_revision_log_duckdb_diffs_and_idempotent_scoped_refresh(self, monkeypatch):
        con = duckdb.connect(":memory:")
        con.execute("CREATE SCHEMA IF NOT EXISTS silver")
        con.execute("CREATE SCHEMA IF NOT EXISTS ops")
        snap_ddl = mod.match_snapshot_ddl().replace("WITH (format = 'PARQUET')", "")
        rev_ddl = mod.match_revision_log_ddl().replace("WITH (format = 'PARQUET')", "")
        con.execute(_transpile_trino_to_duckdb(snap_ddl))
        con.execute(_transpile_trino_to_duckdb(rev_ddl))

        con.execute(
            """
            INSERT INTO ops.whoscored_match_snapshot VALUES
                ('ENG-Premier League', '2526', 1, '2026-12-20T15:00:00Z', 1, 0, 'FT', 6, 'FullTime', 16, TRUE, 'v9', 'run_0', CURRENT_TIMESTAMP),
                ('ENG-Premier League', '2526', 2, '2026-12-20T15:00:00Z', 2, 1, 'FT', 6, 'FullTime', 16, TRUE, 'v9', 'run_0', CURRENT_TIMESTAMP),
                ('ENG-Premier League', '2526', 3, '2026-12-20T15:00:00Z', 0, 0, NULL, 6, 'FullTime', 16, TRUE, 'v8', 'run_0', CURRENT_TIMESTAMP)
            """
        )
        con.execute(
            """
            CREATE TABLE silver.whoscored_matches (
                league VARCHAR, season VARCHAR, game_id BIGINT, start_time VARCHAR,
                home_score BIGINT, away_score BIGINT, match_status VARCHAR, status_code BIGINT,
                period_name VARCHAR, period_code BIGINT, is_final BOOLEAN, _bronze_parser_version VARCHAR
            );
            INSERT INTO silver.whoscored_matches VALUES
                ('ENG-Premier League', '2526', 1, '2026-12-20T15:00:00Z', 1, 0, 'FT', 6, 'FullTime', 16, TRUE, 'v9'),
                ('ENG-Premier League', '2526', 2, '2026-12-21T16:00:00Z', 3, 1, 'FT', 6, 'FullTime', 16, TRUE, 'v9'),
                ('ENG-Premier League', '2526', 3, '2026-12-20T15:00:00Z', 0, 0, 'FT', 6, 'FullTime', 16, TRUE, 'v9')
            """
        )
        ins_sql = mod.build_revision_log_insert_sql(
            dag_run_id="run_1", leagues=["ENG-Premier League"], seasons=["2526"]
        )
        con.execute(_transpile_trino_to_duckdb(ins_sql))
        rows = con.execute(
            "SELECT game_id, change_kind FROM ops.whoscored_match_revision_log ORDER BY game_id"
        ).fetchall()
        assert rows == [
            (2, "date_and_score_changed"),
            (3, "status_and_parser_version_changed"),
        ]

        # Idempotent retry guard: already snapshotted skips DELETE/INSERT
        cur_idem = _FakeCursor(
            hook=lambda sql, _: (
                [(3,)]
                if "WHERE snapshot_dag_run_id = 'run_1'" in sql
                else [(2,)]
                if "FROM iceberg.ops.whoscored_match_revision_log" in sql
                else [(10,)]
                if "SELECT COUNT(*) FROM iceberg.ops.whoscored_match_snapshot" in sql
                else []
            )
        )
        monkeypatch.setattr(mod, "whoscored_trino_cursor", lambda **kw: _FakeCtx(cur_idem))
        out = mod.record_whoscored_revision_log(
            params={"leagues": ["ENG-Premier League"], "seasons": ["2526"]},
            dag_run=SimpleNamespace(run_id="run_1"),
        )
        assert out["revisions_logged"] == 2
        assert not any("INSERT INTO iceberg.ops.whoscored_match_revision_log" in s for s in cur_idem.executed)
        assert not any("CREATE OR REPLACE TABLE iceberg.ops.whoscored_match_snapshot" in s for s in cur_idem.executed)

        # Scoped pilot refresh uses stage table and preserves out-of-scope rows
        cur_scoped = _FakeCursor(
            hook=lambda sql, _: (
                [(0,)]
                if "WHERE snapshot_dag_run_id = 'run_2'" in sql
                else [(1,)]
                if "FROM iceberg.ops.whoscored_match_revision_log" in sql
                else [(10,)]
                if "SELECT COUNT(*) FROM iceberg.ops.whoscored_match_snapshot" in sql
                else []
            )
        )
        monkeypatch.setattr(mod, "whoscored_trino_cursor", lambda **kw: _FakeCtx(cur_scoped))
        mod.record_whoscored_revision_log(
            params={"leagues": ["ENG-Premier League"], "seasons": ["2526"]},
            dag_run=SimpleNamespace(run_id="run_2"),
        )
        assert any(
            "WHERE COALESCE(NOT (league IN ('ENG-Premier League') AND season IN ('2526')), TRUE)" in s
            for s in cur_scoped.executed
        )
        assert any(
            "DROP TABLE IF EXISTS iceberg.ops.whoscored_match_snapshot__stage" in s
            for s in cur_scoped.executed
        )

    def test_v2_only_partition_discovery_and_watermark_view_guard(self):
        # wss2 and wsp2 partition discovery filter out legacy NULL batch_id rows
        cur_part = _FakeCursor([[("ENG-Premier League", "2526")], []])
        mod._collect_table_partitions(
            cur_part,
            mod.WHOSCORED_SILVER_TABLES_BY_NAME["whoscored_schedule"],
            leagues=(),
            seasons=(),
        )
        assert "_scope_batch_id IS NOT NULL" in cur_part.executed[0]

        cur_prev = _FakeCursor([[("ENG-Premier League", "2526")], []])
        mod._collect_table_partitions(
            cur_prev,
            mod.WHOSCORED_SILVER_TABLES_BY_NAME["whoscored_missing_players"],
            leagues=(),
            seasons=(),
        )
        assert "_preview_batch_id IS NOT NULL" in cur_prev.executed[0]

        # *_current views skip FOR TIMESTAMP AS OF and query _ingested_at <= watermark directly
        cur_view_wm = _FakeCursor([[(42,)]])
        assert (
            mod._query_bronze_expected_at_watermark(
                cur_view_wm,
                "whoscored_schedule",
                partition_keys=[("ENG-Premier League", "2526")],
                watermark_utc="2026-12-25 07:45:00",
            )
            == 42
        )
        assert "FOR TIMESTAMP AS OF" not in cur_view_wm.executed[0]
        assert "_ingested_at <= TIMESTAMP '2026-12-25 07:45:00'" in cur_view_wm.executed[0]

        # Physical table uses FOR TIMESTAMP AS OF and falls back if view/not supported
        calls = []

        def wm_hook(sql: str, _):
            calls.append(sql)
            if "FOR TIMESTAMP AS OF" in sql:
                raise RuntimeError("Time travel is not supported on view")
            return [(17,)]

        cur_phys_wm = _FakeCursor(hook=wm_hook)
        assert (
            mod._query_bronze_expected_at_watermark(
                cur_phys_wm,
                "whoscored_player_profiles",
                watermark_utc="2026-12-25 07:45:00",
            )
            == 17
        )
        assert any("FOR TIMESTAMP AS OF" in s for s in calls)
        assert any("_ingested_at <= TIMESTAMP '2026-12-25 07:45:00'" in s for s in calls)

    def test_reconcile_leak_check_uses_partition_pruned_where_clause(self, monkeypatch):
        fake_cur = _FakeCursor(
            hook=lambda sql, _: (
                [(1,)]
                if "slice_run_id =" in sql
                else [(0,)]
                if "WHERE league IS NULL OR league = '' OR season IS NULL OR season = ''" in sql
                else [(0, 0)]
                if "offside_nulls" in sql
                else [(0, 0, 0)]
                if "v8_parser_rows" in sql
                else [("VIEW",)]
                if "information_schema.tables" in sql
                else [(1, 1, 0, 0)]
                if "FROM iceberg.silver." in sql
                else [(1,)]
            )
        )
        monkeypatch.setattr(mod, "whoscored_trino_cursor", lambda **kw: _FakeCtx(fake_cur))
        monkeypatch.setattr(mod, "_collect_table_partitions", lambda cur, meta, **kw: [("ENG-Premier League", "2526")])
        res = mod.reconcile_whoscored_silver_with_bronze(
            params={"leagues": ["ENG-Premier League"], "seasons": ["2526"]},
            dag_run=SimpleNamespace(run_id="r_leak"),
        )
        assert res["status"] == "success"
        leak_queries = [
            s for s in fake_cur.executed
            if "WHERE league IS NULL OR league = '' OR season IS NULL OR season = ''" in s
        ]
        assert len(leak_queries) == 12
        assert all("COUNT(*)" in q and "COUNT_IF(" not in q for q in leak_queries)

    def test_empty_stage_blocked_after_crash_invalidated_state_and_wm_still_checks_dupes(
        self, monkeypatch
    ):
        # 1) Retry after crash between DELETE and INSERT (k not in state, live_cnt=0):
        # empty stage with non-zero target signal MUST fail completeness guard.
        spec = mod.WHOSCORED_SILVER_TABLES_BY_NAME["whoscored_match_lineups"].spec
        cfg = mod._build_source_config(max_batch=20)
        pkey = ("ENG-Premier League", "2526")
        cur_empty = _FakeCursor(
            hook=lambda sql, _: (
                [("whoscored_match_lineups",)]
                if "information_schema.tables" in sql
                else [("league", "varchar"), ("season", "varchar")]
                if "information_schema.columns" in sql
                else []
            )
        )
        with pytest.raises(RuntimeError, match="refused empty stage"):
            mod.build_whoscored_partitioned_table(
                cur_empty,
                cfg,
                spec,
                render_sql=lambda s, **kw: "SELECT 'ENG-Premier League' AS league, '2526' AS season",
                signal_bundle=mod.PartitionedSignalBundle(
                    signals={pkey: ("sig-new", 50)}, manifest_complete=True
                ),
                run_id="run__retry_empty",
            )
        assert not any("DELETE FROM iceberg.silver.whoscored_match_lineups" in s for s in cur_empty.executed)

        # 2) Concurrent Bronze watermark match on non-ws2 partitioned table MUST still fail on dupes.
        monkeypatch.setattr(
            mod,
            "whoscored_trino_cursor",
            lambda **kw: _FakeCtx(
                _FakeCursor(
                    hook=lambda sql, _: (
                        [(1,)]
                        if "slice_run_id =" in sql
                        else [(0,)]
                        if "WHERE league IS NULL OR league = '' OR season IS NULL OR season = ''" in sql
                        else [("2026-12-25 07:45:00",)]
                        if "MIN(_silver_created_at)" in sql
                        else [(10,)]
                        if "_ingested_at <=" in sql
                        else [(0, 0)]
                        if "offside_nulls" in sql
                        else [(0, 0, 0)]
                        if "v8_parser_rows" in sql
                        else [("VIEW",)]
                        if "information_schema.tables" in sql
                        else [(10, 10, 0, 0)]
                        if "FROM iceberg.silver." in sql
                        else [(10,)]
                    )
                )
            ),
        )
        monkeypatch.setattr(
            mod,
            "_collect_table_partitions",
            lambda cur, meta, **kw: [pkey],
        )
        orig_eval = mod._eval_partition_group_with_oom_fallback

        def fake_eval(cur, table_meta, keys, **kw):
            if table_meta.table_name == "whoscored_schedule":
                # bronze=12 (2 appended concurrently), silver=10, distinct=9 (1 DUPLICATE!)
                return [(pkey, (12, 10, 9, 0, 0))]
            return orig_eval(cur, table_meta, keys, **kw)

        monkeypatch.setattr(mod, "_eval_partition_group_with_oom_fallback", fake_eval)
        with pytest.raises(Exception, match="whoscored_schedule.*duplicate natural keys"):
            mod.reconcile_whoscored_silver_with_bronze(
                params={"leagues": ["ENG-Premier League"], "seasons": ["2526"]},
                dag_run=SimpleNamespace(run_id="r_wm_dupe"),
            )
