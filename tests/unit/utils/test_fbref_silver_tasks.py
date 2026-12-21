"""Offline unit tests for ``dags/utils/fbref_silver_tasks.py`` (#2716, epic #2712)."""

from __future__ import annotations

import ast
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import duckdb
import pytest
import sqlglot
import yaml

import utils.fbref_silver_tasks as mod

pytestmark = pytest.mark.unit

REPO_ROOT = Path(__file__).resolve().parents[3]
CORE_SCHEMA_PATH = (
    REPO_ROOT / "configs" / "medallion" / "fbref_silver" / "core_schema.yaml"
)
SQL_TEST_DIR = REPO_ROOT / "tests" / "unit" / "sql"
if str(SQL_TEST_DIR) not in sys.path:
    sys.path.insert(0, str(SQL_TEST_DIR))

import _fbref_silver_sql as fbref_sql_helpers  # noqa: E402

RUN_ID_1 = "11111111-2222-3333-4444-555555555555"
RUN_ID_2 = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
NOW_UTC = datetime(2026, 12, 19, 9, 15, tzinfo=timezone.utc)


def _mock_conn(results_sequence=(), *, execute_hook=None):
    conn = MagicMock()
    cursor = MagicMock()
    executed: list[str] = []
    results_iter = iter(results_sequence)

    def _execute(sql):
        executed.append(sql)
        if execute_hook is not None:
            execute_hook(sql)

    def _fetchall():
        try:
            return next(results_iter)
        except StopIteration:
            return []

    cursor.execute.side_effect = _execute
    cursor.fetchall.side_effect = _fetchall
    conn.cursor.return_value = cursor
    return conn, cursor, executed


def _fake_ti(run_context=None):
    store: dict[tuple[str, str], object] = {}
    if run_context is not None:
        store[(mod.GATE_TASK_ID, mod.XCOM_RUN_CONTEXT_KEY)] = run_context

    class _TI:
        def xcom_push(self, *, key, value):
            store[(mod.GATE_TASK_ID, key)] = value

        def xcom_pull(self, *, task_ids, key=None):
            if key is not None:
                return store.get((task_ids, key))
            return store.get((task_ids, mod.XCOM_RUN_CONTEXT_KEY))

    return _TI(), store


class TestCoreSchemaAndIsolation:
    def test_table_specs_match_core_schema_yaml(self):
        schema = yaml.safe_load(CORE_SCHEMA_PATH.read_text(encoding="utf-8"))
        declared = schema["tables"]

        assert [spec.table_name for spec in mod.FBREF_SILVER_TABLES] == list(
            declared.keys()
        )
        assert len(mod.FBREF_SILVER_TABLES) == 19
        assert len(mod.PARTITIONED_SILVER_TABLES) == 7
        assert len(mod.UNPARTITIONED_SILVER_TABLES) == 12

        for spec in mod.FBREF_SILVER_TABLES:
            cfg = declared[spec.table_name]
            assert spec.scope == cfg["scope"]
            assert spec.partitioning == tuple(cfg["partitioning"])
            assert spec.natural_key == tuple(cfg["natural_key"])
            assert spec.bronze_sources == tuple(cfg["sources"])
            assert set(spec.bronze_sources) <= set(spec.watermark_sources)
            assert (REPO_ROOT / spec.sql_file).is_file(), spec.sql_file
            for chk in spec.try_cast_checks:
                col_names = {c["name"] for c in cfg["columns"]}
                assert chk.raw_col in col_names
                assert chk.typed_col in col_names

    def test_no_airflow_scrapers_or_sealed_silver_tasks_imports(self):
        source = Path(mod.__file__).read_text(encoding="utf-8")
        tree = ast.parse(source)
        all_imports: list[str] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                all_imports.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                all_imports.append(node.module)

        top_imports: list[str] = []
        for node in tree.body:
            if isinstance(node, ast.Import):
                top_imports.extend(alias.name for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                top_imports.append(node.module)

        for name in top_imports:
            assert not name.startswith("airflow")
            assert not name.startswith("scrapers")
        for name in all_imports:
            assert name != "utils.silver_tasks"
            assert not name.endswith(".silver_tasks")
            assert not name.startswith("scrapers")


class TestFailClosedAuth:
    def test_missing_or_blank_password_fails_closed(self, monkeypatch):
        monkeypatch.delenv("TRINO_SRC_FBREF_PASSWORD", raising=False)
        monkeypatch.setenv("TRINO_PASSWORD", "shared-airflow-secret")
        with pytest.raises(RuntimeError, match="TRINO_SRC_FBREF_PASSWORD"):
            mod.fbref_silver_password()

        monkeypatch.setenv("TRINO_SRC_FBREF_PASSWORD", "   ")
        with pytest.raises(RuntimeError, match="TRINO_SRC_FBREF_PASSWORD"):
            mod.fbref_silver_password()

    def test_wrong_user_argument_rejected_before_connect(self, monkeypatch):
        monkeypatch.setenv("TRINO_SRC_FBREF_PASSWORD", "fbref-secret")
        with pytest.raises(RuntimeError, match="src_fbref"):
            mod._open_trino_connection(user="airflow")

    def test_server_principal_mismatch_closes_conn_and_fails_closed(self, monkeypatch):
        import trino

        monkeypatch.setenv("TRINO_SRC_FBREF_PASSWORD", "fbref-secret")
        fake_conn, _, _ = _mock_conn([[("airflow",)]])
        monkeypatch.setattr(trino.dbapi, "connect", lambda **kwargs: fake_conn)

        with pytest.raises(RuntimeError, match="Trino principal mismatch"):
            mod._open_trino_connection()
        fake_conn.close.assert_called_once()

    def test_open_trino_connection_uses_https_src_fbref_and_bounded_session(
        self, monkeypatch
    ):
        import trino

        monkeypatch.setenv("TRINO_SRC_FBREF_PASSWORD", "fbref-secret")
        monkeypatch.setenv("TRINO_USER", "airflow")
        monkeypatch.setenv("TRINO_PASSWORD", "shared-secret")
        monkeypatch.delenv("TRINO_PORT", raising=False)
        captured: dict[str, object] = {}
        fake_conn, _, executed = _mock_conn([[("src_fbref",)]])

        def fake_connect(**kwargs):
            captured.update(kwargs)
            return fake_conn

        monkeypatch.setattr(trino.dbapi, "connect", fake_connect)

        conn = mod._open_trino_connection()
        assert conn is fake_conn
        assert captured["user"] == "src_fbref"
        assert captured["port"] == 8443
        assert captured["http_scheme"] == "https"
        assert captured["verify"] is False
        assert captured["source"] == "fbref:silver"
        assert captured["session_properties"] == mod.FBREF_TRINO_SESSION_PROPERTIES
        assert captured["auth"]._username == "src_fbref"
        assert captured["auth"]._password == "fbref-secret"
        assert executed == ["SELECT current_user"]


_SAMPLE_SCOPE_ROWS = [
    ("9", "2025-2026", "eng_premier_league", "Premier League"),
    ("12", "2025", "bra_serie_a", "Serie A"),
]


class TestCheckFbrefBronzeReady:
    def test_gate_passes_and_pins_one_control_run_id_in_xcom(self, monkeypatch):
        monkeypatch.setattr(mod, "_find_active_conflicting_dags", lambda: [])
        conn, _, executed = _mock_conn(
            [
                [
                    (RUN_ID_1, "hash-new", NOW_UTC - timedelta(hours=2), 120),
                    (RUN_ID_2, "hash-old", NOW_UTC - timedelta(hours=26), 120),
                ],
                _SAMPLE_SCOPE_ROWS,
                [(True, True)],
            ]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, store = _fake_ti()

        ok = mod.check_fbref_bronze_ready(
            ti=ti,
            data_interval_end=NOW_UTC,
            params={
                "force_rebuild": False,
                "allow_shrink": False,
                "season_slugs": ["2526", "2025", "2526"],
            },
        )

        assert ok is True
        conn.close.assert_called_once()
        pinned = store[(mod.GATE_TASK_ID, mod.XCOM_RUN_CONTEXT_KEY)]
        expected_semantic_hash = mod._compute_semantic_scope_hash(_SAMPLE_SCOPE_ROWS)
        assert pinned["control_run_id"] == RUN_ID_1
        assert pinned["scope_hash"] == expected_semantic_hash
        assert pinned["bronze_scope_hash"] == "hash-new"
        assert pinned["eligible_male_rows"] == 120
        assert pinned["season_slugs"] == ["2025", "2526"]
        assert "fbref_target_scope" in executed[0]
        assert "fbref_target_scope" in executed[1]
        assert "season_slug_expr" not in executed[2]
        assert "b.season IN (2025)" in executed[2]

    def test_gate_skips_when_no_valid_scope_generation(self, monkeypatch):
        monkeypatch.setattr(mod, "_find_active_conflicting_dags", lambda: [])
        conn, _, _ = _mock_conn([[]])
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, store = _fake_ti()

        ok = mod.check_fbref_bronze_ready(ti=ti, data_interval_end=NOW_UTC, params={})
        assert ok is False
        assert store == {}
        conn.close.assert_called_once()

    def test_gate_skips_stale_scope_unless_force_rebuild(self, monkeypatch):
        monkeypatch.setattr(mod, "_find_active_conflicting_dags", lambda: [])
        stale_ts = NOW_UTC - timedelta(hours=72)
        conn1, _, _ = _mock_conn([[(RUN_ID_1, "hash-stale", stale_ts, 120)]])
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn1)
        ti1, _ = _fake_ti()
        assert (
            mod.check_fbref_bronze_ready(
                ti=ti1,
                data_interval_end=NOW_UTC,
                params={"force_rebuild": False},
            )
            is False
        )

        conn2, _, _ = _mock_conn(
            [[(RUN_ID_1, "hash-stale", stale_ts, 120)], _SAMPLE_SCOPE_ROWS, [(True, True)]]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn2)
        ti2, store2 = _fake_ti()
        assert (
            mod.check_fbref_bronze_ready(
                ti=ti2,
                data_interval_end=NOW_UTC,
                params={"force_rebuild": True},
            )
            is True
        )
        assert store2[(mod.GATE_TASK_ID, mod.XCOM_RUN_CONTEXT_KEY)]["control_run_id"] == RUN_ID_1

    def test_gate_skips_scope_shrink_unless_allow_shrink(self, monkeypatch):
        monkeypatch.setattr(mod, "_find_active_conflicting_dags", lambda: [])
        rows = [
            (RUN_ID_1, "hash-new", NOW_UTC - timedelta(hours=1), 90),
            (RUN_ID_2, "hash-old", NOW_UTC - timedelta(hours=25), 100),
        ]
        conn1, _, _ = _mock_conn([rows])
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn1)
        ti1, _ = _fake_ti()
        assert (
            mod.check_fbref_bronze_ready(
                ti=ti1, data_interval_end=NOW_UTC, params={"allow_shrink": False}
            )
            is False
        )

        conn2, _, _ = _mock_conn([rows, _SAMPLE_SCOPE_ROWS, [(True, True)]])
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn2)
        ti2, _ = _fake_ti()
        assert (
            mod.check_fbref_bronze_ready(
                ti=ti2, data_interval_end=NOW_UTC, params={"allow_shrink": True}
            )
            is True
        )

    def test_gate_skips_when_semantic_scope_empty(self, monkeypatch):
        monkeypatch.setattr(mod, "_find_active_conflicting_dags", lambda: [])
        conn, _, _ = _mock_conn(
            [[(RUN_ID_1, "hash-1", NOW_UTC - timedelta(hours=1), 100)], []]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, store = _fake_ti()
        assert mod.check_fbref_bronze_ready(ti=ti, data_interval_end=NOW_UTC, params={}) is False
        assert store == {}
        conn.close.assert_called_once()

    def test_gate_skips_when_bronze_anchor_empty(self, monkeypatch):
        monkeypatch.setattr(mod, "_find_active_conflicting_dags", lambda: [])
        conn, _, _ = _mock_conn(
            [
                [(RUN_ID_1, "hash-1", NOW_UTC - timedelta(hours=1), 100)],
                _SAMPLE_SCOPE_ROWS,
                [(True, False)],
            ]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, store = _fake_ti()
        assert mod.check_fbref_bronze_ready(ti=ti, data_interval_end=NOW_UTC, params={}) is False
        assert store == {}

    def test_gate_raises_before_trino_on_active_conflicting_dag(self, monkeypatch):
        monkeypatch.setattr(
            mod,
            "_find_active_conflicting_dags",
            lambda: [("dag_ingest_fbref", "scheduled__2026-12-20T18:00:00+00:00", "running")],
        )

        def _boom(**_kw):
            raise AssertionError("_open_trino_connection must not be called on conflict")

        monkeypatch.setattr(mod, "_open_trino_connection", _boom)
        ti, store = _fake_ti()
        with pytest.raises(_task_errors(), match="active conflicting DAG run.*dag_ingest_fbref"):
            mod.check_fbref_bronze_ready(
                ti=ti,
                data_interval_end=NOW_UTC,
                params={"force_rebuild": True},
            )
        assert store == {}

    def test_find_active_conflicting_dags_filters_running_conflicting_ids(self, monkeypatch):
        import types
        from contextlib import contextmanager

        captured: dict[str, object] = {}

        class _Col:
            def __init__(self, name):
                self.name = name

            def in_(self, values):
                return ("in", self.name, tuple(values))

            def __eq__(self, other):
                return ("eq", self.name, other)

        class _FakeDagRun:
            dag_id = _Col("dag_id")
            run_id = _Col("run_id")
            state = _Col("state")

        class _FakeQuery:
            def filter(self, *predicates):
                captured["predicates"] = predicates
                return self

            def order_by(self, *cols):
                captured["order_by"] = tuple(c.name for c in cols)
                return self

            def all(self):
                return [("dag_ingest_fbref", "run-1", "running")]

        class _FakeSession:
            def query(self, *cols):
                captured["select"] = tuple(c.name for c in cols)
                return _FakeQuery()

        @contextmanager
        def _fake_create_session():
            yield _FakeSession()

        dagrun_mod = types.ModuleType("airflow.models.dagrun")
        dagrun_mod.DagRun = _FakeDagRun
        session_mod = types.ModuleType("airflow.utils.session")
        session_mod.create_session = _fake_create_session

        monkeypatch.setitem(sys.modules, "airflow.models.dagrun", dagrun_mod)
        monkeypatch.setitem(sys.modules, "airflow.utils.session", session_mod)

        found = mod._find_active_conflicting_dags()
        assert found == [("dag_ingest_fbref", "run-1", "running")]
        assert captured["select"] == ("dag_id", "run_id", "state")
        assert captured["order_by"] == ("dag_id", "run_id")
        assert ("in", "dag_id", mod.FBREF_CONFLICTING_DAG_IDS) in captured["predicates"]
        assert ("eq", "state", "running") in captured["predicates"]

    def test_semantic_scope_hash_stable_across_control_runs_and_sensitive_to_changes(self):
        conn1, _, _ = _mock_conn(
            [
                [(RUN_ID_1, "bronze-hash-run-1", NOW_UTC - timedelta(hours=1), 2)],
                [
                    ("12", "2025", "bra_serie_a", "Serie A"),
                    ("9", "2025-2026", "eng_premier_league", "Premier League"),
                ],
                [(True, True)],
            ]
        )
        conn2, _, _ = _mock_conn(
            [
                [(RUN_ID_2, "bronze-hash-run-2", NOW_UTC, 2)],
                _SAMPLE_SCOPE_ROWS,
                [(True, True)],
            ]
        )
        monkeypatch_calls = iter([conn1, conn2])
        ti1, store1 = _fake_ti()
        ti2, store2 = _fake_ti()

        orig_open = mod._open_trino_connection
        orig_conflict = mod._find_active_conflicting_dags
        try:
            mod._find_active_conflicting_dags = lambda: []
            mod._open_trino_connection = lambda **kw: next(monkeypatch_calls)
            assert mod.check_fbref_bronze_ready(ti=ti1, data_interval_end=NOW_UTC, params={}) is True
            assert mod.check_fbref_bronze_ready(ti=ti2, data_interval_end=NOW_UTC, params={}) is True
        finally:
            mod._open_trino_connection = orig_open
            mod._find_active_conflicting_dags = orig_conflict

        ctx1 = store1[(mod.GATE_TASK_ID, mod.XCOM_RUN_CONTEXT_KEY)]
        ctx2 = store2[(mod.GATE_TASK_ID, mod.XCOM_RUN_CONTEXT_KEY)]
        assert ctx1["control_run_id"] != ctx2["control_run_id"]
        assert ctx1["bronze_scope_hash"] != ctx2["bronze_scope_hash"]
        assert ctx1["scope_hash"] == ctx2["scope_hash"]

        signals = {"fbref_matches": ("2026-12-20 08:00:00", 1000, 10)}
        wm1, *_ = mod._compute_watermark_hash(
            table_name="fbref_matches",
            control_run_id=ctx1["control_run_id"],
            scope_hash=ctx1["scope_hash"],
            source_signals=signals,
        )
        wm2, *_ = mod._compute_watermark_hash(
            table_name="fbref_matches",
            control_run_id=ctx2["control_run_id"],
            scope_hash=ctx2["scope_hash"],
            source_signals=signals,
        )
        assert wm1 == wm2
        dirty, vanished = mod.detect_dirty_partitions(
            live_exists=True,
            state_by_season={"2526": {"bronze_watermark_hash": wm1, "sql_sha256": "s1"}},
            bronze_watermarks={"2526": (wm2, "2026-12-20 08:00:00", 1000, 10)},
            sql_sha256="s1",
        )
        assert dirty == []
        assert vanished == []

        cs_wm1, *_ = mod._compute_watermark_hash(
            table_name="fbref_competition_seasons",
            control_run_id=ctx1["control_run_id"],
            scope_hash=ctx1["scope_hash"],
            source_signals={"fbref_target_scope": ("2026-12-20 08:00:00", 2, 1)},
        )
        cs_wm2, *_ = mod._compute_watermark_hash(
            table_name="fbref_competition_seasons",
            control_run_id=ctx2["control_run_id"],
            scope_hash=ctx2["scope_hash"],
            source_signals={"fbref_target_scope": ("2026-12-20 08:00:00", 2, 1)},
        )
        assert cs_wm1 != cs_wm2

        changed_membership = [*_SAMPLE_SCOPE_ROWS, ("11", "2025-2026", "ita_serie_a", "Serie A")]
        changed_attr = [("9", "2025-2026", "eng_premier_league", "EPL"), ("12", "2025", "bra_serie_a", "Serie A")]
        assert mod._compute_semantic_scope_hash(changed_membership) != ctx1["scope_hash"]
        assert mod._compute_semantic_scope_hash(changed_attr) != ctx1["scope_hash"]

    def test_gate_rejects_invalid_season_slugs(self):
        with pytest.raises(ValueError, match="season_slugs"):
            mod.check_fbref_bronze_ready(params={"season_slugs": "2526"})
        with pytest.raises(ValueError, match="Pass season slug"):
            mod.check_fbref_bronze_ready(params={"season_slugs": ["2025-2026"]})
        with pytest.raises(ValueError, match="Invalid season slug"):
            mod.check_fbref_bronze_ready(params={"season_slugs": ["2526; DROP TABLE x"]})


class TestBuildStateAndDirtyDetection:
    def test_detect_dirty_partitions_and_vanished_guard(self):
        wm = {
            "2425": ("wm-2425", "2026-12-18 10:00:00", 500, 2),
            "2526": ("wm-2526-new", "2026-12-19 08:00:00", 300, 3),
        }
        state = {
            "2324": {"bronze_watermark_hash": "wm-2324", "sql_sha256": "sha-1"},
            "2425": {"bronze_watermark_hash": "wm-2425", "sql_sha256": "sha-1"},
            "2526": {"bronze_watermark_hash": "wm-2526-old", "sql_sha256": "sha-1"},
        }
        dirty, vanished = mod.detect_dirty_partitions(
            live_exists=True,
            state_by_season=state,
            bronze_watermarks=wm,
            sql_sha256="sha-1",
            season_slugs=(),
            force_rebuild=False,
        )
        assert dirty == ["2526"]
        assert vanished == ["2324"]

        dirty_sha, _ = mod.detect_dirty_partitions(
            live_exists=True,
            state_by_season=state,
            bronze_watermarks=wm,
            sql_sha256="sha-2",
            season_slugs=("2425", "2526"),
            force_rebuild=False,
        )
        assert dirty_sha == ["2425", "2526"]

    def test_should_rebuild_unpartitioned_rules(self):
        state = {
            mod.GLOBAL_PARTITION_KEY: {
                "bronze_watermark_hash": "wm-1",
                "sql_sha256": "sha-1",
            }
        }
        assert (
            mod.should_rebuild_unpartitioned(
                live_exists=True,
                state_by_key=state,
                bronze_watermark_hash="wm-1",
                sql_sha256="sha-1",
                force_rebuild=False,
            )
            is False
        )
        assert (
            mod.should_rebuild_unpartitioned(
                live_exists=True,
                state_by_key=state,
                bronze_watermark_hash="wm-2",
                sql_sha256="sha-1",
                force_rebuild=False,
            )
            is True
        )
        assert (
            mod.should_rebuild_unpartitioned(
                live_exists=True,
                state_by_key=state,
                bronze_watermark_hash="wm-1",
                sql_sha256="sha-2",
                force_rebuild=False,
            )
            is True
        )
        assert (
            mod.should_rebuild_unpartitioned(
                live_exists=False,
                state_by_key=state,
                bronze_watermark_hash="wm-1",
                sql_sha256="sha-1",
                force_rebuild=False,
            )
            is True
        )
        assert (
            mod.should_rebuild_unpartitioned(
                live_exists=True,
                state_by_key=state,
                bronze_watermark_hash="wm-1",
                sql_sha256="sha-1",
                force_rebuild=True,
            )
            is True
        )


def _task_errors() -> tuple[type[BaseException], ...]:
    try:
        from airflow.exceptions import AirflowException
    except ImportError:
        return (RuntimeError,)
    return (RuntimeError, AirflowException)


class TestHybridMaterialization:
    def test_downstream_fails_closed_without_pinned_xcom(self):
        ti, _ = _fake_ti(None)
        with pytest.raises(_task_errors(), match="Missing fbref_silver_run_context"):
            mod.run_fbref_silver_transform("fbref_matches", ti=ti, run_id="manual__1")

    def test_downstream_fails_closed_without_dag_run_id(self):
        ti, _ = _fake_ti(
            {"control_run_id": RUN_ID_1, "scope_hash": "hash-1", "season_slugs": []}
        )
        with pytest.raises(_task_errors(), match="Missing dag_run_id"):
            mod.run_fbref_silver_transform("fbref_matches", ti=ti)

    def test_partitioned_completeness_guard_blocks_delete_and_cleans_stage(
        self, monkeypatch
    ):
        wm_hash, _, _, _ = mod._compute_watermark_hash(
            table_name="fbref_schedule",
            control_run_id=RUN_ID_1,
            scope_hash="hash-1",
            source_signals={"fbref_schedule": ("2026-12-19 08:00:00", 80, 1)},
        )
        assert wm_hash
        conn, _, executed = _mock_conn(
            [
                [],  # CREATE SCHEMA silver
                [],  # CREATE SCHEMA ops
                [],  # CREATE TABLE build_state
                [("fbref_schedule",)],  # _table_exists
                [],  # _read_build_state -> empty => dirty=['2526']
                [("fbref_schedule", "2526", "2026-12-19 08:00:00", 80, 1)],  # watermark
                [("2526", 100)],  # live_counts
                [],  # DROP stage
                [],  # CREATE stage
                [(80, 0)],  # stage count=80 (< 95% of 100), bad_season=0
                [],  # finally DROP stage
            ]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, _ = _fake_ti(
            {
                "control_run_id": RUN_ID_1,
                "scope_hash": "hash-1",
                "season_slugs": ["2526"],
            }
        )

        with pytest.raises(_task_errors(), match="completeness guard failed"):
            mod.run_fbref_silver_transform(
                "fbref_schedule",
                ti=ti,
                run_id="manual__1",
                params={"force_rebuild": False, "allow_shrink": False},
            )

        assert not any(
            sql.startswith("DELETE FROM iceberg.silver.fbref_schedule")
            for sql in executed
        )
        assert executed[-1] == "DROP TABLE IF EXISTS iceberg.silver.fbref_schedule__silver_stage"
        conn.close.assert_called_once()

    def test_partitioned_completeness_guard_floors_against_build_state_on_retry(
        self, monkeypatch
    ):
        conn, _, executed = _mock_conn(
            [
                [],  # CREATE SCHEMA silver
                [],  # CREATE SCHEMA ops
                [],  # CREATE TABLE build_state
                [("fbref_schedule",)],  # _table_exists
                [("2526", RUN_ID_1, "hash-old", "2026-12-18 08:00:00", 100, 1, "wm-old", "sha-old", 100)],  # state has 100
                [("fbref_schedule", "2526", "2026-12-19 08:00:00", 80, 1)],  # watermark changed
                [],  # live_counts is 0 (e.g., after prior DELETE before failed INSERT)
                [],  # DROP stage
                [],  # CREATE stage
                [(80, 0)],  # stage count=80 (< 95% of state 100)
                [],  # finally DROP stage
            ]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, _ = _fake_ti(
            {"control_run_id": RUN_ID_1, "scope_hash": "hash-1", "season_slugs": ["2526"]}
        )

        with pytest.raises(_task_errors(), match="completeness guard failed"):
            mod.run_fbref_silver_transform(
                "fbref_schedule", ti=ti, run_id="retry__1", params={}
            )
        assert not any(
            sql.startswith("DELETE FROM iceberg.silver.fbref_schedule")
            for sql in executed
        )

    def test_partitioned_allow_shrink_override_and_delete_insert(
        self, monkeypatch
    ):
        schema_cols = [("source_competition_id", "varchar"), ("season", "varchar")]
        conn, _, executed = _mock_conn(
            [
                [],  # CREATE SCHEMA silver
                [],  # CREATE SCHEMA ops
                [],  # CREATE TABLE build_state
                [("fbref_schedule",)],  # _table_exists
                [],  # _read_build_state
                [("fbref_schedule", "2526", "2026-12-19 08:00:00", 80, 1)],  # watermark
                [("2526", 100)],  # live_counts
                [],  # DROP stage
                [],  # CREATE stage
                [(80, 0)],  # stage count=80, bad_season=0
                schema_cols,  # DESCRIBE live
                schema_cols,  # DESCRIBE stage
                [],  # DELETE partition
                [],  # INSERT from stage
                [],  # MERGE build_state row
                [],  # finally DROP stage
            ]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, _ = _fake_ti(
            {
                "control_run_id": RUN_ID_1,
                "scope_hash": "hash-1",
                "season_slugs": ["2526"],
            }
        )

        out = mod.run_fbref_silver_transform(
            "fbref_schedule",
            ti=ti,
            run_id="manual__1",
            params={"force_rebuild": False, "allow_shrink": True},
        )

        assert out["status"] == "rebuilt"
        assert out["rebuilt_seasons"] == ["2526"]
        assert out["season_rows"] == {"2526": 80}
        assert any(
            sql == "DELETE FROM iceberg.silver.fbref_schedule WHERE season = '2526'"
            for sql in executed
        )
        assert any(
            sql == "INSERT INTO iceberg.silver.fbref_schedule SELECT * FROM iceberg.silver.fbref_schedule__silver_stage"
            for sql in executed
        )
        assert any(
            sql.startswith("MERGE INTO iceberg.ops.fbref_silver_build_state")
            for sql in executed
        )
        assert executed[-1] == "DROP TABLE IF EXISTS iceberg.silver.fbref_schedule__silver_stage"

    def test_partitioned_schema_drift_blocks_delete(self, monkeypatch):
        conn, _, executed = _mock_conn(
            [
                [],
                [],
                [],
                [("fbref_schedule",)],
                [],
                [("fbref_schedule", "2526", "2026-12-19 08:00:00", 100, 1)],
                [("2526", 100)],
                [],
                [],
                [(100, 0)],
                [("source_competition_id", "varchar"), ("old_col", "varchar")],
                [("source_competition_id", "varchar"), ("new_col", "varchar")],
                [],  # finally DROP stage
            ]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, _ = _fake_ti(
            {"control_run_id": RUN_ID_1, "scope_hash": "hash-1", "season_slugs": ["2526"]}
        )

        with pytest.raises(_task_errors(), match="schema mismatch vs stage before DELETE"):
            mod.run_fbref_silver_transform(
                "fbref_schedule", ti=ti, run_id="manual__drift", params={}
            )

        assert not any(
            sql.startswith("DELETE FROM iceberg.silver.fbref_schedule ") for sql in executed
        )

    def test_partitioned_unpartitioned_live_table_blocks_delete(self, monkeypatch):
        conn, _, executed = _mock_conn(
            [
                [],
                [],
                [],
                [("fbref_schedule",)],
                [],
                [("fbref_schedule", "2526", "2026-12-19 08:00:00", 100, 1)],
                [("2526", 100)],
                [],
                [],
                [(100, 0)],
                [("source_competition_id", "varchar", "", ""), ("season", "varchar", "", "")],
                [("CREATE TABLE iceberg.silver.fbref_schedule (source_competition_id varchar, season varchar) WITH (format = 'PARQUET')",)],
                [],  # finally DROP stage
            ]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, _ = _fake_ti(
            {"control_run_id": RUN_ID_1, "scope_hash": "hash-1", "season_slugs": ["2526"]}
        )

        with pytest.raises(_task_errors(), match="expected partition key 'season'"):
            mod.run_fbref_silver_transform(
                "fbref_schedule", ti=ti, run_id="manual__part", params={}
            )
        assert not any(
            sql.startswith("DELETE FROM iceberg.silver.fbref_schedule ") for sql in executed
        )

    def test_describe_table_schema_checks_show_create_for_iceberg_partitioning(
        self,
    ):
        conn_ok, _, executed_ok = _mock_conn(
            [
                [("source_competition_id", "varchar", "", ""), ("season", "varchar", "", "")],
                [
                    (
                        "CREATE TABLE iceberg.silver.fbref_matches (\n"
                        "  source_competition_id varchar,\n"
                        "  season varchar\n"
                        ") WITH (\n"
                        "  format = 'PARQUET',\n"
                        "  format_version = 2,\n"
                        "  partitioning = ARRAY['season']\n"
                        ")",
                    )
                ],
            ]
        )
        cols = mod._describe_table_schema(
            conn_ok,
            "iceberg",
            "silver",
            "fbref_matches",
            expected_partition_col="season",
        )
        assert cols == [("source_competition_id", "varchar"), ("season", "varchar")]
        assert any("SHOW CREATE TABLE iceberg.silver.fbref_matches" in q for q in executed_ok)

        conn_bad, _, _ = _mock_conn(
            [
                [("source_competition_id", "varchar", "", ""), ("season", "varchar", "", "")],
                [("CREATE TABLE iceberg.silver.fbref_matches (...) WITH (partitioning = ARRAY['other'])",)],
            ]
        )
        with pytest.raises(_task_errors(), match="expected partition key 'season', got \\['other'\\]"):
            mod._describe_table_schema(
                conn_bad,
                "iceberg",
                "silver",
                "fbref_matches",
                expected_partition_col="season",
            )

    def test_unpartitioned_skips_when_unchanged_and_rebuilds_when_dirty(
        self, monkeypatch
    ):
        spec = mod.FBREF_SILVER_TABLES_BY_NAME["fbref_standings"]
        sql_sha = mod.template_sql_sha256(spec.sql_file)
        wm_hash, _, _, _ = mod._compute_watermark_hash(
            table_name="fbref_standings",
            control_run_id=RUN_ID_1,
            scope_hash="hash-1",
            source_signals={"fbref_standings": ("2026-12-19 08:00:00", 200, 2)},
        )
        conn_skip, _, exec_skip = _mock_conn(
            [
                [],
                [],
                [],
                [("fbref_standings",)],
                [(mod.GLOBAL_PARTITION_KEY, RUN_ID_1, "hash-1", "2026-12-19 08:00:00", 200, 2, wm_hash, sql_sha, 180)],
                [("fbref_standings", "2026-12-19 08:00:00", 200, 2)],
            ]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn_skip)
        ti, _ = _fake_ti(
            {"control_run_id": RUN_ID_1, "scope_hash": "hash-1", "season_slugs": []}
        )

        skipped = mod.run_fbref_silver_transform(
            "fbref_standings", ti=ti, run_id="manual__skip", params={}
        )
        assert skipped["status"] == "skipped_unchanged"
        assert skipped["rows"] == 180
        assert not any("CREATE OR REPLACE" in sql for sql in exec_skip)

        conn_build, _, exec_build = _mock_conn(
            [
                [],
                [],
                [],
                [("fbref_standings",)],
                [(mod.GLOBAL_PARTITION_KEY, RUN_ID_1, "hash-1", "2026-12-19 08:00:00", 200, 2, wm_hash, sql_sha, 180)],
                [("fbref_standings", "2026-12-19 09:00:00", 210, 3)],
                [],  # CREATE OR REPLACE
                [(190,)],  # SELECT COUNT(*)
                [],  # MERGE build_state
            ]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn_build)
        rebuilt = mod.run_fbref_silver_transform(
            "fbref_standings", ti=ti, run_id="manual__build", params={}
        )
        assert rebuilt["status"] == "rebuilt"
        assert rebuilt["rows"] == 190
        assert any(
            sql.startswith("CREATE OR REPLACE TABLE iceberg.silver.fbref_standings")
            for sql in exec_build
        )


class TestReconciliationAndTryCast:
    def _healthy_sequences(self):
        bronze_results = [[(10 + i, 20 + i)] for i in range(19)]
        silver_results = [
            (spec.table_name, 10 + i, 10 + i, 0)
            for i, spec in enumerate(mod.FBREF_SILVER_TABLES)
        ]
        try_cast_results = [
            ("fbref_matches", "score_raw", "home_goals", 50, 1),
            ("fbref_match_events", "minute_raw", "minute", 50, 0),
        ]
        return [*bronze_results, silver_results, try_cast_results]

    def test_reconcile_happy_path(self, monkeypatch):
        conn, _, executed = _mock_conn(self._healthy_sequences())
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, _ = _fake_ti(
            {"control_run_id": RUN_ID_1, "scope_hash": "hash-1", "season_slugs": []}
        )

        res = mod.reconcile_fbref_silver_with_bronze(ti=ti)
        assert res["status"] == "success"
        assert len(res["tables"]) == 19
        assert res["tables"]["fbref_matches"]["silver_rows"] == 11
        assert len(executed) == 21
        conn.close.assert_called_once()

    def test_reconcile_fails_on_count_mismatch_dupes_nulls_or_try_cast(self, monkeypatch):
        seq = self._healthy_sequences()
        seq[19][1] = ("fbref_matches", 10, 10, 0)  # expected 11
        seq[19][2] = ("fbref_match_teams", 12, 11, 0)  # duplicate NK
        seq[19][3] = ("fbref_match_lineups", 13, 13, 2)  # NULL key/_silver_created_at
        seq[20] = [("fbref_match_events", "minute_raw", "minute", 40, 5)]  # 12.5% > 1%
        conn, _, _ = _mock_conn(seq)
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, _ = _fake_ti(
            {"control_run_id": RUN_ID_1, "scope_hash": "hash-1", "season_slugs": []}
        )

        with pytest.raises(_task_errors()) as exc_info:
            mod.reconcile_fbref_silver_with_bronze(ti=ti)
        msg = str(exc_info.value)
        assert "fbref_matches: silver_rows=10 != expected_bronze_rows=11" in msg
        assert "fbref_match_teams: duplicate natural keys" in msg
        assert "fbref_match_lineups: 2 row(s) with NULL" in msg
        assert "fbref_match_events.minute_raw->minute: TRY_CAST failure rate" in msg

    def test_reconcile_duckdb_parity_across_all_19_tables(self):
        """Prove every Bronze reconciliation query matches its ``.sql.j2`` template."""
        t0 = fbref_sql_helpers.T0
        t1 = t0 + timedelta(hours=2)
        rows_map = {
            "fbref_target_scope": [
                fbref_sql_helpers.scope_row(
                    control_run_id=RUN_ID_1,
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    eligible_male=True,
                ),
                fbref_sql_helpers.scope_row(
                    control_run_id=RUN_ID_1,
                    source_competition_id="20",
                    source_season_id="2025",
                    canonical_season_id="2025",
                    legacy_league="BRA-Serie A",
                    legacy_season=2025,
                    competition_name="Serie A",
                    season_label="2025",
                    eligible_male=True,
                ),
                fbref_sql_helpers.scope_row(
                    control_run_id=RUN_ID_1,
                    source_competition_id="189",
                    source_season_id="2025-2026",
                    eligible_male=False,
                ),
            ],
            "fbref_match_team_stats": [
                fbref_sql_helpers.team_stats_row(
                    match_id="m2526aaa",
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
                fbref_sql_helpers.team_stats_row(
                    match_id="m2025bbb",
                    source_competition_id="20",
                    source_season_id="2025",
                    season=2025,
                ),
                fbref_sql_helpers.team_stats_row(
                    match_id="mwomen99",
                    source_competition_id="189",
                    source_season_id="2025-2026",
                    season=2025,
                ),
            ],
            "fbref_match_meta": [
                fbref_sql_helpers.match_meta_row(
                    match_id="m2526aaa",
                    home_team_id="18bb7c10",
                    away_team_id="cff3d9bb",
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
            ],
            "fbref_dataset_availability": [
                fbref_sql_helpers.availability_row(
                    match_id="m2526aaa",
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
            ],
            "fbref_match_officials": [
                fbref_sql_helpers.officials_row(
                    match_id="m2526aaa",
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
            ],
            "fbref_match_managers": [
                fbref_sql_helpers.manager_row(
                    match_id="m2526aaa",
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
            ],
            "fbref_lineups": [
                fbref_sql_helpers.lineup_row(
                    match_id="m2526aaa",
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
                fbref_sql_helpers.lineup_row(
                    match_id="m2526aaa",
                    player=" ",
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
            ],
            "fbref_match_player_stats": [
                fbref_sql_helpers.player_stats_row(
                    match_id="m2526aaa",
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
            ],
            "fbref_match_keeper_stats": [
                fbref_sql_helpers.keeper_stats_row(
                    match_id="m2526aaa",
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
            ],
            "fbref_match_events": [
                fbref_sql_helpers.event_row(
                    match_id="m2526aaa",
                    _batch_id="b-old",
                    _ingested_at=t0,
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
                fbref_sql_helpers.event_row(
                    match_id="m2526aaa",
                    minute="10",
                    _batch_id="b-new",
                    _ingested_at=t1,
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
                fbref_sql_helpers.event_row(
                    match_id="m2526aaa",
                    minute="10",
                    _batch_id="b-new",
                    _ingested_at=t1,
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
            ],
            "fbref_schedule": [
                fbref_sql_helpers.schedule_row(
                    _batch_id="b-old",
                    _ingested_at=t0,
                    match_url="/en/matches/old11111/A-B",
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
                fbref_sql_helpers.schedule_row(
                    _batch_id="b-new",
                    _ingested_at=t1,
                    match_url="/en/matches/m2526aaa/A-B",
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    season=2025,
                ),
                fbref_sql_helpers.schedule_row(
                    _batch_id="b-bra",
                    _ingested_at=t1,
                    match_url="/en/matches/m2025bbb/C-D",
                    source_competition_id="20",
                    source_season_id="2025",
                    season=2025,
                ),
            ],
            "fbref_standings": [
                fbref_sql_helpers.standings_row(
                    _batch_id="b-old", _ingested_at=t0, team="OldTeam", team_id="old11111"
                ),
                fbref_sql_helpers.standings_row(
                    _batch_id="b-new", _ingested_at=t1, team="Arsenal", team_id="18bb7c10"
                ),
            ],
            "fbref_squad_roster": [
                fbref_sql_helpers.squad_roster_row(
                    source_competition_id="9",
                    source_season_id="2025-2026",
                    squad_id="18bb7c10",
                ),
                fbref_sql_helpers.squad_roster_row(
                    source_competition_id=None,
                    source_season_id="2025-2026",
                    source_table_id="stats_standard_combined",
                    squad_id="18bb7c10",
                ),
                fbref_sql_helpers.squad_roster_row(
                    source_competition_id=None,
                    source_season_id="2025-2026",
                    source_table_id="stats_standard_combined",
                    squad_id="women999",
                ),
            ],
            "fbref_player_stats": [fbref_sql_helpers.player_season_stats_row()],
            "fbref_player_shooting": [fbref_sql_helpers.player_season_shooting_row()],
            "fbref_player_misc": [fbref_sql_helpers.player_season_misc_row()],
            "fbref_player_playingtime": [fbref_sql_helpers.player_season_playingtime_row()],
            "fbref_keeper_keeper": [fbref_sql_helpers.keeper_season_row()],
            "fbref_team_stats": [fbref_sql_helpers.team_season_stats_row()],
            "fbref_team_shooting": [fbref_sql_helpers.team_season_shooting_row()],
            "fbref_team_misc": [fbref_sql_helpers.team_season_misc_row()],
            "fbref_team_playingtime": [fbref_sql_helpers.team_season_playingtime_row()],
        }

        con = duckdb.connect(":memory:")
        try:
            con.execute("SET TimeZone = 'UTC'")
            con.execute("CREATE SCHEMA bronze")
            for b_name, cols in fbref_sql_helpers.BRONZE_SCHEMAS.items():
                ddl = ", ".join(
                    f'"{c}" {fbref_sql_helpers.BRONZE_DDL_TYPES[t]}'
                    for c, t in cols.items()
                )
                con.execute(f"CREATE TABLE bronze.{b_name} ({ddl})")
                rows = rows_map.get(b_name, [])
                if rows:
                    col_names = list(cols.keys())
                    col_sql = ", ".join(f'"{c}"' for c in col_names)
                    marks = ", ".join("?" for _ in col_names)
                    con.executemany(
                        f"INSERT INTO bronze.{b_name} ({col_sql}) VALUES ({marks})",
                        [[r.get(c) for c in col_names] for r in rows],
                    )

            for spec in mod.FBREF_SILVER_TABLES:
                slug_cases = [None]
                if spec.partitioning:
                    slug_cases.append(["2526"])
                for slugs in slug_cases:
                    tmpl_rows, _, _ = fbref_sql_helpers.run_fbref_sql(
                        spec.table_name,
                        rows_map,
                        control_run_id=RUN_ID_1,
                        season_slugs=slugs,
                    )
                    reconcile_sql = mod.build_bronze_reconciliation_sql(
                        spec.table_name,
                        control_run_id=RUN_ID_1,
                        season_slugs=slugs,
                    )
                    duck_sql = sqlglot.transpile(
                        reconcile_sql, read="trino", write="duckdb"
                    )[0].replace("iceberg.bronze.", "bronze.")
                    expected_rows, _ = con.execute(duck_sql).fetchone()
                    assert expected_rows == len(tmpl_rows), (
                        spec.table_name,
                        slugs,
                        expected_rows,
                        len(tmpl_rows),
                    )
        finally:
            con.close()


class TestRevisionLog:
    def test_revision_log_records_diff_and_refreshes_snapshot_idempotently(
        self, monkeypatch
    ):
        conn, _, executed = _mock_conn(
            [
                [],  # CREATE SCHEMA ops
                [],  # CREATE TABLE snapshot
                [],  # CREATE TABLE revision_log
                [(0,)],  # already_snapshotted == 0
                [],  # DELETE retry idempotency
                [],  # INSERT diff rows
                [],  # CREATE OR REPLACE snapshot
                [(3,)],  # COUNT revisions for dag_run_id
                [(4500,)],  # COUNT snapshot rows
            ]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, _ = _fake_ti(
            {"control_run_id": RUN_ID_1, "scope_hash": "hash-1", "season_slugs": []}
        )

        out = mod.record_fbref_revision_log(
            ti=ti, dag_run=SimpleNamespace(run_id="scheduled__2026-12-19")
        )
        assert out == {
            "status": "success",
            "dag_run_id": "scheduled__2026-12-19",
            "control_run_id": RUN_ID_1,
            "revisions_logged": 3,
            "snapshot_rows": 4500,
            "season_slugs": [],
        }
        assert any(
            sql == "DELETE FROM iceberg.ops.fbref_match_revision_log WHERE dag_run_id = 'scheduled__2026-12-19'"
            for sql in executed
        )
        assert any(
            "date_and_score_changed" in sql and "IS DISTINCT FROM" in sql
            for sql in executed
        )
        assert any(
            sql.startswith("CREATE OR REPLACE TABLE iceberg.ops.fbref_match_snapshot")
            for sql in executed
        )

    def test_revision_log_retry_after_snapshot_commit_preserves_attempt1_rows(
        self, monkeypatch
    ):
        conn, _, executed = _mock_conn(
            [
                [],  # CREATE SCHEMA ops
                [],  # CREATE TABLE snapshot
                [],  # CREATE TABLE revision_log
                [(4500,)],  # already_snapshotted > 0
                [(3,)],  # COUNT revisions for dag_run_id
                [(4500,)],  # COUNT snapshot rows
            ]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, _ = _fake_ti(
            {"control_run_id": RUN_ID_1, "scope_hash": "hash-1", "season_slugs": []}
        )

        out = mod.record_fbref_revision_log(
            ti=ti, dag_run=SimpleNamespace(run_id="scheduled__2026-12-19")
        )
        assert out["revisions_logged"] == 3
        assert out["snapshot_rows"] == 4500
        assert not any("DELETE FROM" in sql for sql in executed)
        assert not any("INSERT INTO" in sql for sql in executed)
        assert not any("CREATE OR REPLACE" in sql for sql in executed)

    def test_revision_log_scopes_snapshot_refresh_atomically_on_bounded_canary(
        self, monkeypatch
    ):
        conn, _, executed = _mock_conn(
            [
                [],  # CREATE SCHEMA ops
                [],  # CREATE TABLE snapshot
                [],  # CREATE TABLE revision_log
                [(0,)],  # already_snapshotted == 0
                [],  # DELETE revision_log for dag_run_id
                [],  # INSERT revision_log
                [],  # DROP snapshot stage
                [],  # CREATE snapshot stage
                [],  # CREATE OR REPLACE snapshot from stage
                [],  # finally DROP snapshot stage
                [(1,)],  # COUNT revisions
                [(120,)],  # COUNT snapshot
            ]
        )
        monkeypatch.setattr(mod, "_open_trino_connection", lambda **kw: conn)
        ti, _ = _fake_ti(
            {
                "control_run_id": RUN_ID_1,
                "scope_hash": "hash-1",
                "season_slugs": ["2526"],
            }
        )

        out = mod.record_fbref_revision_log(ti=ti, run_id="canary__1")
        assert out["season_slugs"] == ["2526"]
        assert out["revisions_logged"] == 1
        assert any(
            sql.startswith("CREATE TABLE iceberg.ops.fbref_match_snapshot__stage")
            and "WHERE season NOT IN ('2526')" in sql
            and "WHERE season IN ('2526')" in sql
            for sql in executed
        )
        assert any(
            "CREATE OR REPLACE TABLE iceberg.ops.fbref_match_snapshot" in sql
            and "SELECT * FROM iceberg.ops.fbref_match_snapshot__stage" in sql
            for sql in executed
        )
        assert executed[-3] == "DROP TABLE IF EXISTS iceberg.ops.fbref_match_snapshot__stage"
        assert not any(
            sql.startswith("DELETE FROM iceberg.ops.fbref_match_snapshot")
            for sql in executed
        )

    def test_revision_log_sql_executes_in_duckdb_with_date_and_score_diffs(self):
        con = duckdb.connect(":memory:")
        try:
            con.execute("CREATE SCHEMA silver")
            con.execute("CREATE SCHEMA ops")
            con.execute(
                """
                CREATE TABLE silver.fbref_matches (
                    source_competition_id VARCHAR,
                    source_season_id VARCHAR,
                    match_id VARCHAR,
                    season VARCHAR,
                    match_date DATE,
                    home_goals INTEGER,
                    away_goals INTEGER,
                    score_raw VARCHAR,
                    is_completed BOOLEAN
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
                INSERT INTO ops.fbref_match_snapshot VALUES
                ('9', '2025-2026', 'm_same', '2526', DATE '2025-08-16', 2, 1, '2-1', true, 'r0', 'dr-0', CURRENT_TIMESTAMP),
                ('9', '2025-2026', 'm_date', '2526', DATE '2025-08-16', NULL, NULL, NULL, false, 'r0', 'dr-0', CURRENT_TIMESTAMP),
                ('9', '2025-2026', 'm_score', '2526', DATE '2025-08-17', NULL, NULL, NULL, false, 'r0', 'dr-0', CURRENT_TIMESTAMP),
                ('9', '2025-2026', 'm_both', '2526', DATE '2025-08-18', 1, 0, '1-0', true, 'r0', 'dr-0', CURRENT_TIMESTAMP)
                """
            )
            con.execute(
                """
                INSERT INTO silver.fbref_matches VALUES
                ('9', '2025-2026', 'm_same', '2526', DATE '2025-08-16', 2, 1, '2-1', true),
                ('9', '2025-2026', 'm_date', '2526', DATE '2025-08-19', NULL, NULL, NULL, false),
                ('9', '2025-2026', 'm_score', '2526', DATE '2025-08-17', 3, 1, '3-1', true),
                ('9', '2025-2026', 'm_both', '2526', DATE '2025-08-20', 2, 0, '2-0', true)
                """
            )

            insert_sql = sqlglot.transpile(
                mod.build_revision_log_insert_sql(
                    dag_run_id="dr-1", control_run_id=RUN_ID_1
                ),
                read="trino",
                write="duckdb",
            )[0].replace("iceberg.ops.", "ops.").replace("iceberg.silver.", "silver.")
            con.execute(insert_sql)

            rows = con.execute(
                "SELECT match_id, change_kind FROM ops.fbref_match_revision_log ORDER BY match_id"
            ).fetchall()
            assert rows == [
                ("m_both", "date_and_score_changed"),
                ("m_date", "date_changed"),
                ("m_score", "score_changed"),
            ]
        finally:
            con.close()

    def test_scope_generations_sql_uses_output_aliases_in_order_by(self):
        sql = mod._SCOPE_GENERATIONS_SQL
        assert "ORDER BY exported_at DESC, control_run_id DESC" in sql
        order_tail = sql.split("ORDER BY", 1)[1]
        assert "TRIM(" not in order_tail
        assert "MAX(" not in order_tail

        con = duckdb.connect(":memory:")
        try:
            con.execute("CREATE SCHEMA bronze")
            con.execute(
                """
                CREATE TABLE bronze.fbref_target_scope (
                    source VARCHAR,
                    control_run_id VARCHAR,
                    scope_hash VARCHAR,
                    exported_at TIMESTAMP,
                    eligible_male BOOLEAN
                )
                """
            )
            con.execute(
                """
                INSERT INTO bronze.fbref_target_scope VALUES
                ('fbref', 'run-old', 'h1', TIMESTAMP '2026-12-18 20:00:00', true),
                ('fbref', 'run-new', 'h2', TIMESTAMP '2026-12-19 09:00:00', true)
                """
            )
            duck_sql = (
                sqlglot.transpile(sql, read="trino", write="duckdb")[0]
                .replace("iceberg.bronze.", "bronze.")
            )
            rows = con.execute(duck_sql).fetchall()
            assert [r[0] for r in rows] == ["run-new", "run-old"]
        finally:
            con.close()

    def test_coerce_utc_datetime_strips_datetime_subclasses(self):
        class NaiveSubDatetime(datetime):
            def __sub__(self, other):
                res = super().__sub__(other)
                return res.replace(tzinfo=None) if isinstance(res, datetime) else res

        sub_dt = NaiveSubDatetime(2026, 12, 19, 9, 15, 0, tzinfo=timezone.utc)
        coerced = mod._coerce_utc_datetime(sub_dt)
        assert type(coerced) is datetime
        assert coerced.tzinfo == timezone.utc
        assert (coerced - timedelta(hours=48)).tzinfo == timezone.utc

    def test_semantic_scope_sql_executes_in_duckdb_with_canonical_tiebreak(self):
        con = duckdb.connect(":memory:")
        try:
            con.execute("CREATE SCHEMA bronze")
            con.execute(
                """
                CREATE TABLE bronze.fbref_target_scope (
                    source VARCHAR,
                    control_run_id VARCHAR,
                    source_competition_id VARCHAR,
                    source_season_id VARCHAR,
                    legacy_league VARCHAR,
                    competition_name VARCHAR,
                    scope_kind VARCHAR,
                    scope_hash VARCHAR,
                    exported_at TIMESTAMP,
                    eligible_male BOOLEAN
                )
                """
            )
            con.execute(
                """
                INSERT INTO bronze.fbref_target_scope VALUES
                ('fbref', '11111111-2222-3333-4444-555555555555', '9', '2025-2026', 'eng_premier_league', 'Premier League', 'canonical', 'h1-a', TIMESTAMP '2026-12-20 08:00:00', true),
                ('fbref', '11111111-2222-3333-4444-555555555555', '9', '2025-2026', 'eng_premier_league', 'Premier League Alt', 'noncanonical', 'h1-b', TIMESTAMP '2026-12-20 09:00:00', true),
                ('fbref', '11111111-2222-3333-4444-555555555555', '12', '2025', 'bra_serie_a', 'Serie A', 'canonical', 'h1-c', TIMESTAMP '2026-12-20 08:00:00', true),
                ('fbref', '11111111-2222-3333-4444-555555555555', '999', '2025', 'women', 'Women League', 'canonical', 'h1-d', TIMESTAMP '2026-12-20 08:00:00', false),
                ('fbref', 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee', '9', '2025-2026', 'eng_premier_league', 'Premier League', 'canonical', 'h2-a', TIMESTAMP '2026-12-21 08:00:00', true),
                ('fbref', 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee', '12', '2025', 'bra_serie_a', 'Serie A', 'canonical', 'h2-c', TIMESTAMP '2026-12-21 08:00:00', true)
                """
            )
            q1 = (
                sqlglot.transpile(
                    mod._build_semantic_scope_sql("11111111-2222-3333-4444-555555555555"),
                    read="trino",
                    write="duckdb",
                )[0].replace("iceberg.bronze.", "bronze.")
            )
            q2 = (
                sqlglot.transpile(
                    mod._build_semantic_scope_sql("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
                    read="trino",
                    write="duckdb",
                )[0].replace("iceberg.bronze.", "bronze.")
            )
            rows1 = con.execute(q1).fetchall()
            rows2 = con.execute(q2).fetchall()
            assert rows1 == [
                ("12", "2025", "bra_serie_a", "Serie A"),
                ("9", "2025-2026", "eng_premier_league", "Premier League"),
            ]
            assert rows1 == rows2
            assert mod._compute_semantic_scope_hash(rows1) == mod._compute_semantic_scope_hash(rows2)
        finally:
            con.close()
