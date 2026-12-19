"""Orchestration contract of ``dag_espn_history`` (#1509).

The DAG file lives in ``deploy/espn/dags/`` (the espn-live DAG folder, #1507),
so it is imported by path under the Airflow stubs of this package.
"""

from __future__ import annotations

import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from scrapers.espn import history

DAG_FILE = Path(__file__).resolve().parents[3] / "deploy" / "espn" / "dags" / "dag_espn_history.py"

pytestmark = pytest.mark.unit


@pytest.fixture
def dag_module():
    from airflow.operators.python import PythonOperator

    PythonOperator._instances.clear()
    spec = importlib.util.spec_from_file_location("dag_espn_history_under_test", DAG_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module._real_run_deep = module._run_deep
    module._run_deep = lambda trino, context, *, deadline=None: {"reason": "offline stub"}
    return module


def _task(task_id: str):
    from airflow.operators.python import PythonOperator

    return next(task for task in PythonOperator._instances if task.task_id == task_id)


def test_every_30_minutes_one_run_paused_on_creation(dag_module) -> None:
    kwargs = dag_module.dag._dag_kwargs
    assert kwargs["dag_id"] == "dag_espn_history"
    assert kwargs["schedule"] == "7,37 * * * *"
    assert kwargs["max_active_runs"] == 1
    assert kwargs["catchup"] is False
    assert kwargs["is_paused_upon_creation"] is True


def test_run_is_below_the_live_lane_and_bounded_in_time(dag_module) -> None:
    prepare, run = _task("prepare"), _task("run_history")

    assert prepare.downstream_task_ids == {"run_history"}
    assert run._init_kwargs["pool"] == "espn_history"
    assert run._init_kwargs["priority_weight"] == 1
    assert run._init_kwargs["weight_rule"] == "absolute"
    assert run._init_kwargs["execution_timeout"] == timedelta(minutes=18)
    assert dag_module.BUDGET == timedelta(minutes=12)
    assert dag_module.dag._dag_kwargs["dagrun_timeout"] == timedelta(minutes=20)
    assert run._init_kwargs["retries"] == 0


def test_runs_leave_a_delivery_window_between_them(dag_module, monkeypatch, tmp_path) -> None:
    # busy_reason of auto_deliver (cron */5) waits for a history run.  Scenario:
    # the DAG run starts at :00, prepare and queueing take 7 min, the write after
    # the budget runs long.  The runner deadline is the DAG run start + budget
    # (not the task start), and the scheduler ends the DAG run at DAGRUN_TIMEOUT
    # at the latest, so the ticks :20 and :25 see no running history before the
    # next run at :30.
    assert dag_module.SCHEDULE == "7,37 * * * *"
    start = datetime(2026, 10, 1, 3, 0, tzinfo=timezone.utc)
    task_start = start + timedelta(minutes=7)
    monkeypatch.setattr(history, "default_stop_file", lambda: tmp_path / "history.off")
    monkeypatch.setattr(dag_module, "_client", lambda: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(dag_module, "_trino", lambda: SimpleNamespace(connection="conn"))
    seen = {}
    monkeypatch.setattr(history, "run_history",
                        lambda **kw: seen.update(kw) or history.HistoryRun(history.ERROR, 0, 0, 0))

    dag_module.run_history(run_id="r", dag_run=SimpleNamespace(start_date=start))

    assert seen["deadline"] == start + timedelta(minutes=12)
    write_overrun = timedelta(minutes=6)            # accumulated batch + journal after the budget
    end = min(seen["deadline"] + write_overrun,
              task_start + dag_module.TASK_TIMEOUT,
              start + dag_module.dag._dag_kwargs["dagrun_timeout"])
    assert end <= start + timedelta(minutes=20)
    next_start = start + timedelta(minutes=30)
    free_ticks = [start + timedelta(minutes=m) for m in range(0, 30, 5)
                  if end <= start + timedelta(minutes=m) < next_start]
    assert free_ticks == [start + timedelta(minutes=20), start + timedelta(minutes=25)]
    assert next_start - (start + dag_module.dag._dag_kwargs["dagrun_timeout"]) >= timedelta(minutes=10)


def test_prepare_creates_the_queue_table(dag_module, monkeypatch) -> None:
    from scrapers.espn import bronze_schema, trino_manager

    writer = object()
    ensured_writers = []
    monkeypatch.setattr(trino_manager, "EspnIcebergWriter", lambda: writer)
    monkeypatch.setattr(bronze_schema, "ensure_bronze_tables", ensured_writers.append)
    sql: list[str] = []

    class Cursor:
        def execute(self, statement):
            sql.append(statement)

        def fetchall(self):
            return []

        def close(self):
            pass

    monkeypatch.setattr(
        dag_module, "_trino", lambda: SimpleNamespace(connection=SimpleNamespace(cursor=Cursor))
    )

    dag_module.prepare()

    assert ensured_writers == [writer]
    assert any(history.QUEUE_TABLE in statement and "CREATE TABLE" in statement for statement in sql)
    assert any("espn_request_journal_v1" in statement for statement in sql)


def test_stop_file_skips_the_run(dag_module, monkeypatch, tmp_path) -> None:
    stop = tmp_path / "history.off"
    stop.touch()
    monkeypatch.setattr(history, "default_stop_file", lambda: stop)
    monkeypatch.setattr(history, "run_history", lambda **_: pytest.fail("run despite the stop file"))
    monkeypatch.setattr(dag_module, "_trino", lambda: pytest.fail("Trino despite the stop file"))

    assert dag_module.run_history(run_id="r") == {"reason": "stopped"}


def test_run_uses_the_history_lane_scope_budget_and_stop_file(dag_module, monkeypatch, tmp_path) -> None:
    stop = tmp_path / "history.off"
    monkeypatch.setattr(history, "default_stop_file", lambda: stop)
    closed = []
    client = SimpleNamespace(close=lambda: closed.append(True))
    trino = SimpleNamespace(connection="conn")
    monkeypatch.setattr(dag_module, "_client", lambda: client)
    monkeypatch.setattr(dag_module, "_trino", lambda: trino)
    seen = {}

    def fake_run(**kwargs):
        seen.update(kwargs)
        return history.HistoryRun(history.IDLE, 380, 0, 1)

    monkeypatch.setattr(history, "run_history", fake_run)
    before = datetime.now(timezone.utc)

    result = dag_module.run_history(run_id="scheduled__1")

    assert result["reason"] == "idle" and result["matches"] == 380
    assert seen["client"] is client and seen["conn"] == "conn" and seen["stop_file"] == stop
    from scrapers.espn.history import load_scope

    assert seen["scope"] == load_scope() and seen["run_id"] == "scheduled__1"
    assert seen["task_id"] == "run_history"
    from scrapers.espn import ready_replace

    assert seen["child_trino_factory"] is dag_module._trino
    assert seen["replace_frame"] is ready_replace.replace_ready_frame
    assert timedelta(minutes=11) < seen["deadline"] - before <= timedelta(minutes=12, seconds=5)
    assert closed == [True]


def test_client_is_on_the_history_lane(dag_module, monkeypatch, tmp_path) -> None:
    monkeypatch.setenv("ESPN_GATE_STATE_PATH", str(tmp_path / "gate.json"))
    monkeypatch.setenv("ESPN_RAW_STORE_URI", f"file://{tmp_path}/raw")
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "ALL_PROXY", "all_proxy"):
        monkeypatch.delenv(name, raising=False)
    client = dag_module._client()
    assert client.lane == "history" and client.gate.lane == "history"


def test_deep_stage_keeps_shared_history_deadline(dag_module, monkeypatch, tmp_path):
    import scrapers.espn.deep as deep
    import scrapers.espn.transport as transport
    from scrapers.espn import denominator

    start = datetime.now(timezone.utc)
    seen = {}
    closed = []
    monkeypatch.setattr(transport, "EspnHttpClient", lambda **kw: SimpleNamespace(close=lambda: closed.append(True)))
    monkeypatch.setattr(denominator, "load_denominator", lambda: "denominator")
    monkeypatch.setattr(deep, "run_deep", lambda **kw: seen.update(kw) or {"reason": "idle"})
    monkeypatch.setenv("ESPN_GATE_STATE_PATH", str(tmp_path / "gate.json"))
    trino = SimpleNamespace(connection="conn")
    dag_module._real_run_deep(trino, {"dag_run": SimpleNamespace(start_date=start), "run_id": "r"})
    from scrapers.espn import ready_replace
    assert seen["deadline"] == start + timedelta(minutes=3)
    assert seen["run_id"] == "r" and closed == [True]
    assert seen["replace_frame"] is ready_replace.replace_ready_frame


def test_deep_runs_on_first_half_of_hour_and_skips_odd_ticks_unless_history_idle(dag_module, monkeypatch, tmp_path):
    stop = tmp_path / "history.off"
    monkeypatch.setattr(history, "default_stop_file", lambda: stop)
    monkeypatch.setattr(dag_module, "_client", lambda: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(dag_module, "_trino", lambda: SimpleNamespace(connection="conn"))

    deep_calls = []
    monkeypatch.setattr(
        dag_module, "_run_deep",
        lambda trino, ctx, deadline=None: deep_calls.append(deadline) or {"reason": "ok"},
    )

    # First half of hour (:07): deep runs first, history runs after.
    monkeypatch.setattr(history, "run_history", lambda **kw: history.HistoryRun(history.BUDGET, 80, 0, 2))
    even_start = datetime(2026, 12, 10, 4, 7, tzinfo=timezone.utc)
    res_even = dag_module.run_history(run_id="even", dag_run=SimpleNamespace(start_date=even_start))
    assert res_even["deep"] == {"reason": "ok"}
    assert deep_calls == [None]

    # Second half of hour (:37) while history is busy: deep is skipped so history keeps all 12 min.
    deep_calls.clear()
    odd_start = datetime(2026, 12, 10, 4, 37, tzinfo=timezone.utc)
    res_odd = dag_module.run_history(run_id="odd", dag_run=SimpleNamespace(start_date=odd_start))
    assert res_odd["deep"] == {"reason": "alternating_tick"}
    assert deep_calls == []

    # Second half of hour (:37) when history finishes IDLE with time remaining: deep runs as fallback.
    deep_calls.clear()
    future_odd = datetime.now(timezone.utc).replace(minute=37, second=0, microsecond=0) + timedelta(hours=1)
    monkeypatch.setattr(history, "run_history", lambda **kw: history.HistoryRun(history.IDLE, 0, 0, 0))
    res_idle = dag_module.run_history(run_id="idle", dag_run=SimpleNamespace(start_date=future_odd))
    assert res_idle["deep"] == {"reason": "ok"}
    assert deep_calls == [future_odd + dag_module.BUDGET]


def test_store_and_prepare_use_zero_trino_pyiceberg_on_sql_catalog(
    dag_module, monkeypatch, tmp_path
) -> None:
    """#2730: dag_espn_history creates all 5 Bronze and 4 ops tables via PyIceberg without Trino."""
    from pyiceberg.catalog.sql import SqlCatalog
    from scrapers.espn import trino_manager
    from scrapers.espn.trino_manager import EspnIcebergWriter

    store = dag_module._trino()
    assert type(store) is EspnIcebergWriter
    assert store.uses_pyiceberg is True
    assert store.connection is store

    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def catalog_factory():
        return SqlCatalog(
            "test_dag_history",
            uri=f"sqlite:///{db_path}",
            warehouse=warehouse.as_uri(),
        )

    monkeypatch.setattr(
        trino_manager,
        "EspnIcebergWriter",
        lambda *a, **kw: EspnIcebergWriter(*a, catalog_factory=catalog_factory, **kw),
    )
    dag_module.prepare()

    verify_writer = EspnIcebergWriter(catalog_factory=catalog_factory).pyiceberg_writer
    for tbl in ("espn_match", "espn_match_lineup", "espn_team_stats", "espn_match_events", "espn_plays"):
        assert verify_writer.load_table("bronze", tbl) is not None
    for ops_tbl in (
        "espn_request_journal_v1",
        "espn_history_queue_v1",
        "espn_depth_v1",
        "espn_deep_retry_v1",
        "espn_deep_player_retry_v1",
    ):
        assert verify_writer.load_table("ops", ops_tbl) is not None
