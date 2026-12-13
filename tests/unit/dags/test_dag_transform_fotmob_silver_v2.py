"""Topology and callable contracts for the trigger-only FotMob Silver v2 DAG (#2020)."""

from __future__ import annotations

import importlib
import sys
from contextlib import contextmanager
from datetime import timedelta

from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.unit


def _reload():
    from airflow.operators.python import PythonOperator

    PythonOperator._instances.clear()
    sys.modules.pop("dag_transform_fotmob_silver_v2", None)
    sys.modules.pop("dags.dag_transform_fotmob_silver_v2", None)
    return importlib.import_module("dag_transform_fotmob_silver_v2")


def _tasks():
    from airflow.operators.python import PythonOperator

    return {task.task_id: task for task in PythonOperator._instances}


class _TI:
    def __init__(self, xcoms):
        self.xcoms = xcoms

    def xcom_pull(self, task_ids):
        if isinstance(task_ids, list):
            return [self.xcoms.get(task_id) for task_id in task_ids]
        return self.xcoms.get(task_ids)


def _context(mode="build", rebuilt=(0, 0, 0)):
    run = {"active_slot": "a", "revision": 3, "build_slot": "b"}
    xcoms = {"bootstrap_reader": run, **dict(zip(
        ["build_match_tables", "build_season_tables", "build_global_tables"], rebuilt))}
    return {"params": {"mode": mode}, "ti": _TI(xcoms), "run_id": "manual__1"}


def test_trigger_only_dag_runs_five_tasks_in_order():
    module = _reload()
    tasks = _tasks()
    kwargs = module.dag._dag_kwargs

    assert module.dag.schedule is None
    assert kwargs["catchup"] is False
    assert kwargs["max_active_runs"] == 1
    assert kwargs["max_active_tasks"] == 1
    assert set(kwargs["params"]) == {
        "max_partitions_per_batch", "entity_buckets", "full_rebuild", "mode",
    }
    assert kwargs["params"]["mode"].default == "build"
    order = ["bootstrap_reader", "build_match_tables", "build_season_tables",
             "build_global_tables", "switch_reader"]
    assert set(tasks) == set(order)
    for upstream, downstream in zip(order, order[1:]):
        assert tasks[upstream].downstream_task_ids == {downstream}
        assert tasks[downstream].upstream_task_ids == {upstream}
    for task_id, family in module.BUILD_TASKS.items():
        assert tasks[task_id].op_kwargs == {"family": family}
        assert tasks[task_id]._init_kwargs["execution_timeout"] == timedelta(hours=6)


def test_config_always_builds_all_competitions_and_tables():
    module = _reload()
    cfg = module._config({"competitions": [47], "tables": ["fotmob_matches"], "entity_buckets": {},
                          "full_rebuild": True, "mode": "rollback"})
    assert cfg.competitions == ()
    assert cfg.tables == module.build.ALL_TABLES
    assert module.build.slot_spec(cfg).state_selected is True
    assert cfg.entity_buckets is None and cfg.full_rebuild is False
    assert cfg.sql_dir.is_dir()


def _patch_cursor(monkeypatch, module, calls):
    @contextmanager
    def cursor():
        yield "cur"

    def switch_reader(cur, cfg, *, mode, **kw):
        calls.append(("advance" if mode == "build" else mode, kw))
        return kw

    monkeypatch.setattr(module, "_cursor", cursor)
    monkeypatch.setattr(module.build, "switch_reader", switch_reader)


def test_switch_advances_on_empty_input(monkeypatch):
    module = _reload()
    calls = []
    _patch_cursor(monkeypatch, module, calls)
    module._switch_reader(**_context(rebuilt=(0, None, 0)))
    assert calls == [("advance", {"expected_revision": 3, "actor": "manual__1"})]


def test_switch_advances_with_run_id_actor(monkeypatch):
    module = _reload()
    calls = []
    _patch_cursor(monkeypatch, module, calls)
    module._switch_reader(**_context(rebuilt=(2, 0, 1)))
    assert calls == [("advance", {"expected_revision": 3, "actor": "manual__1"})]


def test_rollback_mode_builds_nothing_and_rolls_back(monkeypatch):
    module = _reload()
    calls = []
    _patch_cursor(monkeypatch, module, calls)
    assert module._build("match", **_context(mode="rollback")) == 0
    module._switch_reader(**_context(mode="rollback"))
    assert calls == [("rollback", {"expected_revision": 3, "actor": "manual__1"})]


@pytest.mark.parametrize('size', [-1, 11, 100])
def test_production_batch_cap_cannot_be_overridden(size):
    module = _reload()
    with pytest.raises(ValueError, match='1–10'):
        module._config({'max_partitions_per_batch': size})


def test_cursor_uses_fotmob_source_connection(monkeypatch):
    module = _reload()
    import trino
    from utils.silver_tasks import _PARTITION_STAGED_SESSION_PROPERTIES

    calls = []
    cursor = object()
    closed = []
    connection = SimpleNamespace(
        cursor=lambda: cursor, close=lambda: closed.append(True)
    )
    monkeypatch.setenv("TRINO_SRC_FOTMOB_PASSWORD", "synthetic-source")
    monkeypatch.setenv("TRINO_HOST", "trino.example")
    monkeypatch.setenv("TRINO_PORT", "9443")
    monkeypatch.setattr(
        trino.auth, "BasicAuthentication",
        lambda user, password: ("basic", user, password),
    )
    monkeypatch.setattr(
        trino.dbapi, "connect", lambda **kwargs: calls.append(kwargs) or connection
    )
    import utils.silver_tasks as shared
    monkeypatch.setattr(
        shared, "_get_trino_connection",
        lambda **kwargs: pytest.fail("shared Trino helper must not be used"),
    )

    with module._cursor() as admitted:
        assert admitted._cursor is cursor

    assert closed == [True]
    assert len(calls) == 1
    kwargs = calls[0]
    assert kwargs["user"] == "src_fotmob"
    assert kwargs["source"] == "fotmob:silver"
    assert kwargs["host"] == "trino.example"
    assert kwargs["port"] == 9443
    assert kwargs["catalog"] == "iceberg"
    assert kwargs["http_scheme"] == "https"
    assert kwargs["auth"] == ("basic", "src_fotmob", "synthetic-source")
    assert kwargs["verify"] is False
    assert kwargs["session_properties"] == {
        **_PARTITION_STAGED_SESSION_PROPERTIES, **module.build.SESSION_PROPERTIES
    }


def test_cursor_requires_fotmob_source_password(monkeypatch):
    module = _reload()
    import trino
    monkeypatch.delenv("TRINO_SRC_FOTMOB_PASSWORD", raising=False)
    monkeypatch.setattr(
        trino.dbapi, "connect",
        lambda **kwargs: pytest.fail("connect must not be called without source password"),
    )
    with pytest.raises(RuntimeError, match="TRINO_SRC_FOTMOB_PASSWORD"):
        with module._cursor():
            pass


def test_admitted_cursor_delegates_close_and_context_manager(monkeypatch):
    module = _reload()
    import trino

    events = []

    class InnerCursor:
        def __enter__(self):
            events.append("inner_enter")
            return self

        def __exit__(self, exc_type, exc, tb):
            events.append(("inner_exit", exc_type))
            self.close()
            return False

        def close(self):
            events.append("inner_close")

    inner = InnerCursor()
    connection = SimpleNamespace(
        cursor=lambda: inner,
        close=lambda: events.append("conn_close"),
    )
    monkeypatch.setenv("TRINO_SRC_FOTMOB_PASSWORD", "synthetic-source")
    monkeypatch.setattr(trino.auth, "BasicAuthentication", lambda u, p: ("basic", u, p))
    monkeypatch.setattr(trino.dbapi, "connect", lambda **kw: connection)

    with module._cursor() as admitted:
        assert isinstance(admitted, module.AdmittedCursor)
        assert admitted._cursor is inner

    assert events == [
        "inner_enter",
        ("inner_exit", None),
        "inner_close",
        "conn_close",
    ]

    events.clear()
    from utils.fotmob_silver_admission import AdmittedCursor as SharedAdmittedCursor

    assert module.AdmittedCursor is SharedAdmittedCursor
    with SharedAdmittedCursor(
        SimpleNamespace(close=lambda: events.append("shared_cm_close"))
    ) as shared_cur:
        assert shared_cur is not None
    assert events == ["shared_cm_close"]

    events.clear()
    direct = SharedAdmittedCursor(SimpleNamespace(close=lambda: events.append("direct_close")))
    direct.close()
    assert events == ["direct_close"]
