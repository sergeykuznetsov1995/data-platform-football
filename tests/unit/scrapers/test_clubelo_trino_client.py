"""ClubElo source authentication and zero-Trino PyIceberg writer tests (#2132, #2732)."""

from datetime import date, datetime
import importlib.util
import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock, call, sentinel

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
import pytest
import requests
import trino.auth
import trino.dbapi

from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteSpec
from scrapers.base.trino_manager import TrinoTableManager
from scrapers.clubelo import daily, history
from scrapers.clubelo.trino_client import (
    SNAPSHOT_SOURCE,
    SNAPSHOT_STAMP,
    ClubEloIcebergWriter,
    ClubEloTrinoTableManager,
)


ARCHIVE = Path(__file__).resolve().parents[3] / "scripts" / "clubelo_freeze_archive.py"
PASSWORD_VAR = "TRINO_SRC_CLUBELO_PASSWORD"
STORES = (daily.IcebergDailyStore, history.IcebergHistoryStore)


def _sql_catalog_factory(tmp_path: Path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "clubelo_test",
            **{
                "uri": f"sqlite:///{db_path}",
                "warehouse": warehouse.as_uri(),
            },
        )

    return factory


def load_archive(monkeypatch):
    spec = importlib.util.spec_from_file_location("archive_under_another_name", ARCHIVE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def dbapi(monkeypatch):
    monkeypatch.setenv("TRINO_HOST", "source.test")
    monkeypatch.delenv("TRINO_PORT", raising=False)
    monkeypatch.setenv("TRINO_USER", "airflow")
    monkeypatch.setenv("TRINO_PASSWORD", "generic-test-password")
    monkeypatch.setenv(PASSWORD_VAR, "source-test-password")
    monkeypatch.setattr(TrinoTableManager, "_trino_unreachable", False)
    auth = Mock(return_value=sentinel.auth)
    connect = Mock(side_effect=lambda **kwargs: Mock())
    monkeypatch.setattr(trino.auth, "BasicAuthentication", auth)
    monkeypatch.setattr(trino.dbapi, "connect", connect)
    return connect, auth


def session_call(host="source.test", port=8443, catalog="iceberg"):
    return call(host=host, port=port, catalog=catalog, user="src_clubelo",
                http_scheme="https", verify=False, auth=sentinel.auth)


def test_trino_manager_opens_lazily_and_reauthenticates(monkeypatch, dbapi):
    connect, auth = dbapi
    manager = ClubEloTrinoTableManager()
    connect.assert_not_called()
    first = manager.connection
    first.cursor.return_value.execute.assert_called_once_with("SELECT 1")
    assert manager.connection is first
    manager._reset_connection()
    monkeypatch.setenv(PASSWORD_VAR, "rotated-test-password")
    assert manager.connection is not first
    assert connect.call_args_list == [session_call(), session_call()]
    assert auth.call_args_list == [call("src_clubelo", "source-test-password"),
                                   call("src_clubelo", "rotated-test-password")]
    manager._reset_connection()
    monkeypatch.delenv(PASSWORD_VAR)
    with pytest.raises(RuntimeError, match=PASSWORD_VAR):
        _ = manager.connection
    assert connect.call_count == 2
    assert not TrinoTableManager._trino_unreachable


def test_explicit_trino_manager_settings_win_over_environment(monkeypatch, dbapi):
    connect, _ = dbapi
    monkeypatch.setenv("TRINO_PORT", "18443")
    manager = ClubEloTrinoTableManager(host="explicit.test", port=9443, catalog="archive")
    assert manager.connection is not None
    assert connect.call_args == session_call("explicit.test", 9443, "archive")


@pytest.mark.parametrize("port", [None, "18443"])
def test_archive_opens_fresh_source_sessions(port, monkeypatch, dbapi):
    connect, auth = dbapi
    if port is None:
        monkeypatch.delenv("TRINO_PASSWORD")
    else:
        monkeypatch.setenv("TRINO_PORT", port)
    archive = load_archive(monkeypatch)
    assert archive._connect() is not archive._connect()
    assert connect.call_args_list == [session_call(port=int(port or 8443))] * 2
    assert auth.call_args_list == [call("src_clubelo", "source-test-password")] * 2


@pytest.mark.parametrize("password", [None, ""])
def test_missing_source_password_stops_trino_operations_only(password, monkeypatch, dbapi):
    connect, auth = dbapi
    if password is None:
        monkeypatch.delenv(PASSWORD_VAR)
    else:
        monkeypatch.setenv(PASSWORD_VAR, password)
    archive = load_archive(monkeypatch)
    for operation in (ClubEloTrinoTableManager, archive._connect):
        with pytest.raises(RuntimeError, match=PASSWORD_VAR) as exc:
            operation()
        assert "generic-test-password" not in str(exc.value)
    connect.assert_not_called()
    auth.assert_not_called()


@pytest.mark.parametrize("store_cls", STORES)
def test_zero_trino_stores_and_writer_need_no_trino_credentials(store_cls, monkeypatch, dbapi):
    connect, auth = dbapi
    monkeypatch.delenv(PASSWORD_VAR)
    writer = ClubEloIcebergWriter()
    assert isinstance(writer, PyIcebergBronzeWriter)
    assert writer.source == SNAPSHOT_SOURCE == "clubelo"
    assert not hasattr(writer, "_trino_manager")
    store = store_cls()
    assert isinstance(store.writer, ClubEloIcebergWriter)
    store.close()
    connect.assert_not_called()
    auth.assert_not_called()


def test_run_default_entrypoints_make_zero_trino_calls_without_password(monkeypatch, dbapi):
    connect, auth = dbapi
    monkeypatch.delenv(PASSWORD_VAR)
    monkeypatch.setattr(requests, "Session", lambda: Mock(__enter__=lambda s: s, __exit__=lambda *a: None))
    monkeypatch.setattr(daily, "ClubEloTransport", lambda s: Mock(__enter__=lambda x: x, __exit__=lambda *a: None))
    monkeypatch.setattr(history, "ClubEloTransport", lambda s, **kw: Mock(__enter__=lambda x: x, __exit__=lambda *a: None))
    monkeypatch.setattr(daily, "run_daily", lambda transport, store, hist_store: {"written": True, "store": store, "hist": hist_store})
    monkeypatch.setattr(history, "run_history", lambda transport, store, **kw: {"pages_ok": 1, "store": store})

    d_res = daily.run_default()
    h_res = history.run_default()
    assert d_res["written"] is True and isinstance(d_res["store"].writer, ClubEloIcebergWriter)
    assert h_res["pages_ok"] == 1 and isinstance(h_res["store"].writer, ClubEloIcebergWriter)
    connect.assert_not_called()
    auth.assert_not_called()


@pytest.mark.parametrize("store", STORES)
def test_injected_writer_needs_no_credentials(store, monkeypatch, dbapi):
    monkeypatch.delenv(PASSWORD_VAR)
    assert store(writer=sentinel.writer).writer is sentinel.writer
    dbapi[0].assert_not_called()


def test_pyiceberg_commits_stamp_dpf_source_clubelo_and_keep_snapshot_stamp(tmp_path, dbapi):
    """Every direct PyIceberg commit stamps dpf.source='clubelo' for the Trino meter (#2132, #2732)."""
    connect, _ = dbapi
    writer = ClubEloIcebergWriter(catalog_factory=_sql_catalog_factory(tmp_path))
    schema = pa.schema([
        ("rating_date", pa.date32()),
        ("club_key", pa.string()),
        ("elo", pa.int32()),
        ("_ingested_at", pa.timestamp("us")),
        ("_batch_id", pa.string()),
    ])
    writer.ensure_table("bronze", "clubelo_stamp_check", schema, partition_columns=("rating_date",))
    d1 = date(2026, 9, 22)
    t0 = datetime(2026, 9, 24, 10, 0)
    writer.commit_batch(
        [{"rating_date": d1, "club_key": "Arsenal", "elo": 1950, "_ingested_at": t0, "_batch_id": "b1"}],
        WriteSpec(
            database="bronze",
            table="clubelo_stamp_check",
            mode="replace_scope",
            natural_key=("rating_date", "club_key"),
            scope_filter={"rating_date": d1},
            source=SNAPSHOT_SOURCE,
            batch_id="b1",
        ),
    )
    writer.commit_batch(
        [{"rating_date": d1, "club_key": "Arsenal", "elo": 1960, "_ingested_at": t0, "_batch_id": "b2"}],
        WriteSpec(
            database="bronze",
            table="clubelo_stamp_check",
            mode="replace_scope",
            natural_key=("rating_date", "club_key"),
            scope_filter={"rating_date": d1},
            source=SNAPSHOT_SOURCE,
            batch_id="b2",
        ),
    )
    snapshots = writer.load_table("bronze", "clubelo_stamp_check").snapshots()
    assert len(snapshots) == 3  # initial append + delete + append
    for snap in snapshots:
        assert snap.summary.additional_properties["dpf.source"] == "clubelo"
    assert SNAPSHOT_STAMP == {"dpf.source": "clubelo", "dpf.operation": "bulk-arrow-append"}
    connect.assert_not_called()


def test_zero_trino_runtime_imports_work_without_trino_installed(tmp_path):
    """dag_ingest_clubelo runtime must not import trino or trino_client (#2732)."""
    repo_root = Path(__file__).resolve().parents[3]
    child = f"""
import sys
sys.path[:0] = [{str(repo_root)!r}, {str(repo_root / 'dags')!r}]
sys.modules["trino"] = None
sys.modules["trino.dbapi"] = None
sys.modules["trino.auth"] = None
sys.modules["scrapers.base.trino_manager"] = None
sys.modules["scrapers.clubelo.trino_auth"] = None
sys.modules["scrapers.clubelo.trino_client"] = None

from scrapers.clubelo import daily, history
from scrapers.clubelo.iceberg_writer import ClubEloIcebergWriter

w = ClubEloIcebergWriter()
ds = daily.IcebergDailyStore()
hs = history.IcebergHistoryStore()
assert isinstance(ds.writer, ClubEloIcebergWriter)
assert isinstance(hs.writer, ClubEloIcebergWriter)
ds.close()
hs.close()
print("NO_TRINO_IMPORT_OK")
"""
    res = subprocess.run(
        [sys.executable, "-I", "-c", child],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert res.returncode == 0, res.stdout + res.stderr
    assert "NO_TRINO_IMPORT_OK" in res.stdout


@pytest.mark.parametrize("password,command", [(None, "verify"), ("source-test-password", "copy")])
def test_standalone_archive_reaches_auth_check(tmp_path, password, command):
    # An isolated interpreter exercises the direct script import from outside the repo.
    env = dict(TRINO_USER="airflow", TRINO_PASSWORD="generic-test-password",
               TRINO_HOST="[", TRINO_PORT="8443")
    if password is not None:
        env[PASSWORD_VAR] = password
    child = """
import runpy
import sys

sys.modules["pyarrow"] = None
import trino.dbapi

def synthetic_connect(**kwargs):
    print("synthetic DBAPI called")
    sys.exit(0)

trino.dbapi.connect = synthetic_connect
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""
    result = subprocess.run([sys.executable, "-I", "-c", child, str(ARCHIVE), command], cwd=tmp_path,
                            env=env, capture_output=True, text=True, timeout=30)
    output = result.stdout + result.stderr
    assert "generic-test-password" not in output
    if password is None:
        assert result.returncode != 0
        assert PASSWORD_VAR in output
        assert "synthetic DBAPI called" not in output
    else:
        assert result.returncode == 0, output
        assert "synthetic DBAPI called" in output
