"""Unit tests for identity.daily_runner CLI (preflight, dry-run SqlCatalog, sync-views) (#2888)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from unittest.mock import patch

import pytest

from identity.daily_runner import _run_trino_view_sync, _split_sql_statements, main as runner_main
from identity.snapshot import InputSliceManifest, build_table_slice_entry, save_manifest_json
from identity.views import ALL_TRINO_VIEWS


def test_daily_runner_preflight_and_dry_run_idempotent(tmp_path: Path, capsys):
    state_db = tmp_path / "state" / "identity.duckdb"
    spill_dir = tmp_path / "spill"
    backup_dir = tmp_path / "human_backup"
    mon_path = tmp_path / "monitoring" / "latest.json"
    wh_dir = tmp_path / "local_wh"

    assert (
        runner_main(
            [
                "preflight",
                "--state-db", str(state_db),
                "--spill-dir", str(spill_dir),
                "--human-backup-dir", str(backup_dir),
                "--monitoring-out", str(mon_path),
                "--slices-dir", str(tmp_path / "slices"),
                "--skip-window-check",
                "--dry-run",
            ]
        )
        == 0
    )
    pre_out = json.loads(capsys.readouterr().out)
    assert pre_out["status"] == "ok"
    assert all(pre_out["writable_dirs"].values())

    manifest = InputSliceManifest(
        identity_version="v1",
        run_id="r1",
        policy_version="2026-12-26.1",
        algorithm_version="identity-p4b-0.1.0",
        created_at=datetime.now(timezone.utc).isoformat(),
        tables={"sofascore_matches": build_table_slice_entry("sofascore_matches", ["1", "2"], snapshot_id="s1")},
    )
    manifest_path = tmp_path / "input_manifest.json"
    save_manifest_json(manifest, manifest_path)

    run_args = [
        "run",
        "--run-id", "r1",
        "--identity-version", "v1",
        "--input-manifest", str(manifest_path),
        "--state-db", str(state_db),
        "--spill-dir", str(spill_dir),
        "--human-backup-dir", str(backup_dir),
        "--monitoring-out", str(mon_path),
        "--local-warehouse", str(wh_dir),
        "--dry-run",
    ]
    assert runner_main(run_args) == 0
    res1 = json.loads(capsys.readouterr().out)
    assert res1["publish_summary"]["manifest_published"] is True
    assert res1["view_invariants"]["all_ok"] is True

    # Replay with exact same input manifest -> 0 changes and 0 new Iceberg snapshots
    assert runner_main(run_args) == 0
    res2 = json.loads(capsys.readouterr().out)
    assert res2["zero_diff"] is True
    assert res2["publish_summary"]["snapshots_created"] == 0

    # Dry-run view validation against local DuckDB state
    assert runner_main(["sync-views", "--state-db", str(state_db), "--dry-run"]) == 0
    v_out = json.loads(capsys.readouterr().out)
    assert v_out["status"] == "dry_run_ok"
    assert v_out["views_rendered"] == len(ALL_TRINO_VIEWS)


def test_trino_view_sync_executes_all_views_and_checks_readback():
    class _FakeCursor:
        def __init__(self, dup_count: int = 0) -> None:
            self.queries: list[str] = []
            self._dup_count = dup_count
            self._last_row = (0,)

        def execute(self, sql: str) -> None:
            self.queries.append(sql)
            if "HAVING COUNT(*) > 1" in sql:
                self._last_row = (self._dup_count,)
            elif "v_player_cross_source" in sql and sql.strip().startswith("SELECT COUNT(*)"):
                self._last_row = (20227,)
            elif "v_match_cross_source" in sql and sql.strip().startswith("SELECT COUNT(*)"):
                self._last_row = (15328,)
            else:
                self._last_row = (0,)

        def fetchall(self):
            return []

        def fetchone(self):
            return self._last_row

    cur = _FakeCursor(dup_count=0)
    res = _run_trino_view_sync(database="identity", catalog="iceberg", cursor=cur)
    assert res["status"] == "ok"
    assert res["views_synced"] == len(ALL_TRINO_VIEWS)
    assert res["duplicate_source_refs"] == 0
    assert res["v_player_cross_source_rows"] == 20227
    assert res["v_match_cross_source_rows"] == 15328
    assert len(cur.queries) == len(ALL_TRINO_VIEWS) + 3

    bad_cur = _FakeCursor(dup_count=2)
    with pytest.raises(RuntimeError, match="duplicate current_source_ref=2"):
        _run_trino_view_sync(database="identity", catalog="iceberg", cursor=bad_cur)


def test_split_sql_statements_ignores_comment_only_blocks():
    sample = "-- leading comment\nCREATE VIEW a AS SELECT 1;\n-- trailing comment\n"
    assert _split_sql_statements(sample) == ["-- leading comment\nCREATE VIEW a AS SELECT 1"]


def test_daily_runner_fail_closed_manifest_and_ident_validation(tmp_path: Path):
    from identity.daily_runner import _validate_database_ident

    with pytest.raises(ValueError, match="Invalid Iceberg database identifier"):
        _validate_database_ident("identity\n")
    assert _validate_database_ident("identity") == "identity"

    empty_slice = tmp_path / "empty_slice"
    empty_slice.mkdir()
    with pytest.raises(FileNotFoundError, match="input_manifest.json"):
        runner_main(
            [
                "run",
                "--slice-dir", str(empty_slice),
                "--state-db", str(tmp_path / "state" / "identity.duckdb"),
                "--local-warehouse", str(tmp_path / "local_wh"),
                "--dry-run",
            ]
        )
    # Fail-closed validation must abort BEFORE creating a local warehouse directory
    assert not (tmp_path / "local_wh").exists()


def test_sync_views_and_live_run_fail_closed_without_trino_password(tmp_path: Path, monkeypatch):
    for k in ("TRINO_PASSWORD", "TRINO_HTTP_SCHEME", "TRINO_PORT"):
        monkeypatch.delenv(k, raising=False)

    with pytest.raises(ValueError, match="TRINO_PASSWORD must be set for HTTPS"):
        runner_main(["sync-views", "--catalog", "iceberg", "--database", "identity"])

    with pytest.raises(ValueError, match="TRINO_PASSWORD must be set for HTTPS"):
        runner_main(["run", "--state-db", str(tmp_path / "id.duckdb"), "--local-warehouse", str(tmp_path / "wh")])


def test_sync_views_uses_https_8443_basic_auth_and_preflight_checks_trino(tmp_path: Path, monkeypatch, capsys):
    monkeypatch.setenv("TRINO_HOST", "trino")
    monkeypatch.setenv("TRINO_PORT", "8443")
    monkeypatch.setenv("TRINO_USER", "airflow")
    monkeypatch.setenv("TRINO_PASSWORD", "pw-secret")
    monkeypatch.setenv("TRINO_HTTP_SCHEME", "https")

    class _Cur:
        def __init__(self) -> None:
            self._last = (1,)

        def execute(self, sql: str) -> None:
            if "SELECT 1" in sql:
                self._last = (1,)
            elif "system.runtime.queries" in sql:
                self._last = None
            elif "HAVING COUNT(*) > 1" in sql:
                self._last = (0,)
            else:
                self._last = (10,)

        def fetchmany(self, _n: int):
            return []

        def fetchall(self):
            return [self._last] if self._last is not None else []

        def fetchone(self):
            return self._last

        def close(self) -> None:
            pass

    class _Conn:
        def __init__(self) -> None:
            self.closed = False

        def cursor(self) -> _Cur:
            return _Cur()

        def close(self) -> None:
            self.closed = True

    conn = _Conn()
    with patch("identity.daily_runner.open_identity_trino_connection", return_value=conn) as m_open:
        assert runner_main(["sync-views", "--catalog", "iceberg", "--database", "identity"]) == 0
        m_open.assert_called_once_with(catalog="iceberg", schema="identity")
        out = json.loads(capsys.readouterr().out)
        assert out["status"] == "ok"
        assert conn.closed is True

        assert (
            runner_main(
                [
                    "preflight",
                    "--state-db", str(tmp_path / "state" / "identity.duckdb"),
                    "--spill-dir", str(tmp_path / "spill"),
                    "--human-backup-dir", str(tmp_path / "human_backup"),
                    "--monitoring-out", str(tmp_path / "monitoring" / "latest.json"),
                    "--slices-dir", str(tmp_path / "slices"),
                    "--skip-window-check",
                ]
            )
            == 0
        )
        pre = json.loads(capsys.readouterr().out)
        assert pre["status"] == "ok"
        assert pre["trino_checked"] is True
        assert pre["writable_dirs"]["slices_dir"] is True

    # Dry-run preflight skips Trino connection entirely
    with patch("identity.daily_runner.open_identity_trino_connection", side_effect=AssertionError("must not connect")):
        assert (
            runner_main(
                [
                    "preflight",
                    "--state-db", str(tmp_path / "state" / "identity.duckdb"),
                    "--spill-dir", str(tmp_path / "spill"),
                    "--human-backup-dir", str(tmp_path / "human_backup"),
                    "--monitoring-out", str(tmp_path / "monitoring" / "latest.json"),
                    "--slices-dir", str(tmp_path / "slices"),
                    "--skip-window-check",
                    "--dry-run",
                ]
            )
            == 0
        )
        pre_dry = json.loads(capsys.readouterr().out)
        assert pre_dry["trino_checked"] is False
