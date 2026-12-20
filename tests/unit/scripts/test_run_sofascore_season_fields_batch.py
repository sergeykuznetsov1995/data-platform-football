"""Unit tests for batched SofaScore season-fields capture & single-lock commit (#2728)."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from dags.scripts import run_sofascore_season_fields_batch as batch_mod
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.sofascore.adapters import PyIcebergManifestStore
from scrapers.sofascore.iceberg_writer import SofaScoreIcebergWriter
from scrapers.sofascore.manifest import EndpointManifest, ManifestKey, ManifestStatus


def _make_local_iceberg(tmp_path: Path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "season_fields_batch_test",
            **{"uri": f"sqlite:///{db_path}", "warehouse": warehouse.as_uri()},
        )

    pywriter = PyIcebergBronzeWriter(
        catalog_factory=factory,
        max_commit_retries=2,
        retry_base_seconds=0.0,
        retry_cap_seconds=0.0,
        sleep=lambda _s: None,
    )
    writer = SofaScoreIcebergWriter(
        bronze_writer_backend="pyiceberg",
        pyiceberg_writer=pywriter,
        catalog_factory=factory,
    )
    manifest_store = PyIcebergManifestStore(writer=pywriter, catalog_factory=factory)
    return pywriter, writer, manifest_store


def _make_env(tmp_path: Path, tid: int, sid: int, season: str = "2627") -> dict[str, str]:
    out_dir = tmp_path / f"scope-{tid}-{sid}"
    return {
        "SOFASCORE_CAMPAIGN_SNAPSHOT": str(tmp_path / "snapshot.json"),
        "SOFASCORE_TOURNAMENT_ID": str(tid),
        "SOFASCORE_SOURCE_SEASON_ID": str(sid),
        "SOFASCORE_EXPECTED_SNAPSHOT_ID": "s" * 64,
        "SOFASCORE_EXPECTED_CAMPAIGN_ID": "c" * 64,
        "SOFASCORE_SCOPE_OUTPUT_DIR": str(out_dir),
        "SOFASCORE_SCOPE_RESULT_PATH": str(tmp_path / f"result-{tid}-{sid}.json"),
        "SOFASCORE_WORKLOAD_ARTIFACT": str(tmp_path / "artifact.json"),
        "SOFASCORE_SCOPE_RUN_ID": f"run--{tid}-{sid}--fields",
        "SOFASCORE_SCOPE_KEY": f"camp:{tid}:{sid}",
        "SOFASCORE_CAPTURE_KEY": f"SS-{tid}",
        "SOFASCORE_CANONICAL_SEASON": season,
        "SOFASCORE_SCOPE_TIMEOUT_S": "600",
    }


@pytest.mark.unit
def test_execute_season_fields_batch_commits_multiple_scopes_under_one_lock(
    monkeypatch, tmp_path
):
    pywriter, writer, manifest_store = _make_local_iceberg(tmp_path)
    envs = [
        _make_env(tmp_path, 17, 61627),
        _make_env(tmp_path, 8, 97268),
        _make_env(tmp_path, 23, 95836),
    ]

    def fake_load_exact_scope(snapshot_path, *, tournament_id, source_season_id, **kw):
        return {
            "snapshot_id": "s" * 64,
            "campaign_id": "c" * 64,
            "scope_digest": f"d-{tournament_id}-{source_season_id}",
            "tournament_id": tournament_id,
            "source_season_id": source_season_id,
            "capture_key": f"SS-{tournament_id}",
            "canonical_season": "2627",
        }

    def fake_render_overlays(scope, dest):
        dest.mkdir(parents=True, exist_ok=True)
        reg = dest / "tournaments.json"
        comp = dest / "competitions.yaml"
        reg.write_text("{}", encoding="utf-8")
        comp.write_text("", encoding="utf-8")
        return SimpleNamespace(registry_path=reg, competitions_path=comp)

    def fake_prepare_plan(*, output_path, **kwargs):
        output_path.write_text("{}", encoding="utf-8")
        return output_path

    lock_acquisitions = []
    capture_during_lock = []
    lock_held = False

    @contextmanager
    def fake_lock():
        nonlocal lock_held
        lock_acquisitions.append(1)
        lock_held = True
        try:
            yield True
        finally:
            lock_held = False

    def fake_run_capture(argv, *, manifest_store, deferred_writes):
        capture_during_lock.append(lock_held)
        league = argv[argv.index("--league") + 1]
        season = argv[argv.index("--canonical-season") + 1]
        out_file = Path(argv[argv.index("--output") + 1])
        tid = league.split("-")[1]
        sid = {"17": "61627", "8": "97268", "23": "95836"}[tid]

        deferred_writes.append(
            {
                "df": pd.DataFrame(
                    [
                        {
                            "league": league,
                            "season": season,
                            "group": "total",
                            "team_id": f"team-{tid}-1",
                            "points": 30,
                        }
                    ]
                ),
                "database": "bronze",
                "table": "sofascore_league_table",
                "partition_spec": [("league", "identity"), ("season", "identity")],
                "mode": "append",
                "add_metadata": True,
                "source": "league_table",
                "delete_filter": None,
                "merge_keys": ("league", "season", "group", "team_id"),
                "bulk_arrow": False,
                "replace_partitions": None,
                "min_replace_ratio": None,
                "replace_guard_key": None,
            }
        )
        deferred_writes.append(
            {
                "df": pd.DataFrame(
                    [
                        {"league": league, "season": season, "round_id": "1"},
                        {"league": league, "season": season, "round_id": "2"},
                    ]
                ),
                "database": "bronze",
                "table": "sofascore_rounds",
                "partition_spec": [("league", "identity"), ("season", "identity")],
                "mode": "append",
                "add_metadata": True,
                "source": "rounds",
                "delete_filter": None,
                "merge_keys": None,
                "bulk_arrow": False,
                "replace_partitions": ("league", "season"),
                "min_replace_ratio": 0.9,
                "replace_guard_key": None,
            }
        )
        manifest_store.upsert(
            EndpointManifest(
                key=ManifestKey(
                    source_tournament_id=tid,
                    source_season_id=sid,
                    target_type="season",
                    target_id=sid,
                    endpoint="standings_total",
                    freshness_key="2026-12-20",
                ),
                status=ManifestStatus.SUCCESS,
                run_id=f"run-{tid}",
                task_id="refresh_season_fields",
                attempts=1,
                row_count=1,
                http_status=200,
                raw_blob_key=f"raw/{tid}/{sid}/standings.json.gz",
                raw_content_hash=f"hash-{tid}",
                updated_at="2026-12-20T14:00:00+00:00",
            )
        )
        out_file.write_text(
            json.dumps(
                {
                    "league_table_rows": 1,
                    "rounds_rows": 2,
                    "traffic": {
                        "source_request_count": 4,
                        "paid_proxy_bytes": 1000,
                        "trino_queries": {"select": 0, "merge": 0, "other": 0},
                    },
                }
            ),
            encoding="utf-8",
        )
        return 0

    monkeypatch.setattr(batch_mod, "load_exact_scope", fake_load_exact_scope)
    monkeypatch.setattr(batch_mod, "render_scope_overlays", fake_render_overlays)
    monkeypatch.setattr(batch_mod, "prepare_workload_plan", fake_prepare_plan)
    monkeypatch.setattr(batch_mod, "run_capture", fake_run_capture)

    summary = batch_mod.execute_season_fields_batch(
        envs,
        deadline_epoch=9999999999.0,
        manifest_store=manifest_store,
        iceberg_writer=writer,
        lock_factory=fake_lock,
        dq_runner=lambda scope, phases, require_complete=False: {
            "status": "success",
            "checks": 65,
            "violations": [],
            "errors": [],
        },
    )

    assert summary["stop_reason"] == "completed"
    assert len(summary["outcomes"]) == 3
    assert all(o["exit_code"] == 0 and o["league_table_rows"] == 1 for o in summary["outcomes"])
    # Capture never ran under lock; commit acquired lock ONCE across all 3 scopes.
    assert capture_during_lock == [False, False, False]
    assert len(lock_acquisitions) == 1

    # Each written table committed ALL 3 scopes in ONE Iceberg snapshot!
    assert len(list(pywriter.load_table("bronze", "sofascore_league_table").snapshots())) == 1
    assert len(list(pywriter.load_table("bronze", "sofascore_rounds").snapshots())) == 1
    assert len(list(pywriter.load_table("ops", "sofascore_capture_manifest").snapshots())) == 1
    assert pywriter.scan_table("bronze", "sofascore_league_table").num_rows == 3
    assert pywriter.scan_table("bronze", "sofascore_rounds").num_rows == 6

    for env in envs:
        receipt = json.loads(Path(env["SOFASCORE_SCOPE_RESULT_PATH"]).read_text(encoding="utf-8"))
        assert receipt["status"] == "success"
        assert receipt["bronze_dq"]["status"] == "success"


@pytest.mark.unit
def test_execute_season_fields_batch_isolates_single_scope_replace_guard_failure(
    monkeypatch, tmp_path
):
    pywriter, writer, manifest_store = _make_local_iceberg(tmp_path)

    # Pre-seed SS-8/2627 with 10 rounds so a 2-round update violates min_replace_ratio=0.9.
    writer.write_dataframe(
        df=pd.DataFrame(
            [{"league": "SS-8", "season": "2627", "round_id": str(i)} for i in range(10)]
        ),
        database="bronze",
        table="sofascore_rounds",
        partition_spec=[("league", "identity"), ("season", "identity")],
        replace_partitions=["league", "season"],
        min_replace_ratio=0.9,
    )

    envs = [_make_env(tmp_path, 17, 61627), _make_env(tmp_path, 8, 97268)]

    monkeypatch.setattr(
        batch_mod,
        "load_exact_scope",
        lambda *a, tournament_id, source_season_id, **kw: {
            "snapshot_id": "s" * 64,
            "campaign_id": "c" * 64,
            "scope_digest": f"d-{tournament_id}",
            "tournament_id": tournament_id,
            "source_season_id": source_season_id,
            "capture_key": f"SS-{tournament_id}",
            "canonical_season": "2627",
        },
    )
    def fake_render_overlays(scope, dest):
        dest.mkdir(parents=True, exist_ok=True)
        (dest / "t.json").write_text("{}", encoding="utf-8")
        (dest / "c.yaml").write_text("", encoding="utf-8")
        return SimpleNamespace(registry_path=dest / "t.json", competitions_path=dest / "c.yaml")

    def fake_prepare_plan(*, output_path, **kw):
        output_path.write_text("{}", encoding="utf-8")
        return output_path

    monkeypatch.setattr(batch_mod, "render_scope_overlays", fake_render_overlays)
    monkeypatch.setattr(batch_mod, "prepare_workload_plan", fake_prepare_plan)

    def fake_run_capture(argv, *, manifest_store, deferred_writes):
        league = argv[argv.index("--league") + 1]
        out_file = Path(argv[argv.index("--output") + 1])
        deferred_writes.append(
            {
                "df": pd.DataFrame(
                    [
                        {"league": league, "season": "2627", "round_id": "1"},
                        {"league": league, "season": "2627", "round_id": "2"},
                    ]
                ),
                "database": "bronze",
                "table": "sofascore_rounds",
                "partition_spec": [("league", "identity"), ("season", "identity")],
                "mode": "append",
                "add_metadata": True,
                "source": "rounds",
                "delete_filter": None,
                "merge_keys": None,
                "bulk_arrow": False,
                "replace_partitions": ("league", "season"),
                "min_replace_ratio": 0.9,
                "replace_guard_key": None,
            }
        )
        out_file.write_text(json.dumps({"rounds_rows": 2, "paid_proxy_bytes": 500}))
        return 0

    monkeypatch.setattr(batch_mod, "run_capture", fake_run_capture)

    @contextmanager
    def noop_lock():
        yield True

    summary = batch_mod.execute_season_fields_batch(
        envs,
        deadline_epoch=9999999999.0,
        manifest_store=manifest_store,
        iceberg_writer=writer,
        lock_factory=noop_lock,
        dq_runner=lambda *a, **kw: {"status": "success", "checks": 10, "violations": [], "errors": []},
    )

    assert len(summary["outcomes"]) == 2
    assert summary["outcomes"][0]["exit_code"] == 0
    assert summary["outcomes"][1]["exit_code"] == 3
    # SS-17 committed its 2 rounds while SS-8 preserved its 10 existing rounds untouched.
    rows = pywriter.scan_table("bronze", "sofascore_rounds").to_pylist()
    assert sum(1 for r in rows if r["league"] == "SS-17") == 2
    assert sum(1 for r in rows if r["league"] == "SS-8") == 10


@pytest.mark.unit
def test_dag_refresh_season_fields_uses_batched_outcomes_for_backoff(
    monkeypatch, tmp_path
):
    import subprocess
    from dags import dag_refresh_sofascore_all_mens as refresh

    now = datetime(2026, 12, 20, 15, 0, tzinfo=timezone.utc)
    envs = [
        _make_env(tmp_path, 17, 61627),
        _make_env(tmp_path, 8, 97268),
        _make_env(tmp_path, 23, 95836),
    ]
    calls = {"census": 0}

    def fake_census():
        calls["census"] += 1
        if calls["census"] == 1:
            return [("SS-17", "2627", None), ("SS-8", "2627", None), ("SS-23", "2627", None)]
        return [("SS-17", "2627", now), ("SS-8", "2627", None), ("SS-23", "2627", None)]

    monkeypatch.setattr(refresh, "RESULT_DIR", str(tmp_path))
    monkeypatch.setattr(refresh, "_season_fields_census", fake_census)
    monkeypatch.setattr(refresh.state, "read_refresh_snapshot", lambda *a, **kw: {})
    monkeypatch.setattr(
        refresh.state,
        "plan_season_fields_batch",
        lambda snapshot, pairs, **kw: (envs, []),
    )
    # Seed prior backoff for SS-17 to verify success clears it.
    (tmp_path / "season-fields-backoff.json").write_text(
        json.dumps({"SS-17|2627": "2026-12-20T00:00:00+00:00"}),
        encoding="utf-8",
    )

    orig_execute_batch = refresh._execute_season_fields_batch
    monkeypatch.setattr(
        refresh,
        "_execute_season_fields_batch",
        lambda batch_envs, **kw: (
            [
                {
                    "scope_key": envs[0]["SOFASCORE_SCOPE_KEY"],
                    "run_id": envs[0]["SOFASCORE_SCOPE_RUN_ID"],
                    "exit_code": 0,
                    "league_table_rows": 20,
                    "elapsed_s": 4.2,
                },
                {
                    "scope_key": envs[1]["SOFASCORE_SCOPE_KEY"],
                    "run_id": envs[1]["SOFASCORE_SCOPE_RUN_ID"],
                    "exit_code": 0,
                    "league_table_rows": 0,
                    "elapsed_s": 2.1,
                },
                {
                    "scope_key": envs[2]["SOFASCORE_SCOPE_KEY"],
                    "run_id": envs[2]["SOFASCORE_SCOPE_RUN_ID"],
                    "exit_code": 1,
                    "elapsed_s": 1.5,
                },
            ],
            "completed",
        ),
    )

    summary = refresh._refresh_season_fields(run_id="batch-backoff-test")
    assert summary["executed"] == 3
    assert summary["failed"] == 1
    assert summary["no_credit"] == 1

    backoff = json.loads(
        (tmp_path / "season-fields-backoff.json").read_text(encoding="utf-8")
    )
    assert "SS-17|2627" not in backoff
    assert "SS-8|2627" in backoff
    assert "SS-23|2627" in backoff

    # Also verify _execute_season_fields_batch converts subprocess TimeoutExpired cleanly.
    def fake_timeout(*a, **kw):
        raise subprocess.TimeoutExpired(cmd=["python"], timeout=60)

    monkeypatch.setattr(refresh, "_run_grouped_subprocess", fake_timeout)
    timeout_outcomes, stop_reason = orig_execute_batch(
        envs[:2],
        capture_deadline_epoch=9999999999.0,
        total_timeout_s=120.0,
    )
    assert stop_reason == "time_budget"
    assert len(timeout_outcomes) == 2
    assert all(o["status"] == "timeout" and o["exit_code"] is None for o in timeout_outcomes)
