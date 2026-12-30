"""Fail-closed tests for the canonical SofaScore runner."""

from __future__ import annotations

import importlib
import json
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest


def _runner_module():
    from dags.scripts import run_sofascore_scraper

    return run_sofascore_scraper


@pytest.mark.unit
def test_argparse_unknown_flag_is_a_hard_failure():
    runner = _runner_module()

    assert runner.main(["--bogus-flag", "x"]) == 1


@pytest.mark.unit
def test_live_cli_rejects_local_json_manifest_before_any_side_effect():
    runner = _runner_module()

    with patch(
        "scrapers.sofascore.catalog.SofaScoreCatalog.load",
        side_effect=AssertionError("catalog must not be opened"),
    ):
        assert runner.main(["--manifest-backend", "json"]) == 1


@pytest.mark.unit
def test_complete_season_noop_reports_terminal_endpoint_accounting(tmp_path, monkeypatch):
    runner = _runner_module()
    output = tmp_path / "season.json"
    plan = SimpleNamespace(
        specs=tuple(range(33)),
        pending_keys=(),
        schedule_event_ids=tuple(range(324)),
        team_ids=tuple(range(20)),
        referee_ids=tuple(range(17)),
        complete=True,
        finished_event_ids=tuple(range(321)),
        player_universe_evidence_gaps=(),
    )
    monkeypatch.setattr(
        "scrapers.sofascore.season_pipeline.plan_season_partition",
        lambda *args, **kwargs: plan,
    )
    monkeypatch.setattr(runner, "_source_context", lambda *args: (38, 77040))
    monkeypatch.setattr(runner, "_capture_identity", lambda *args: {})
    monkeypatch.setattr("scrapers.sofascore.scraper._season_label", lambda _league, _season: "2526")
    monkeypatch.setattr("utils.proxy_traffic.record_traffic_run", lambda **kwargs: None)

    rc = runner._run_season_capture_engine(
        ["SS-38"],
        2025,
        str(output),
        force_replace=False,
        entity="all",
        capture_runtime=MagicMock(),
        offline_replay=False,
    )

    assert rc == 0
    result = json.loads(output.read_text(encoding="utf-8"))
    assert result["planned_endpoints"] == 33
    assert result["terminal_endpoints"] == 33
    assert result["rejected_endpoints"] == 0
    assert result["full_complete"] is True
    assert result["traffic"]["request_count"] == 0


@pytest.mark.unit
@pytest.mark.parametrize("entity", ["all", "match_capture", "player_capture"])
def test_out_of_window_tournament_is_clean_noop_before_plan_or_runtime(
    tmp_path, monkeypatch, entity
):
    runner = _runner_module()
    output = tmp_path / f"{entity}.json"
    catalog = SimpleNamespace(
        competition=lambda _league: SimpleNamespace(
            enabled=True,
            capture_allowed=True,
            activation_eligibility=SimpleNamespace(reasons=()),
        )
    )
    monkeypatch.setattr(
        "scrapers.sofascore.catalog.SofaScoreCatalog.load",
        lambda: catalog,
    )
    # Resolve the live module object explicitly. Another runner test restores
    # ``sys.modules`` wholesale and can leave the parent-package attribute
    # pointing at a stale module instance, which makes string-path patching
    # order-dependent in the full scraper partition.
    medallion_config = importlib.import_module("utils.medallion_config")
    monkeypatch.setattr(
        medallion_config,
        "is_single_year_competition",
        lambda _league: True,
    )
    monkeypatch.setattr(
        medallion_config,
        "get_active_season",
        lambda _league: None,
    )
    runtime = MagicMock(side_effect=AssertionError("runtime must not be built"))
    monkeypatch.setattr("scrapers.sofascore.pipeline.build_capture_runtime", runtime)

    rc = runner.main(
        [
            "--entity",
            entity,
            "--league",
            "INT-World Cup",
            "--season",
            "2026",
            "--output",
            str(output),
        ]
    )

    assert rc == 0
    assert json.loads(output.read_text(encoding="utf-8"))["skipped"] == (
        "out_of_window"
    )
    runtime.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("name", "args"),
    [
        (
            "_run_match_capture",
            {
                "leagues": ["ENG-Premier League"],
                "season": 2025,
                "limit": None,
                "output_path": "/tmp/never-written.json",
            },
        ),
        (
            "_run_player_capture",
            {
                "leagues": ["ENG-Premier League"],
                "season": 2025,
                "limit": None,
                "output_path": "/tmp/never-written.json",
            },
        ),
        (
            "_run_legacy",
            {
                "leagues": ["ENG-Premier League"],
                "season": 2025,
                "output_path": "/tmp/never-written.json",
            },
        ),
    ],
)
def test_direct_entrypoint_requires_runtime_and_plan_before_side_effects(
    name,
    args,
):
    """A direct import cannot resurrect the removed standalone proxy path."""
    runner = _runner_module()
    trino = MagicMock(side_effect=AssertionError("Trino was opened"))
    browser = MagicMock(side_effect=AssertionError("browser was opened"))

    with (
        patch.object(runner, "_trino_connect", trino),
        patch("scrapers.sofascore.SofaScoreScraper", browser),
        pytest.raises(TypeError),
    ):
        getattr(runner, name)(**args)

    trino.assert_not_called()
    browser.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("name", "args"),
    [
        (
            "_run_match_capture",
            {
                "leagues": ["ENG-Premier League"],
                "season": 2025,
                "limit": None,
                "output_path": "/tmp/never-written.json",
                "capture_runtime": MagicMock(),
            },
        ),
        (
            "_run_player_capture",
            {
                "leagues": ["ENG-Premier League"],
                "season": 2025,
                "limit": None,
                "output_path": "/tmp/never-written.json",
                "capture_runtime": MagicMock(),
            },
        ),
        (
            "_run_legacy",
            {
                "leagues": ["ENG-Premier League"],
                "season": 2025,
                "output_path": "/tmp/never-written.json",
                "capture_runtime": MagicMock(),
            },
        ),
    ],
)
def test_direct_entrypoint_requires_explicit_workload_plan(name, args):
    runner = _runner_module()

    with pytest.raises(TypeError):
        getattr(runner, name)(**args)


class TestBronzeMatchResolver:
    @pytest.mark.unit
    def test_filters_by_finished_status_not_live_score(self, monkeypatch, tmp_path):
        import pandas as pd
        pytest.importorskip("pyiceberg")
        from pyiceberg.catalog.sql import SqlCatalog
        from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
        from scrapers.sofascore import iceberg_writer
        from scrapers.sofascore.scraper import SofaScoreScraper

        runner = _runner_module()
        monkeypatch.setenv("SOFASCORE_WRITER_LOCK", "0")
        monkeypatch.setattr(
            runner,
            "_trino_connect",
            lambda: (_ for _ in ()).throw(AssertionError("Trino must not be called")),
        )
        warehouse = tmp_path / "warehouse"
        warehouse.mkdir(parents=True, exist_ok=True)
        db_path = tmp_path / "catalog.db"
        pywriter = PyIcebergBronzeWriter(
            catalog_factory=lambda: SqlCatalog(
                "match_resolver_test",
                uri=f"sqlite:///{db_path}",
                warehouse=warehouse.as_uri(),
            )
        )
        monkeypatch.setattr(
            iceberg_writer,
            "get_sofascore_pyiceberg_writer",
            lambda **kwargs: pywriter,
        )

        scraper = SofaScoreScraper(leagues=["ENG-Premier League"], seasons=[2025])
        scraper.save_to_iceberg(
            df=pd.DataFrame(
                [
                    {
                        "league": "SS-17",
                        "season": "2526",
                        "game_id": 101,
                        "status_type": "finished",
                        "home_score": 1,
                        "away_score": 0,
                        "start_timestamp": 2000.0,
                    },
                    {
                        "league": "SS-17",
                        "season": "2526",
                        "game_id": 102,
                        "status_type": "inprogress",
                        "home_score": 2,
                        "away_score": 2,
                        "start_timestamp": 3000.0,
                    },
                    {
                        "league": "SS-17",
                        "season": "2526",
                        "game_id": 103,
                        "status_type": "finished",
                        "home_score": 0,
                        "away_score": 0,
                        "start_timestamp": 4000.0,
                    },
                ]
            ),
            table_name="sofascore_schedule",
            natural_keys=["league", "season", "game_id"],
            partition_cols=["league", "season"],
        )

        assert runner._resolve_match_ids_from_bronze(
            "SS-17",
            "2526",
            None,
        ) == ["103", "101"]

    @pytest.mark.unit
    def test_operational_error_fails_closed(self, monkeypatch):
        from scrapers.sofascore import iceberg_writer

        runner = _runner_module()
        monkeypatch.setattr(
            iceberg_writer,
            "get_sofascore_pyiceberg_writer",
            MagicMock(side_effect=RuntimeError("catalog reset")),
        )

        with pytest.raises(RuntimeError, match="schedule match-id probe failed"):
            runner._resolve_match_ids_from_bronze(
                "ENG-Premier League",
                "2526",
                None,
            )


def test_match_runner_retains_verified_publication_and_native_identity(tmp_path, monkeypatch):
    from tests.unit.scrapers.test_sofascore_pipeline import _match_batch_runtime, _run_match_pass

    # The existing helper's final telemetry must never open a real Trino connection.
    import importlib
    telemetry = importlib.import_module("utils.proxy_traffic")
    monkeypatch.setattr(telemetry, "record_traffic_run", lambda *a, **kw: True)
    monkeypatch.setattr(telemetry, "log_traffic_summary", lambda *a, **kw: None)
    monkeypatch.setenv("SOFASCORE_REFRESH_EVIDENCE_DIR", str(tmp_path / "evidence"))
    monkeypatch.setenv("SOFASCORE_EVIDENCE_CODE_REVISION", "a" * 40)
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "tail__20261015T002000")
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag_ingest_sofascore")
    monkeypatch.setenv("AIRFLOW_CTX_EXECUTION_DATE", "2026-10-15T00:20:00Z")
    monkeypatch.setenv("AIRFLOW_CTX_TRY_NUMBER", "1")
    runtime, transport, _ = _match_batch_runtime(tmp_path, ["14023925"], None)
    rc, report, saved, _ = _run_match_pass(runtime, ["14023925"], tmp_path / "report.json", monkeypatch)
    assert rc == 0 and transport.calls == 0
    assert report["manifest_committed"] is True
    assert report["evidence_identity"]["run_id"] == "tail__20261015T002000"
    assert report["evidence_identity"]["source_tournament_id"] == 17
    assert report["evidence_identity"]["source_season_id"] == 76986
    assert {r["table"] for r in report["publication_receipts"]} == set(saved)
    for receipt in report["publication_receipts"]:
        assert receipt["rows"] == len(saved[receipt["table"]]["df"])
    copies = list((tmp_path / "evidence" / "daily-tail").rglob("*.json"))
    assert len(copies) == 1
    assert json.loads(copies[0].read_text())["publication_receipts"] == report["publication_receipts"]


def test_failed_save_is_never_recorded_as_a_publication(tmp_path, monkeypatch):
    runner = _runner_module()
    scraper = SimpleNamespace(save_to_iceberg=MagicMock(side_effect=RuntimeError("merge refused")))
    report = dict(publication_receipts=[])
    with pytest.raises(RuntimeError, match="merge refused"):
        runner._save_publication(scraper, report, df=[1], table_name="sofascore_schedule")
    assert report["publication_receipts"] == []
    assert "manifest_committed" not in report


def test_partial_save_failure_retains_only_real_receipts_and_no_commit_marker(tmp_path, monkeypatch):
    from tests.unit.scrapers.test_sofascore_pipeline import _match_batch_runtime, _run_match_pass
    telemetry = importlib.import_module("utils.proxy_traffic")
    monkeypatch.setattr(telemetry, "record_traffic_run", lambda *a, **kw: True)
    monkeypatch.setattr(telemetry, "log_traffic_summary", lambda *a, **kw: None)
    monkeypatch.setenv("SOFASCORE_REFRESH_EVIDENCE_DIR", str(tmp_path / "evidence"))
    monkeypatch.setenv("SOFASCORE_EVIDENCE_CODE_REVISION", "a" * 40)
    runner = _runner_module()
    save = runner._save_publication
    calls = []
    def refuse_third(scraper, report, **kwargs):
        calls.append(kwargs["table_name"])
        if len(calls) == 3:
            raise RuntimeError("third merge refused")
        return save(scraper, report, **kwargs)
    monkeypatch.setattr(runner, "_save_publication", refuse_third)
    runtime, transport, _ = _match_batch_runtime(tmp_path, ["14023925"], None)
    rc, report, saved, _ = _run_match_pass(runtime, ["14023925"], tmp_path / "report.json", monkeypatch)
    assert rc == 1 and transport.calls == 0
    assert len(report["publication_receipts"]) == 2
    assert {r["table"] for r in report["publication_receipts"]} == set(saved)
    assert report.get("manifest_committed") is not True
    assert report["errors"] == ["third merge refused"]
    copies = list((tmp_path / "evidence" / "daily-tail").rglob("*.json"))
    assert len(copies) == 1
    assert json.loads(copies[0].read_text())["errors"] == ["third merge refused"]


def test_season_runner_receipts_are_after_merges_and_noop_does_not_claim_publication(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from tests.unit.scrapers.test_sofascore_season_pipeline import (
        test_runner_offline_season_replay_merges_then_noops_without_browser,
    )
    telemetry = importlib.import_module("utils.proxy_traffic")
    monkeypatch.setattr(telemetry, "record_traffic_run", lambda *a, **kw: True)
    monkeypatch.setattr(telemetry, "log_traffic_summary", lambda *a, **kw: None)
    writer_lock = importlib.import_module("scrapers.sofascore.writer_lock")
    monkeypatch.setattr(writer_lock, "bronze_writer_lock", nullcontext)
    monkeypatch.setenv("SOFASCORE_REFRESH_EVIDENCE_DIR", str(tmp_path / "evidence"))
    monkeypatch.setenv("SOFASCORE_EVIDENCE_CODE_REVISION", "a" * 40)
    test_runner_offline_season_replay_merges_then_noops_without_browser(
        tmp_path, monkeypatch, has_finished_matches=True,
    )
    report = json.loads((tmp_path / "season-offline.json").read_text())
    assert report["manifest_committed"] is True
    assert report["evidence_identity"]["source_season_id"] == 76986
    assert report["publication_receipts"] == [
        dict(table="sofascore_schedule", rows=2, location="iceberg.bronze.sofascore_schedule"),
        dict(table="sofascore_league_table", rows=4, location="iceberg.bronze.sofascore_league_table"),
        dict(table="sofascore_rounds", rows=3, location="iceberg.bronze.sofascore_rounds"),
        dict(table="sofascore_cup_trees", rows=2, location="iceberg.bronze.sofascore_cup_trees"),
        dict(table="sofascore_participants", rows=4, location="iceberg.bronze.sofascore_participants"),
    ]
    noop = json.loads((tmp_path / "season-noop.json").read_text())
    assert not noop.get("publication_receipts")
    assert noop.get("manifest_committed") is not True
    assert len(list((tmp_path / "evidence" / "daily-tail").rglob("*.json"))) == 2
    # The real DAG omits --entity; the actual default season report is "all".
    from tests.unit.scrapers.test_sofascore_refresh_evidence import complete_tail
    from scrapers.sofascore.tail_evidence import assess_tail
    data = complete_tail()
    assert report["entity"] == "all"
    for physical in data["reports"]:
        if physical["entity"] in {"all", "schedule", "league_table"}:
            physical["entity"] = report["entity"]
    result = assess_tail(data, "a" * 40)
    assert result["status"] == "pass", result


# --- #1374/#1244: the players lane fails closed and loads its signed plan ----


@pytest.mark.unit
@pytest.mark.parametrize(
    "dag_id, is_production",
    [
        ("dag_players_sofascore_all_mens", True),
        ("dag_players_sofascore_someone_else", False),
    ],
)
def test_the_players_lane_fails_closed_without_a_signed_plan(
    monkeypatch, dag_id, is_production
):
    """A production lane without a plan must stop, not capture unplanned."""

    runner = _runner_module()
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", dag_id)

    if is_production:
        with pytest.raises(RuntimeError, match="requires --workload-plan"):
            runner._load_runtime_workload_plan(
                None,
                entity="player_capture",
                league="SS-7",
                season="2627",
                offline_replay=False,
            )
        return

    assert runner._load_runtime_workload_plan(
        None,
        entity="player_capture",
        league="SS-7",
        season="2627",
        offline_replay=False,
    ) == (None, ())


@pytest.mark.unit
def test_a_really_signed_players_plan_reaches_the_runtime_loader(tmp_path, monkeypatch):
    """Both ends of the seam meet on a really signed players plan (#1244).

    The players-phase tests double the planner and the runner, so the path
    "players plan -> signature -> runner loader under the lane's dag_id ->
    non-empty player allocations" never ran in one piece. Here the plan is
    signed for the players lane and handed to the real runner loader."""

    from scrapers.sofascore.scraper import _season_label
    from scrapers.sofascore.workload_plan import (
        WorkloadAllocation,
        _signed_plan,
        qualify_work_unit,
    )
    from scrapers.sofascore.workload_runtime import partition_key, target_ids

    runner = _runner_module()
    control_token = "c" * 32
    # The loader resolves the partition through _season_label and matches
    # allocations by their qualified units, so the fixture qualifies its two
    # players under exactly that partition key.
    key = partition_key("SS-7", _season_label("SS-7", "2627"))
    units = tuple(sorted(
        (qualify_work_unit(key, "1"), qualify_work_unit(key, "2"))
    ))
    allocation = WorkloadAllocation(
        allocation_id="alloc-" + "1" * 32,
        task_id="capture_player_batch_00000",
        scope="player",
        workload_class="player_batch_50",
        batch_index=0,
        units=units,
        budget_bytes=4096,
    )
    plan = _signed_plan(
        artifact_id="a" * 64,
        dag_id="dag_players_sofascore_all_mens",
        run_id="players-run-1::players",
        player_universe_ids=units,
        allocations=(allocation,),
        control_token=control_token,
    )
    path = tmp_path / "players-plan.json"
    path.write_text(json.dumps(plan.to_dict()), encoding="utf-8")
    monkeypatch.setenv("SOFASCORE_PROXY_CONTROL_TOKEN", control_token)
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag_players_sofascore_all_mens")
    monkeypatch.setenv("SOFASCORE_RUN_ID", "players-run-1")

    loaded, allocations = runner._load_runtime_workload_plan(
        str(path),
        entity="player_capture",
        league="SS-7",
        season="2627",
        offline_replay=False,
    )

    assert loaded.plan_digest == plan.plan_digest
    assert loaded.run_id == "players-run-1::players"
    assert [item.task_id for item in allocations] == [allocation.task_id]
    assert {item.scope for item in allocations} == {"player"}
    assert sum(len(target_ids(item)) for item in allocations) == 2
def _history_match_ids_env(monkeypatch, ids):
    monkeypatch.setenv("SOFASCORE_HISTORY_MATCH_IDS_JSON", json.dumps(ids))
    monkeypatch.setenv("SOFASCORE_HISTORY_PHASE", "matches")
    monkeypatch.setenv("SOFASCORE_HISTORY_SEASON_EVIDENCE", "bronze")


@pytest.mark.unit
def test_offline_history_match_ids_without_workload_plan_are_returned(monkeypatch):
    runner = _runner_module()
    _history_match_ids_env(monkeypatch, ["11352394", "11352395"])

    explicit_ids = runner._signed_history_match_ids(
        None, (), force_replace=False, offline_replay=True
    )

    assert tuple(explicit_ids) == ("11352394", "11352395")


@pytest.mark.unit
def test_history_match_ids_keep_the_live_signed_plan_contract(monkeypatch):
    runner = _runner_module()
    _history_match_ids_env(monkeypatch, ["11352394", "11352395"])

    with pytest.raises(RuntimeError, match="history match IDs require a signed plan"):
        runner._signed_history_match_ids(
            None, (), force_replace=False, offline_replay=False
        )

    workload_runtime = importlib.import_module("scrapers.sofascore.workload_runtime")

    class HashableAllocation(SimpleNamespace):
        def __hash__(self):
            return 1

    allocation = HashableAllocation(allocation_id="alloc-1", scope="match")
    plan = SimpleNamespace(
        verify=MagicMock(),
        allocations={allocation},
        freshness_key=lambda scope: "final",
    )
    monkeypatch.setattr(
        workload_runtime, "target_ids", lambda _allocation: ["11352394", "11352395"]
    )

    signed_ids = runner._signed_history_match_ids(
        plan, (allocation,), force_replace=False, offline_replay=False
    )

    assert tuple(signed_ids) == ("11352394", "11352395")
    plan.verify.assert_called_once()
    with pytest.raises(RuntimeError, match="history match IDs require a signed plan"):
        runner._signed_history_match_ids(
            plan, (allocation,), force_replace=False, offline_replay=True
        )
    with pytest.raises(RuntimeError, match="history match IDs require a signed plan"):
        runner._signed_history_match_ids(
            None, (), force_replace=True, offline_replay=True
        )


def _player_capture_fakes(monkeypatch, *, registered, observed):
    from contextlib import nullcontext

    runner = _runner_module()
    catalog = SimpleNamespace(
        competition=lambda _league: SimpleNamespace(
            capture_allowed=True,
            unique_tournament_id=17,
            slug="premier-league",
        ),
        resolve_source_season=lambda _tid, _token: SimpleNamespace(season_id=76986),
    )
    monkeypatch.setattr(
        "scrapers.sofascore.catalog.SofaScoreCatalog.load", lambda: catalog
    )
    season_pipeline = importlib.import_module("scrapers.sofascore.season_pipeline")
    monkeypatch.setattr(
        season_pipeline,
        "plan_season_partition",
        lambda *args, **kwargs: SimpleNamespace(player_universe_ready=True),
    )
    monkeypatch.setattr(
        season_pipeline,
        "squad_player_ids",
        lambda _raw_store, _plan: list(registered),
    )
    saved = []

    class _FakePlayerScraper:
        def __init__(self, *, leagues, seasons):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def _resolve_player_ids_from_bronze(self, league, season_short, limit=None):
            return list(observed)

        def _add_metadata(self, frame, _entity):
            return frame

        def save_to_iceberg(self, **kwargs):
            saved.append(kwargs)
            return "iceberg.bronze." + kwargs["table_name"]

    monkeypatch.setattr("scrapers.sofascore.SofaScoreScraper", _FakePlayerScraper)
    pipeline = importlib.import_module("scrapers.sofascore.pipeline")
    monkeypatch.setattr(pipeline, "endpoint_resume_plan", lambda _store, _specs: {})
    monkeypatch.setattr(
        pipeline,
        "replay_player_specs",
        MagicMock(side_effect=RuntimeError("stop-after-universe")),
    )
    dq = importlib.import_module("dags.utils.sofascore_dq")
    monkeypatch.setattr(dq, "validate_season_alignment", MagicMock())
    monkeypatch.setattr(dq, "validate_minimum_coverage", MagicMock())
    writer_lock = importlib.import_module("scrapers.sofascore.writer_lock")
    monkeypatch.setattr(writer_lock, "bronze_writer_lock", nullcontext)
    telemetry = importlib.import_module("utils.proxy_traffic")
    monkeypatch.setattr(telemetry, "record_traffic_run", lambda *a, **kw: True)
    monkeypatch.setattr(telemetry, "log_traffic_summary", lambda *a, **kw: None)
    return runner, saved


@pytest.mark.unit
def test_offline_player_ids_env_replaces_the_discovered_universe(tmp_path, monkeypatch):
    runner, saved = _player_capture_fakes(
        monkeypatch, registered=["100", "200"], observed=["300"]
    )
    monkeypatch.setenv(
        "SOFASCORE_OFFLINE_PLAYER_IDS_JSON", json.dumps(["900001", "900002"])
    )
    output = tmp_path / "player.json"

    rc = runner._run_player_capture(
        ["ENG-Premier League"],
        2025,
        None,
        str(output),
        capture_runtime=MagicMock(),
        workload_plan=None,
        offline_replay=True,
    )

    assert rc == 1
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["errors"] == ["capture_engine: stop-after-universe"]
    assert [call["table_name"] for call in saved] == ["sofascore_player_universe"]
    assert saved[0]["df"]["player_id"].tolist() == ["900001", "900002"]
    assert report["universe_players"] == 2
    assert report["players_total"] == 2


@pytest.mark.unit
def test_player_ids_env_is_offline_only_and_fails_before_source_access(
    tmp_path, monkeypatch
):
    runner, saved = _player_capture_fakes(
        monkeypatch, registered=["100"], observed=["200"]
    )
    live = MagicMock(side_effect=AssertionError("live capture must not be invoked"))
    monkeypatch.setattr(
        importlib.import_module("scrapers.sofascore.live_capture"),
        "capture_live_specs",
        live,
    )
    monkeypatch.setenv("SOFASCORE_OFFLINE_PLAYER_IDS_JSON", json.dumps(["900001"]))
    output = tmp_path / "player.json"

    rc = runner._run_player_capture(
        ["ENG-Premier League"],
        2025,
        None,
        str(output),
        capture_runtime=MagicMock(),
        workload_plan=None,
        offline_replay=False,
    )

    assert rc == 1
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["errors"] == [
        "capture_engine: SOFASCORE_OFFLINE_PLAYER_IDS_JSON is only valid with "
        "--offline-replay"
    ]
    assert saved == []
    live.assert_not_called()


@pytest.mark.unit
def test_rounds_publication_replaces_partition_for_slug_identity_migration():
    runner = _runner_module()
    calls = []

    def save_to_iceberg(**kwargs):
        calls.append(kwargs)
        return f"iceberg.bronze.{kwargs['table_name']}"

    scraper = SimpleNamespace(
        _add_metadata=lambda frame, entity: frame,
        save_to_iceberg=save_to_iceberg,
    )
    materialized = SimpleNamespace(
        rounds_rows=(
            {"round_id": "5"},
            {"round_id": "5:round-of-16", "slug": "round-of-16"},
        ),
        cup_trees_rows=({"cup_tree_id": "1", "node_id": "2"},),
        participants_rows=(),
        referee_profile_rows=(),
    )
    results = {"tables": []}

    runner._publish_normalized_season_fields(scraper, results, materialized)

    assert calls[0]["table_name"] == "sofascore_rounds"
    assert calls[0]["replace_partitions"] == ["league", "season"]
    assert calls[0]["min_replace_ratio"] == 0.9
    assert "natural_keys" not in calls[0]
    assert calls[1]["table_name"] == "sofascore_cup_trees"
    assert calls[1]["natural_keys"] == ["league", "season", "cup_tree_id", "node_id"]
    assert "replace_partitions" not in calls[1]
    assert results["rounds_rows"] == 2
    assert results["cup_trees_rows"] == 1


@pytest.mark.unit
def test_restamp_trino_queries_writes_atomically_without_leaving_temp_files(tmp_path):
    from dags.scripts import run_sofascore_scraper as runner_mod
    from scrapers.sofascore import trino_accounting

    report = tmp_path / "result.json"
    report.write_text(
        json.dumps({"status": "success", "traffic": {"paid_proxy_bytes": 42}}),
        encoding="utf-8",
    )
    trino_accounting.reset()
    trino_accounting.record("select")
    runner_mod._restamp_trino_queries(str(report))

    updated = json.loads(report.read_text(encoding="utf-8"))
    assert updated["traffic"]["trino_queries"]["select"] == 1
    assert [p.name for p in tmp_path.iterdir()] == ["result.json"]


@pytest.mark.unit
def test_player_capture_preloads_manifest_and_stops_cleanly_before_deadline(
    tmp_path, monkeypatch
):
    """#1374: _run_player_capture preloads the scope manifest once before
    endpoint_resume_plan and stops cleanly before starting the next allocation
    once within SCOPE_STOP_MARGIN_SECONDS of SOFASCORE_SCOPE_DEADLINE_EPOCH."""
    import time
    from contextlib import nullcontext
    from unittest.mock import MagicMock, patch
    from dags.scripts import run_sofascore_scraper as runner_mod
    from scrapers.sofascore.manifest import InMemoryManifestStore

    events = []

    class TrackingManifestStore(InMemoryManifestStore):
        def preload_scope(self, source_tournament_id, source_season_id):
            events.append(("preload", str(source_tournament_id), str(source_season_id)))
            return 0

        def flush(self):
            events.append(("flush",))
            return 0

    store = TrackingManifestStore()
    runtime = SimpleNamespace(
        raw_store=object(),
        manifest_store=store,
        engine=SimpleNamespace(
            run_id="run-1",
            metrics=SimpleNamespace(snapshot=lambda: {"paid_proxy_bytes": 0}),
        ),
    )

    monkeypatch.setattr(runner_mod, "_source_context", lambda *args: (7, 96518))
    monkeypatch.setattr(
        "scrapers.sofascore.season_pipeline.plan_season_partition",
        lambda *args, **kwargs: (
            events.append(("season_plan",)),
            SimpleNamespace(player_universe_ready=True),
        )[1],
    )
    monkeypatch.setattr(
        "scrapers.sofascore.season_pipeline.squad_player_ids",
        lambda *args, **kwargs: ["101"],
    )
    monkeypatch.setattr(
        runner_mod,
        "_tournament_canonical_url",
        lambda *args: "https://www.sofascore.com/tournament/champions-league/7",
    )
    monkeypatch.setattr(
        runner_mod,
        "_save_publication",
        lambda *args, **kwargs: "iceberg.bronze.sofascore_player_universe",
    )
    monkeypatch.setattr(
        "dags.utils.sofascore_dq.validate_season_alignment",
        lambda *args, **kwargs: SimpleNamespace(require=lambda: None),
    )
    monkeypatch.setattr("scrapers.sofascore.writer_lock.bronze_writer_lock", lambda: nullcontext())
    monkeypatch.setattr(
        "scrapers.sofascore.pipeline.endpoint_resume_plan",
        lambda s, specs: (events.append(("resume_plan", len(specs))), {"101": {"player_profile"}})[1],
    )
    monkeypatch.setenv(
        "SOFASCORE_SCOPE_DEADLINE_EPOCH",
        str(time.time() + runner_mod.SCOPE_STOP_MARGIN_SECONDS - 10),
    )

    live_calls = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture.capture_live_specs",
        lambda *args, **kwargs: live_calls.append(kwargs),
    )

    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._add_metadata.side_effect = lambda frame, entity: frame
    scraper._resolve_player_ids_from_bronze.return_value = []

    monkeypatch.setattr(
        "utils.proxy_traffic.record_traffic_run",
        lambda *args, **kwargs: False,
    )
    from scrapers.sofascore.workload_plan import qualify_work_unit
    from scrapers.sofascore.workload_runtime import partition_key

    unit = qualify_work_unit(partition_key("SS-7", "2627"), "101")
    allocation = SimpleNamespace(
        allocation_id="alloc-p1",
        units=(unit,),
    )
    workload_plan = SimpleNamespace(
        player_universe_ids=(unit,),
        freshness_keys={"season": "final", "match": "final", "player": "final"},
        freshness_key=lambda scope: "final",
    )
    output = tmp_path / "players.json"
    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner_mod._run_player_capture(
            leagues=["SS-7"],
            season=2627,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=workload_plan,
            workload_allocations=[allocation],
            offline_replay=False,
        )

    assert rc == 1
    assert live_calls == []
    assert events == [
        ("preload", "7", "96518"),
        ("season_plan",),
        ("resume_plan", 2),
        ("flush",),
    ]
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert any("reached scope deadline" in err for err in payload["errors"])


@pytest.mark.unit
def test_projected_player_batch_seconds_tracks_live_rate_limiter_fallback(monkeypatch):
    from dags.scripts import run_sofascore_scraper as runner_mod

    monkeypatch.setenv("SOFASCORE_RATE_LIMIT_PER_MINUTE", "60")
    fast_engine = SimpleNamespace(
        rate_limiter=SimpleNamespace(
            config=SimpleNamespace(window_seconds=60.0, max_requests=60)
        )
    )
    fallback_engine = SimpleNamespace(
        rate_limiter=SimpleNamespace(
            config=SimpleNamespace(window_seconds=60.0, max_requests=20)
        )
    )
    specs = [object()] * 100
    assert runner_mod._projected_player_batch_seconds(specs, fast_engine) == 130.0
    assert runner_mod._projected_player_batch_seconds(specs, fallback_engine) == 330.0
    assert runner_mod._projected_player_batch_seconds(specs, None) == 130.0


@pytest.mark.unit
def test_rejected_rows_frame_emits_strict_rfc8259_json_for_nan_and_na():
    from decimal import Decimal

    import numpy as np
    import pandas as pd
    from dags.scripts import run_sofascore_scraper as runner_mod

    rejected = SimpleNamespace(
        table="bronze.sofascore_event_participants",
        natural_key="SS-13546|2025|14059584|533709",
        code="invalid_enum_value",
        message="gender must be M",
        row={
            "country_alpha2": float("nan"),
            "foundation_date_timestamp": np.float64("nan"),
            "positive_inf": float("inf"),
            "negative_inf": np.float64("-inf"),
            "decimal_nan": Decimal("NaN"),
            "decimal_snan": Decimal("sNaN"),
            "decimal_inf": Decimal("Infinity"),
            "decimal_ok": Decimal("1.25"),
            "missing_pd": pd.NA,
            "missing_ts": pd.NaT,
            "nested": {"a": float("nan"), "b": [1, np.float64("inf"), None]},
            "array_val": np.array([1.5, np.nan]),
            "np_int": np.int64(7),
            "np_bool": np.bool_(True),
            "gender": "F",
            "match_id": "14059584",
        },
    )

    frame = runner_mod._rejected_rows_frame(
        [rejected],
        league="SS-13546",
        season="2025",
        run_id="run-1",
        phase="matches",
        parser_stage="match_capture",
    )

    assert len(frame) == 1
    raw_json = frame.iloc[0]["row_json"]
    assert "NaN" not in raw_json
    assert "Infinity" not in raw_json

    def _reject_constant(token: str):
        raise AssertionError(f"non-RFC-8259 JSON token emitted: {token}")

    parsed = json.loads(raw_json, parse_constant=_reject_constant)
    assert parsed["match_id"] == "14059584"
    assert parsed["gender"] == "F"
    assert parsed["country_alpha2"] is None
    assert parsed["foundation_date_timestamp"] is None
    assert parsed["positive_inf"] is None
    assert parsed["negative_inf"] is None
    assert parsed["decimal_nan"] is None
    assert parsed["decimal_snan"] is None
    assert parsed["decimal_inf"] is None
    assert parsed["decimal_ok"] == "1.25"
    assert parsed["missing_pd"] is None
    assert parsed["missing_ts"] is None
    assert parsed["nested"] == {"a": None, "b": [1, None, None]}
    assert parsed["array_val"] == [1.5, None]
    assert parsed["np_int"] == 7
    assert parsed["np_bool"] is True


@pytest.mark.unit
def test_materialize_endpoint_results_rejects_event_without_season_id():
    from dags.scripts import run_sofascore_scraper as runner_mod
    from scrapers.sofascore.manifest import ManifestKey, ManifestStatus

    class _FakeScraper:
        @staticmethod
        def _add_metadata(frame, entity_type):
            frame = frame.copy()
            frame["_ingested_at"] = "2026-12-21T00:00:00Z"
            return frame

    def _result(match_id, event_row):
        manifest = SimpleNamespace(
            key=ManifestKey(
                source_tournament_id="17",
                source_season_id="76986",
                target_type="event",
                target_id=str(match_id),
                endpoint="event",
                freshness_key="final",
            ),
            status=ManifestStatus.SUCCESS,
            error_type=None,
            error_message=None,
            raw_content_hash="h" * 64,
            raw_blob_key="raw/blob",
            http_status=200,
        )
        return SimpleNamespace(
            manifest=manifest,
            raw=None,
            datasets={
                "events": SimpleNamespace(rows=[event_row]),
                "event_participants": SimpleNamespace(
                    rows=[
                        {
                            "match_id": str(match_id),
                            "team_id": "10",
                            "team_side": "home",
                            "name": "Home FC",
                            "gender": "M",
                            "team_type": "club",
                        },
                        {
                            "match_id": str(match_id),
                            "team_id": "20",
                            "team_side": "away",
                            "name": "Away FC",
                            "gender": "M",
                            "team_type": "club",
                        },
                    ]
                ),
            },
        )

    good_event = {
        "match_id": "1001",
        "id": 1001,
        "season_id": 76986,
        "home_team_id": 10,
        "away_team_id": 20,
        "start_timestamp": 1700000000,
        "status_type": "finished",
    }
    missing_season_event = {
        "match_id": "1002",
        "id": 1002,
        "season_id": None,
        "home_team_id": 10,
        "away_team_id": 20,
        "start_timestamp": 1700000000,
        "status_type": "finished",
    }

    frames = runner_mod._materialize_endpoint_results(
        _FakeScraper(),
        [_result("1001", good_event), _result("1002", missing_season_event)],
        league="SS-17",
        season="2526",
    )

    assert list(frames["events"]["match_id"].astype(str)) == ["1001"]
    assert set(frames["event_participants"]["match_id"].astype(str)) == {"1001"}
    assert frames["all_rejected"] is None
    assert frames["rejected_match_ids"] == frozenset({"1002"})
    assert [(r.code, r.row["match_id"]) for r in frames["rejected_rows"]] == [
        ("season_missing", "1002")
    ]

    only_missing = runner_mod._materialize_endpoint_results(
        _FakeScraper(),
        [_result("1002", missing_season_event)],
        league="SS-17",
        season="2526",
    )
    assert only_missing["events"].empty
    assert only_missing["all_rejected"] == "all 1 rows of bronze.sofascore_events rejected: season_missing"
    assert [(r.code, r.row["match_id"]) for r in only_missing["rejected_rows"]] == [
        ("season_missing", "1002")
    ]


@pytest.mark.unit
@pytest.mark.parametrize("decoded_bytes", [None, 1048576])
def test_sofascore_traffic_line_is_not_an_error_when_decoded_bytes_are_absent(
    tmp_path, monkeypatch, caplog, decoded_bytes,
):
    """S12: the capture engine reports paid lease bytes, not decoded-body bytes.
    ``total=UNKNOWN`` is its normal answer and must not be logged at ERROR
    after every scope; a producer that does report decoded bytes keeps the
    normal summary line."""
    import logging

    runner = _runner_module()
    telemetry = importlib.import_module("utils.proxy_traffic")
    monkeypatch.setattr(telemetry, "record_traffic_run", lambda *a, **kw: True)
    monkeypatch.delenv("SOFASCORE_REFRESH_EVIDENCE_DIR", raising=False)
    traffic = {"paid_proxy_bytes": 734003, "request_count": 4, "source_request_count": 4}
    if decoded_bytes is not None:
        traffic["decoded_response_body_bytes"] = decoded_bytes
    caplog.set_level(logging.INFO)

    runner._write_results(str(tmp_path / "result.json"), {"errors": [], "traffic": traffic})

    lines = [r for r in caplog.records if "PROXY_TRAFFIC source=sofascore" in r.getMessage()]
    assert len(lines) == 1
    assert lines[0].levelno == logging.INFO
    if decoded_bytes is None:
        assert "total=UNKNOWN" in lines[0].getMessage()
        assert "paid_proxy_bytes=734003" in lines[0].getMessage()
    else:
        assert "total=1.00 MB" in lines[0].getMessage()


@pytest.mark.unit
def test_verified_deleted_player_404_ids_accepts_only_raw_backed_not_supported_404():
    from types import SimpleNamespace
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore.manifest import ManifestKey, ManifestStatus

    def _res(pid, endpoint, status, http_status, blob_key):
        return SimpleNamespace(
            manifest=SimpleNamespace(
                key=ManifestKey("32688", "90756", "player", str(pid), endpoint, "final"),
                status=status,
                http_status=http_status,
                raw_blob_key=blob_key,
            )
        )

    replayed = [
        _res(2485582, "player_profile", ManifestStatus.NOT_SUPPORTED, 404, "raw/2485582"),
        _res(111, "player_profile", ManifestStatus.NOT_SUPPORTED, 404, None),
        _res(222, "player_profile", ManifestStatus.RETRYABLE_FAILURE, 404, "raw/222"),
        _res(333, "player_profile", ManifestStatus.NOT_SUPPORTED, 410, "raw/333"),
        _res(444, "player_season_statistics", ManifestStatus.NOT_SUPPORTED, 404, "raw/444"),
    ]
    assert runner._verified_deleted_player_404_ids(replayed) == {"2485582"}
