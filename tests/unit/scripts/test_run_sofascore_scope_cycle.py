from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from dags.scripts import run_sofascore_scope_cycle as cycle


@pytest.fixture(autouse=True)
def _offline_phase_manifest(monkeypatch):
    from scrapers.sofascore.manifest import InMemoryManifestStore
    monkeypatch.setattr("scrapers.sofascore.pipeline.build_manifest_store",
                        lambda _backend: InMemoryManifestStore())


@pytest.fixture(autouse=True)
def _offline_bronze_dq(monkeypatch):
    def run_dq(scope, phases, *, require_complete, **kwargs):
        return {
            "status": "success",
            "league": scope["capture_key"],
            "season": scope["canonical_season"],
            "source_tournament_id": scope.get("tournament_id"),
            "source_season_id": scope.get("source_season_id"),
            "checks": 1,
            "violations": [],
            "errors": [],
        }

    monkeypatch.setattr(cycle, "run_scope_bronze_dq", run_dq, raising=False)


@pytest.mark.unit
def test_cycle_sets_exact_overlays_before_running_phases(tmp_path, monkeypatch):
    scope = {
        "snapshot_id": "a" * 64,
        "campaign_id": "c" * 64,
        "scope_digest": "b" * 64,
        "capture_key": "SS-17",
        "canonical_season": "2526",
    }
    registry = tmp_path / "scope" / "tournaments.json"
    medallion = tmp_path / "scope" / "medallion" / "competitions.yaml"
    registry.parent.mkdir(parents=True)
    medallion.parent.mkdir(parents=True)
    registry.write_text("{}")
    medallion.write_text("competitions: []")
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: scope)
    monkeypatch.setattr(
        cycle,
        "render_scope_overlays",
        lambda *a, **k: cycle.ScopeOverlayPaths(registry, medallion),
    )
    calls = []

    def run_phase(phase, actual_scope, *, output_dir, workload_artifact):
        calls.append((phase, dict(actual_scope), Path(output_dir), workload_artifact))
        assert cycle.os.environ["SOFASCORE_REGISTRY_PATH"] == str(registry)
        assert cycle.os.environ["MEDALLION_CONFIG_DIR"] == str(medallion.parent)
        return {"phase": phase, "status": "success"}

    monkeypatch.setattr(cycle, "run_phase", run_phase)
    output = tmp_path / "result.json"

    assert cycle.main([
        "--snapshot", str(tmp_path / "snapshot.json"),
        "--tournament-id", "17",
        "--source-season-id", "76986",
        "--expected-snapshot-id", "a" * 64,
        "--expected-campaign-id", "c" * 64,
        "--phase", "all",
        "--output-dir", str(tmp_path / "run"),
        "--output", str(output),
        "--workload-artifact", str(tmp_path / "artifact.json"),
    ]) == 0

    assert [item[0] for item in calls] == ["season", "matches"]
    result = json.loads(output.read_text())
    assert result["status"] == "success"
    assert result["scope_digest"] == "b" * 64


@pytest.mark.unit
def test_cycle_stops_before_matches_when_season_fails(tmp_path, monkeypatch):
    scope = {
        "snapshot_id": "a" * 64,
        "campaign_id": "c" * 64,
        "scope_digest": "b" * 64,
        "capture_key": "SS-17",
        "canonical_season": "2526",
    }
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: scope)
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    monkeypatch.setattr(
        cycle,
        "run_phase",
        lambda phase, *a, **k: {"phase": phase, "status": "failed", "exit_code": 1},
    )

    assert cycle.main([
        "--snapshot", str(tmp_path / "snapshot.json"),
        "--tournament-id", "17",
        "--source-season-id", "76986",
        "--expected-snapshot-id", "a" * 64,
        "--expected-campaign-id", "c" * 64,
        "--phase", "all",
        "--output-dir", str(tmp_path / "run"),
        "--output", str(tmp_path / "result.json"),
        "--workload-artifact", str(tmp_path / "artifact.json"),
    ]) == 1


def _scope():
    return {
        "snapshot_id": "a" * 64,
        "campaign_id": "c" * 64,
        "scope_digest": "b" * 64,
        "capture_key": "SS-17",
        "canonical_season": "2526",
    }


def _cycle_argv(tmp_path, *extra):
    return [
        "--snapshot", str(tmp_path / "snapshot.json"),
        "--tournament-id", "17",
        "--source-season-id", "76986",
        "--expected-snapshot-id", "a" * 64,
        "--expected-campaign-id", "c" * 64,
        "--output-dir", str(tmp_path / "run"),
        "--output", str(tmp_path / "result.json"),
        "--workload-artifact", str(tmp_path / "artifact.json"),
        *extra,
    ]


@pytest.mark.unit
@pytest.mark.parametrize(
    "extra_argv, allow_pending, evidence, overlay",
    [
        (["--phase", "matches"], False, "pages", False),
        (
            ["--phase", "matches", "--season-evidence", "bronze",
             "--allow-pending-season", "--registry-overlay"],
            True,
            "bronze",
            True,
        ),
    ],
)
def test_cycle_forwards_the_refresh_lane_flags(
    tmp_path, monkeypatch, extra_argv, allow_pending, evidence, overlay
):
    seen = {}

    def load_exact_scope(*_args, **kwargs):
        seen["load"] = kwargs
        return _scope()

    def run_phase(phase, actual_scope, *, output_dir, workload_artifact):
        seen["phase"] = (phase, actual_scope["season_evidence"])
        return {"phase": phase, "status": "success"}

    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", load_exact_scope)
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    monkeypatch.setattr(cycle, "run_phase", run_phase)

    assert cycle.main(_cycle_argv(tmp_path, *extra_argv)) == 0

    assert seen["load"]["allow_pending_season"] is allow_pending
    assert seen["load"]["registry_overlay"] is overlay
    assert seen["phase"] == ("matches", evidence)


@pytest.mark.unit
@pytest.mark.parametrize("phase", ["metadata", "season", "all"])
def test_bronze_season_evidence_requires_the_matches_phase(
    tmp_path, monkeypatch, phase
):
    monkeypatch.setattr(
        cycle,
        "load_exact_scope",
        lambda *a, **k: pytest.fail("argument validation must come first"),
    )

    with pytest.raises(SystemExit):
        cycle.main(_cycle_argv(
            tmp_path, "--phase", phase, "--season-evidence", "bronze"
        ))


@pytest.mark.unit
def test_run_phase_plans_matches_from_the_scope_season_evidence(tmp_path):
    scope = {**_scope(), "run_id": "refresh-1", "season_evidence": "bronze"}
    plan = tmp_path / "targets-plan.json"

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            return_value=plan,
        ) as planner,
        patch("dags.scripts.run_sofascore_scraper.main", return_value=0),
    ):
        result = cycle.run_phase(
            "matches",
            scope,
            output_dir=tmp_path / "run",
            workload_artifact=tmp_path / "artifact.json",
        )

    assert result == {
        "phase": "matches",
        "status": "success",
        "exit_code": 0,
        "plan": str(plan),
        "errors": [],
        # #1357: planner and runner are doubles here -> no Trino round-trip.
        "trino_queries": {"select": 0, "merge": 0, "other": 0},
    }
    assert planner.call_args.kwargs["phase"] == "targets"
    assert planner.call_args.kwargs["season_evidence"] == "bronze"


def _plan_double(**kwargs):
    return kwargs["output_path"]


@pytest.mark.unit
def test_cycle_reports_why_a_phase_failed(tmp_path, monkeypatch):
    """#1260: every red attempt must say in results/<hash>.json why it is red.

    The message the capture runner already wrote to the phase report was
    dropped on the boundary between the phase and the cycle result."""
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    message = (
        "match capture has nonterminal endpoint states; refusing to publish "
        "incomplete normalized data: 3 of 3 matches incomplete; "
        "statistics=rate_limited x3"
    )
    status_counts = {"success": 12, "retryable_failure": 3}

    def run_capture(argv, **_kwargs):
        output = Path(argv[argv.index("--output") + 1])
        output.parent.mkdir(parents=True, exist_ok=True)
        if output.name == "season.json":
            output.write_text(json.dumps({"errors": [], "traffic": {}}))
            return 0
        output.write_text(json.dumps({
            "errors": [message],
            "traffic": {
                "status_counts": status_counts,
                "endpoints": 15,
                "request_count": 0,
                "replay_hits": 15,
            },
        }))
        return 1

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=_plan_double,
        ),
        patch("dags.scripts.run_sofascore_scraper.main", side_effect=run_capture),
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "all")) == 1

    result = json.loads((tmp_path / "result.json").read_text())
    assert result["status"] == "failed"
    assert result["errors"] == [f"matches: {message}"]
    assert result["phases"][1]["status_counts"] == status_counts
    assert result["phases"][1]["request_count"] == 0
    assert result["phases"][1]["replay_hits"] == 15
    assert result["status_counts"] == status_counts


def _control_channel_failure_text():
    """The exact error a season phase leaves after the gateway control channel
    stayed down (#1349): the real client's typed failure, wrapped by the live
    transport and carried through the engine's attempt log."""
    import requests
    from types import SimpleNamespace
    from urllib3.exceptions import MaxRetryError, NewConnectionError

    from scrapers.sofascore.capture_engine import (
        TransportError,
        _append_attempt_log,
        _attempt_entry,
    )
    from scrapers.sofascore.lease_client import (
        SofascoreLeaseClient,
        SofascoreLeaseControlUnavailable,
    )

    class _RefusingSession:
        trust_env = False

        def request(self, *args, **kwargs):
            raise requests.exceptions.ConnectionError(
                MaxRetryError(
                    None,
                    "/v1/leases/lease-1/stats",
                    NewConnectionError(None, "[Errno 111] Connection refused"),
                )
            )

    client = SofascoreLeaseClient(
        "http://sofascore_gw_history:8899",
        session=_RefusingSession(),
        control_token="c" * 32,
        sleep=lambda _s: None,
    )
    try:
        client.stats(SimpleNamespace(lease_id="lease-1", token="t" * 16))
    except SofascoreLeaseControlUnavailable as channel:
        first = TransportError(
            "SofaScore control channel failed before fetch for "
            f"/api/v1/unique-tournament/17/season/76986/events/last/0: {channel}",
            provider_bytes=0,
            source_requests=0,
            control_channel_failure=True,
        )
    last = TransportError("warmed SofaScore request failed", provider_bytes=0)
    log = [_attempt_entry(1, first), _attempt_entry(2, last)]
    _append_attempt_log(last, log)
    return (
        "capture_engine: SofaScore endpoint did not reach a publishable state: "
        "17:76986:season:76986:events_last_0:final status=retryable_failure "
        f"error=TransportError: {last}"
    )


@pytest.mark.unit
def test_cycle_result_names_a_control_channel_failure(tmp_path, monkeypatch):
    """#1349: the red-run classifier must see the control channel, not
    "budget exhausted", in results/<hash>.json errors[]."""
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    message = _control_channel_failure_text()

    def run_capture(argv, **_kwargs):
        output = Path(argv[argv.index("--output") + 1])
        output.parent.mkdir(parents=True, exist_ok=True)
        # Contract of the runner's hard failure: the reason, zero paid
        # traffic, no completed rows.
        output.write_text(json.dumps({
            "errors": [message],
            "traffic": {
                "status_counts": {"retryable_failure": 1},
                "endpoints": 1,
                "request_count": 2,
                "source_request_count": 0,
                "paid_proxy_bytes": 0,
                "control_channel_failures": 1,
                "accounting_uncertain": 0,
            },
        }))
        return 1

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=_plan_double,
        ),
        patch("dags.scripts.run_sofascore_scraper.main", side_effect=run_capture),
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "all")) == 1

    result = json.loads((tmp_path / "result.json").read_text())
    assert result["status"] == "failed"
    [error] = result["errors"]
    assert error.startswith("season: capture_engine: ")
    assert "control channel failure (GET /v1/leases/lease-1/stats, 4 attempts" in error
    assert "attempts: [attempt 1: TransportError: SofaScore control channel" in error
    assert "budget exhausted" not in error
    season = result["phases"][0]
    assert season["control_channel_failures"] == 1
    assert season["accounting_uncertain"] == 0
    assert season["source_request_count"] == 0


@pytest.mark.unit
def test_cycle_names_a_phase_that_left_no_report(tmp_path, monkeypatch):
    """#1260: a phase killed before it wrote its report still owes a reason."""
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=_plan_double,
        ),
        patch("dags.scripts.run_sofascore_scraper.main", return_value=1),
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "matches")) == 1

    result = json.loads((tmp_path / "result.json").read_text())
    assert result["errors"] == ["matches: exit_code=1, phase report missing"]


@pytest.mark.unit
def test_cycle_ignores_a_report_left_by_the_previous_try(tmp_path, monkeypatch):
    """#1260: an Airflow retry reuses the scope directory, so a report from the
    previous try must not be served as this try's reason."""
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    stale = tmp_path / "run" / "matches.json"
    stale.parent.mkdir(parents=True)
    stale.write_text(json.dumps({
        "errors": ["stale reason from the previous try"],
        "traffic": {"status_counts": {"success": 99}},
    }))

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=_plan_double,
        ),
        patch("dags.scripts.run_sofascore_scraper.main", return_value=1),
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "matches")) == 1

    result = json.loads((tmp_path / "result.json").read_text())
    assert result["errors"] == ["matches: exit_code=1, phase report missing"]
    assert "status_counts" not in result


@pytest.mark.unit
def test_cycle_keeps_the_stage_of_a_prefinalize_snapshot(tmp_path, monkeypatch):
    """#1260: counters taken before finalize must stay labelled as such."""
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)

    def run_capture(argv, **_kwargs):
        output = Path(argv[argv.index("--output") + 1])
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps({
            "errors": ["match capture scrape failed hard: boom"],
            "traffic": {
                "status_counts": {"retryable_failure": 7},
                "status_counts_stage": "pre_finalize",
            },
        }))
        return 1

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=_plan_double,
        ),
        patch("dags.scripts.run_sofascore_scraper.main", side_effect=run_capture),
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "matches")) == 1

    result = json.loads((tmp_path / "result.json").read_text())
    assert result["phases"][0]["status_counts_stage"] == "pre_finalize"
    assert result["status_counts_stage"] == "pre_finalize"
    assert result["status_counts"] == {"retryable_failure": 7}


@pytest.mark.unit
def test_cycle_result_carries_player_universe_gaps(tmp_path, monkeypatch):
    """#1351: a season published with player-universe gaps is green; the gap
    count must still reach results/<hash>.json for the watchdog."""
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)

    def run_capture(argv, **_kwargs):
        output = Path(argv[argv.index("--output") + 1])
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps({
            "errors": [],
            "player_universe_gaps": [
                "participants omitted scheduled team ids: 44"
            ],
            "traffic": {"request_count": 0, "player_universe_gaps": 1},
        }))
        return 0

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=_plan_double,
        ),
        patch("dags.scripts.run_sofascore_scraper.main", side_effect=run_capture),
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "season")) == 0

    result = json.loads((tmp_path / "result.json").read_text())
    assert result["status"] == "success"
    assert result["phases"][0]["player_universe_gaps"] == 1


@pytest.mark.unit
def test_runner_fail_closed_before_capture_reaches_quarantine_as_zero_requests(
    tmp_path, monkeypatch
):
    """#1351 (Astra r2): the chain «runner fails closed before any capture →
    cycle result → finalize → quarantine». The runner's fail-closed reports
    said ``requests: 0`` only, the cycle result carried no request counter,
    and the scope's identical free failures never built a streak."""
    from dags.utils import sofascore_all_mens_state as state

    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    # The real runner entrypoint; no registry overlay / signed plan exists,
    # so it fails closed (activation guard) before any capture runtime.
    with patch(
        "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
        side_effect=_plan_double,
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "season")) == 1

    result_path = tmp_path / "result.json"
    result = json.loads(result_path.read_text())
    assert result["errors"][0].startswith("season: activation_guard: ")
    assert result["phases"][0]["source_request_count"] == 0

    reason, source_requests = state.read_scope_outcome(result_path)
    assert source_requests == 0
    failures = tmp_path / "failures.json"
    for run_id in ("r1", "r2", "r3"):
        state.mark_failed(
            failures, campaign_id="c", scope_key="c:17:76986", run_id=run_id,
            reason=reason, source_requests=source_requests, release="aaaaaaaa",
        )
    record = state.read_failures(failures, campaign_id="c")["c:17:76986"]
    assert state.is_quarantined_record(record, 3)


@pytest.mark.unit
def test_failed_plan_preparation_is_a_zero_request_phase_that_quarantines(
    tmp_path, monkeypatch
):
    """#1351 (Astra r3): ``prepare_workload_plan`` failing on the scope's
    stored state (schema-rejected raw, ``max_pages``) before the runner left
    the cycle result with ``phases=[]``: the attempt read as «unknown
    traffic», never built a quarantine streak and came back from the park
    forever. The failure is a phase with its reason and 0 source requests
    (preparation never talks to the source), so three identical ones
    quarantine the scope — through the real preparation code."""
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from dags.utils import sofascore_all_mens_state as state
    from scrapers.sofascore.season_pipeline import SeasonPlanningError
    from scrapers.sofascore.workload_plan import WorkloadBudgetPolicy

    # The checked-in medallion config stands in for the rendered overlay.
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        Path(__file__).resolve().parents[3]
        / "configs" / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(
        cycle,
        "load_exact_scope",
        lambda *a, **k: {**_scope(), "capture_key": "ENG-Premier League"},
    )
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    monkeypatch.setenv("SOFASCORE_PROXY_BUDGET_ARTIFACT_ID", "b" * 64)
    catalog = MagicMock()
    catalog.competition.return_value = SimpleNamespace(
        capture_allowed=True, unique_tournament_id=17
    )
    catalog.resolve_source_season.return_value = SimpleNamespace(
        season_id=76986, format="split_year"
    )
    runner = MagicMock(side_effect=AssertionError("runner must not start"))
    broken = SeasonPlanningError(
        "stored schedule_last raw failed schema validation"
    )
    result_path = tmp_path / "result.json"
    failures = tmp_path / "failures.json"

    for run_id in ("r1", "r2", "r3"):
        with (
            patch(
                "dags.scripts.prepare_sofascore_workload.load_static_workload_policy",
                return_value=WorkloadBudgetPolicy("b" * 64, {}),
            ),
            patch(
                "dags.scripts.prepare_sofascore_workload.build_capture_runtime",
                return_value=SimpleNamespace(
                    raw_store=MagicMock(), manifest_store=MagicMock()
                ),
            ),
            patch(
                "dags.scripts.prepare_sofascore_workload.SofaScoreCatalog.load",
                return_value=catalog,
            ),
            patch(
                "dags.scripts.prepare_sofascore_workload.plan_season_partition",
                side_effect=broken,
            ),
            patch("dags.scripts.run_sofascore_scraper.main", runner),
        ):
            assert cycle.main(_cycle_argv(tmp_path, "--phase", "season")) == 1

        result = json.loads(result_path.read_text())
        assert result["status"] == "failed"
        [phase] = result["phases"]
        assert phase["phase"] == "season"
        assert phase["status"] == "failed"
        assert phase["source_request_count"] == 0
        assert result["errors"][0].startswith(
            "season: workload_plan_prepare: RuntimeError: every SofaScore "
            "partition was dropped from the season plan"
        )
        reason, source_requests = state.read_scope_outcome(result_path)
        assert source_requests == 0
        state.mark_failed(
            failures, campaign_id="c", scope_key="c:17:76986", run_id=run_id,
            reason=reason, source_requests=source_requests, release="aaaaaaaa",
        )

    runner.assert_not_called()
    record = state.read_failures(failures, campaign_id="c")["c:17:76986"]
    assert record["streak_no_traffic"] == 3
    assert state.is_quarantined_record(record, 3)


@pytest.mark.unit
def test_cycle_result_carries_rejected_rows_of_a_green_phase(tmp_path, monkeypatch):
    """#1352: a phase that refused single rows stays green and says so."""
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    rejected_rows = {
        "bronze.sofascore_event_participants": {"invalid_enum_value": 1}
    }

    def run_capture(argv, **_kwargs):
        output = Path(argv[argv.index("--output") + 1])
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps({
            "errors": [],
            "rejected_rows": rejected_rows,
            "traffic": {"request_count": 0},
        }))
        return 0

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=_plan_double,
        ),
        patch("dags.scripts.run_sofascore_scraper.main", side_effect=run_capture),
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "matches")) == 0

    result = json.loads((tmp_path / "result.json").read_text())
    assert result["status"] == "success"
    assert result["phases"][0]["rejected_rows"] == rejected_rows
    assert "rejected_players" not in result["phases"][0]


@pytest.mark.unit
def test_cycle_reports_a_partial_scope_as_a_finished_task(tmp_path, monkeypatch):
    """#1358: a capture that stopped at its own ceiling ends ``partial`` with
    what is left, why, how long it ran and what it spent — exit 0."""
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    monkeypatch.setenv("SOFASCORE_SCOPE_TIMEOUT_S", "1800")
    monkeypatch.delenv(cycle.SCOPE_DEADLINE_ENV, raising=False)
    deadlines = []

    def run_capture(argv, **_kwargs):
        import os

        deadlines.append(os.environ.get(cycle.SCOPE_DEADLINE_ENV))
        output = Path(argv[argv.index("--output") + 1])
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps({
            "errors": [],
            "traffic": {"paid_proxy_bytes": 4_321},
            "partial": {
                "remaining_matches": 40,
                "stop_reason": "time_budget",
                "elapsed_s": 1_500.0,
                "bytes": 4_321,
            },
        }))
        return 0

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=_plan_double,
        ),
        patch("dags.scripts.run_sofascore_scraper.main", side_effect=run_capture),
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "matches")) == 0

    result = json.loads((tmp_path / "result.json").read_text())
    assert result["status"] == "partial"
    assert result["remaining_matches"] == 40
    assert result["stop_reason"] == "time_budget"
    assert result["bytes"] == 4_321
    assert isinstance(result["elapsed_s"], float)
    assert result["phases"][0]["status"] == "partial"
    # The runner saw the task's deadline; the cycle restores the environment.
    import os
    import time

    assert deadlines[0] is not None
    assert float(deadlines[0]) <= time.time() + 1800
    assert cycle.SCOPE_DEADLINE_ENV not in os.environ


@pytest.mark.unit
def test_cycle_retains_season_continuation_and_never_starts_matches(tmp_path, monkeypatch):
    from tests.unit.scrapers.test_sofascore_history_controller import continuation_report
    paths = cycle.ScopeOverlayPaths(tmp_path/'tournaments.json', tmp_path/'medallion/competitions.yaml')
    monkeypatch.setattr(cycle, 'load_exact_scope', lambda *a, **kw:_scope())
    monkeypatch.setattr(cycle, 'render_scope_overlays', lambda *a, **kw:paths)
    partial = continuation_report()['phases'][0]['partial']
    entities = []
    def run_capture(argv, **kwargs):
        entities.append(argv[argv.index('--entity') + 1])
        dest = Path(argv[argv.index('--output') + 1])
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(json.dumps(dict(errors=[], partial=partial, traffic={'paid_proxy_bytes': 4321})))
        return 0
    with (patch('dags.scripts.prepare_sofascore_workload.prepare_workload_plan', side_effect=_plan_double),
          patch('dags.scripts.run_sofascore_scraper.main', side_effect=run_capture)):
        assert cycle.main(_cycle_argv(tmp_path, '--phase', 'all')) == 0
    report = json.loads((tmp_path/'result.json').read_text())
    assert entities == ['all']
    assert report['status'] == 'partial' and report['errors'] == []
    assert len(report['phases']) == 1 and report['phases'][0]['phase'] == 'season'
    assert report['phases'][0]['partial'] == partial
    assert report['bytes'] == 4321


@pytest.mark.unit
@pytest.mark.parametrize("archive_enabled", [False, True])
def test_cycle_result_carries_elapsed_time_of_a_green_scope(tmp_path, monkeypatch, archive_enabled):
    if archive_enabled:
        monkeypatch.setenv("SOFASCORE_REFRESH_EVIDENCE_DIR", str(tmp_path / "evidence"))
    else:
        monkeypatch.delenv("SOFASCORE_REFRESH_EVIDENCE_DIR", raising=False)
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)

    def run_capture(argv, **_kwargs):
        output = Path(argv[argv.index("--output") + 1])
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps({"errors": [], "traffic": {}}))
        return 0

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=_plan_double,
        ),
        patch("dags.scripts.run_sofascore_scraper.main", side_effect=run_capture),
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "matches")) == 0

    result = json.loads((tmp_path / "result.json").read_text())
    assert result["status"] == "success"
    assert "elapsed_s" in result
    assert "stop_reason" not in result
    from datetime import datetime
    assert datetime.fromisoformat(result["started_at"]) <= datetime.fromisoformat(result["finished_at"])
    if archive_enabled:
        [archive] = (tmp_path / "evidence/scope-attempts").glob("*.json")
        assert json.loads(archive.read_text()) == result
    else:
        assert not (tmp_path / "evidence").exists()


@pytest.mark.unit
@pytest.mark.parametrize("window_in", [60.0, 10_000.0])
def test_cycle_deadline_is_capped_by_the_refresh_window(
    tmp_path, monkeypatch, window_in
):
    """Astra #1358 finding 3: a retry's timeout starts afresh, the batch's
    window deadline does not — the runner gets whichever comes first."""
    import os
    import time

    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    monkeypatch.setenv("SOFASCORE_SCOPE_TIMEOUT_S", "1800")
    window = time.time() + window_in
    monkeypatch.setenv(cycle.WINDOW_DEADLINE_ENV, str(window))
    monkeypatch.delenv(cycle.SCOPE_DEADLINE_ENV, raising=False)
    deadlines = []

    def run_capture(argv, **_kwargs):
        deadlines.append(float(os.environ[cycle.SCOPE_DEADLINE_ENV]))
        output = Path(argv[argv.index("--output") + 1])
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps({"errors": [], "traffic": {}}))
        return 0

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=_plan_double,
        ),
        patch("dags.scripts.run_sofascore_scraper.main", side_effect=run_capture),
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "matches")) == 0

    if window_in < 1800:
        assert deadlines == [window]
    else:
        assert deadlines[0] < window
        assert deadlines[0] <= time.time() + 1800


def test_history_cycle_forwards_exact_ids_to_signed_planner(tmp_path, monkeypatch):
    monkeypatch.setenv("SOFASCORE_HISTORY_MATCH_IDS_JSON", '["900", "2"]')
    monkeypatch.setenv("SOFASCORE_HISTORY_PHASE", "matches")
    monkeypatch.setenv("SOFASCORE_HISTORY_SEASON_EVIDENCE", "bronze")
    paths = cycle.ScopeOverlayPaths(tmp_path / "tournaments.json", tmp_path / "competitions.yaml")
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    with (
        patch("dags.scripts.prepare_sofascore_workload.prepare_workload_plan", side_effect=_plan_double) as planner,
        patch("dags.scripts.run_sofascore_scraper.main", return_value=0),
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "matches", "--season-evidence", "bronze", "--run-id", "july-1")) == 0
    assert planner.call_args.kwargs["explicit_match_ids"] == ("2", "900")
    assert planner.call_args.kwargs["base_run_id"] == "july-1"
    assert planner.call_args.kwargs["force_replace"] is False


@pytest.mark.parametrize("raw", ['{}', 'null', '[]', '[1]', '["01"]', '["1", "1"]', 'broken'])
def test_history_cycle_rejects_invalid_exact_ids_before_scope_loading(tmp_path, monkeypatch, raw):
    monkeypatch.setenv("SOFASCORE_HISTORY_MATCH_IDS_JSON", raw)
    monkeypatch.setenv("SOFASCORE_HISTORY_PHASE", "matches")
    monkeypatch.setenv("SOFASCORE_HISTORY_SEASON_EVIDENCE", "bronze")
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: pytest.fail("no scope load"))
    with pytest.raises(ValueError):
        cycle.main(_cycle_argv(tmp_path, "--phase", "matches", "--season-evidence", "bronze"))


@pytest.mark.parametrize("flags", [[], ["--phase", "matches"], ["--phase", "matches", "--season-evidence", "bronze", "--force-replace"]])
def test_history_cycle_requires_matches_bronze_without_force(tmp_path, monkeypatch, flags):
    monkeypatch.setenv("SOFASCORE_HISTORY_MATCH_IDS_JSON", '["1"]')
    monkeypatch.setenv("SOFASCORE_HISTORY_PHASE", "matches")
    monkeypatch.setenv("SOFASCORE_HISTORY_SEASON_EVIDENCE", "bronze")
    with pytest.raises(SystemExit):
        cycle.main(_cycle_argv(tmp_path, *flags))


@pytest.mark.unit
def test_phase_passes_one_manifest_store_between_planning_and_capture(tmp_path):
    from scrapers.sofascore.manifest import InMemoryManifestStore
    store = InMemoryManifestStore()
    seen = []

    def prepare(**kwargs):
        seen.append(kwargs["manifest_store"])
        return tmp_path / "plan.json"

    def capture(argv, *, manifest_store):
        seen.append(manifest_store)
        return 0

    with (patch("scrapers.sofascore.pipeline.build_manifest_store", return_value=store),
          patch("dags.scripts.prepare_sofascore_workload.prepare_workload_plan", side_effect=prepare),
          patch("dags.scripts.run_sofascore_scraper.main", side_effect=capture)):
        result = cycle.run_phase("matches", {**_scope(), "run_id": "scope-1"},
                                 output_dir=tmp_path,
                                 workload_artifact=tmp_path / "policy.json")
    assert result["status"] == "success"
    assert seen == [store, store]


@pytest.mark.unit
def test_phase_report_preserves_availability_and_control_evidence(tmp_path):
    report = {"control_match_ids": ["20", "21", "22"],
              "control_basis": "unknownchronology:target_order", "before": {}, "after": {}}
    path = tmp_path / "matches.json"
    path.write_text(json.dumps({"endpoint_availability": report, "errors": []}))
    assert cycle._phase_report(path)["endpoint_availability"] == report


@pytest.mark.unit
@pytest.mark.parametrize("events", [0, 153])
def test_verified_season_without_finished_games_waits_before_matches(tmp_path, monkeypatch, events):
    scope = {**_scope(), "tournament_id": 17, "source_season_id": 76986}
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: scope)
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: cycle.ScopeOverlayPaths(
        tmp_path / "registry.json", tmp_path / "medallion" / "competitions.yaml"))
    calls = []
    inventory = {"verified": True, "tournament_id": 17, "source_season_id": 76986,
                 "canonical_season": "2526", "finished_matches": 0, "schedule_events": events}
    def phase(name, *a, **k):
        calls.append(name)
        return {"phase": name, "status": "success", "schedule_inventory": inventory}
    monkeypatch.setattr(cycle, "run_phase", phase)
    assert cycle.main(_cycle_argv(tmp_path, "--phase", "all")) == 0
    assert calls == ["season"]  # Even stale notstarted games cannot trigger paid match capture.
    result = json.loads((tmp_path / "result.json").read_text())
    assert result["status"] == "waiting"
    assert result["waiting_reason"] == "season_has_no_finished_matches"
    assert result["phases"][0]["schedule_inventory"] == inventory


@pytest.mark.unit
@pytest.mark.parametrize("change", [
    {"verified": False}, {"source_season_id": 1}, {"tournament_id": 1},
    {"canonical_season": "2425"}, {"finished_matches": 1}, {"finished_matches": False},
    {"schedule_events": -1},
])
def test_empty_season_wait_requires_verified_exact_inventory(tmp_path, monkeypatch, change):
    scope = {**_scope(), "tournament_id": 17, "source_season_id": 76986}
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: scope)
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: cycle.ScopeOverlayPaths(
        tmp_path / "registry.json", tmp_path / "medallion" / "competitions.yaml"))
    calls = []
    inventory = {"verified": True, "tournament_id": 17, "source_season_id": 76986,
                 "canonical_season": "2526", "finished_matches": 0, "schedule_events": 153, **change}
    def phase(name, *a, **k):
        calls.append(name)
        return {"phase": name, "status": "success", "schedule_inventory": inventory}
    monkeypatch.setattr(cycle, "run_phase", phase)
    assert cycle.main(_cycle_argv(tmp_path, "--phase", "all")) == 0
    assert calls == ["season", "matches"]
    assert json.loads((tmp_path / "result.json").read_text())["status"] == "success"


@pytest.mark.unit
def test_phase_report_preserves_exact_schedule_inventory(tmp_path):
    inventory = {"verified": True, "tournament_id": 136, "source_season_id": 98511,
                 "canonical_season": "2627", "finished_matches": 0, "schedule_events": 153}
    path = tmp_path / "season.json"
    path.write_text(json.dumps({"schedule_inventory": inventory}))
    assert cycle._phase_report(path)["schedule_inventory"] == inventory


@pytest.mark.unit
def test_optional_referee_reject_keeps_diagnostics_and_does_not_block_matches(tmp_path, monkeypatch):
    scope = {**_scope(), "tournament_id": 17, "source_season_id": 76986}
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: scope)
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: cycle.ScopeOverlayPaths(
        tmp_path / "registry.json", tmp_path / "medallion" / "competitions.yaml"))
    inventory = {"verified": True, "tournament_id": 17, "source_season_id": 76986,
                 "canonical_season": "2526", "finished_matches": 5, "schedule_events": 153}
    season = {"phase": "season", "status": "success", "match_phase_ready": True,
              "full_complete": False, "optional_endpoint_errors": [{"endpoint": "referee_profile", "status": "schema_error"}],
              "schedule_inventory": inventory}
    report_path = tmp_path / 'season.json'
    report_path.write_text(json.dumps(season))
    assert cycle._phase_report(report_path)['optional_endpoint_errors'] == season['optional_endpoint_errors']
    calls = []
    def phase(name, *a, **k):
        calls.append(name)
        return season if name == 'season' else {'phase':name, 'status':'success'}
    monkeypatch.setattr(cycle, "run_phase", phase)
    assert cycle.main(_cycle_argv(tmp_path, "--phase", "all")) == 0
    assert calls == ['season', 'matches']
    result = json.loads((tmp_path / 'result.json').read_text())
    assert result['status'] == 'success'
    assert result['phases'][0]['full_complete'] is False


# --- #1374: the players phase buys profiles once the matches closed ---------


@pytest.mark.unit
def test_run_phase_signs_the_players_plan_and_captures_profiles(tmp_path):
    scope = {**_scope(), "run_id": "players-1"}
    plan = tmp_path / "players-plan.json"
    captured = {}

    def capture(argv, **kwargs):
        captured["argv"] = list(argv)
        return 0

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            return_value=plan,
        ) as planner,
        patch("dags.scripts.run_sofascore_scraper.main", side_effect=capture),
    ):
        result = cycle.run_phase(
            "players",
            scope,
            output_dir=tmp_path / "run",
            workload_artifact=tmp_path / "artifact.json",
        )

    assert result == {
        "phase": "players",
        "status": "success",
        "exit_code": 0,
        "plan": str(plan),
        "errors": [],
        # #1357: planner and runner are doubles here -> no Trino round-trip.
        "trino_queries": {"select": 0, "merge": 0, "other": 0},
    }
    assert planner.call_args.kwargs["phase"] == "players"
    # The lane's queue is its rotation, and the campaign's season manifests are
    # written under the "final" key: the dated default would call every scope
    # "season not ready".
    assert planner.call_args.kwargs["players_force"] is True
    assert planner.call_args.kwargs["season_freshness_key"] == "final"
    argv = captured["argv"]
    assert argv[argv.index("--entity") + 1] == "player_capture"
    assert argv[argv.index("--league") + 1] == "SS-17"
    assert argv[argv.index("--canonical-season") + 1] == "2526"
    assert argv[argv.index("--workload-plan") + 1] == str(plan)
    # No slicing: a partial universe would let endpoint-completeness DQ pass on
    # a subset of the season's players.
    assert "--limit" not in argv


@pytest.mark.unit
def test_the_players_phase_runs_alone_and_never_inside_all(tmp_path, monkeypatch):
    calls = []
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    monkeypatch.setattr(
        cycle,
        "run_phase",
        lambda phase, *a, **k: (
            calls.append(phase) or {"phase": phase, "status": "success"}
        ),
    )

    assert cycle.main(_cycle_argv(tmp_path, "--phase", "players")) == 0
    assert calls == ["players"]

    calls.clear()
    assert cycle.main(_cycle_argv(tmp_path, "--phase", "all")) == 0
    assert calls == ["season", "matches"]


@pytest.mark.unit
def test_the_players_phase_refuses_a_pending_season(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        cycle,
        "load_exact_scope",
        lambda *a, **k: pytest.fail("argument validation must come first"),
    )

    with pytest.raises(SystemExit):
        cycle.main(_cycle_argv(
            tmp_path, "--phase", "players", "--allow-pending-season"
        ))

    # The refusal must be the combination check, not argparse not knowing the
    # phase at all — otherwise this test would stay green after a rename.
    assert "cannot use --allow-pending-season" in capsys.readouterr().err


def _raiser(exc):
    def run_phase(phase, *_args, **_kwargs):
        raise exc

    return run_phase


@pytest.mark.unit
def test_a_scope_that_is_only_too_early_defers_green(tmp_path, monkeypatch):
    from dags.scripts.prepare_sofascore_workload import PlayerEvidenceNotReady

    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    monkeypatch.setattr(
        cycle,
        "run_phase",
        _raiser(PlayerEvidenceNotReady("SS-17 match raw/manifest is incomplete")),
    )
    # No paid traffic happened, so this is not an incident: exit 0.
    assert cycle.main(_cycle_argv(tmp_path, "--phase", "players")) == 0
    result = json.loads((tmp_path / "result.json").read_text())
    assert result["status"] == "deferred"
    assert "PlayerEvidenceNotReady" in result["deferral_reason"]


@pytest.mark.unit
def test_a_lost_player_universe_still_fails_the_scope(tmp_path, monkeypatch):
    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    monkeypatch.setattr(
        cycle,
        "run_phase",
        _raiser(RuntimeError("SS-17 player universe is empty")),
    )
    assert cycle.main(_cycle_argv(tmp_path, "--phase", "players")) == 1
    assert json.loads(
        (tmp_path / "result.json").read_text()
    )["status"] == "failed"


@pytest.mark.unit
def test_players_deferred_skips_bronze_dq(tmp_path, monkeypatch):
    from dags.scripts.prepare_sofascore_workload import PlayerEvidenceNotReady

    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)

    def forbidden_dq(*args, **kwargs):
        raise AssertionError("deferred players must not run Bronze DQ")

    monkeypatch.setattr(cycle, "run_scope_bronze_dq", forbidden_dq)
    message = "SS-17 match raw/manifest is incomplete; players cannot be planned"
    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=PlayerEvidenceNotReady(message),
        ),
        patch("dags.scripts.run_sofascore_scraper.main") as runner,
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "players")) == 0

    runner.assert_not_called()
    result = json.loads((tmp_path / "result.json").read_text())
    assert result["status"] == "deferred"
    assert result["deferral_reason"] == f"PlayerEvidenceNotReady: {message}"
    assert result["phases"][0]["source_request_count"] == 0
    assert "bronze_dq" not in result


@pytest.mark.unit
def test_pending_match_evidence_defers_the_phase_without_touching_the_runner(
    tmp_path, monkeypatch
):
    """The seam between the planner's wait and the cycle's green deferral.

    Drives the REAL run_phase with a planner double that reports the everyday
    "matches not closed yet" wait: the deferred scope must stay green, and the
    capture runner must not be invoked at all (zero paid traffic)."""

    from dags.scripts.prepare_sofascore_workload import PlayerEvidenceNotReady

    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    runner_calls = []

    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=PlayerEvidenceNotReady(
                "SS-17 match raw/manifest is incomplete; players cannot be planned"
            ),
        ),
        patch(
            "dags.scripts.run_sofascore_scraper.main",
            side_effect=lambda *a, **k: runner_calls.append(a) or 0,
        ),
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "players")) == 0

    assert runner_calls == []
    result = json.loads((tmp_path / "result.json").read_text())
    assert result["status"] == "deferred"
    assert "players cannot be planned" in result["deferral_reason"]


@pytest.mark.unit
def test_cycle_runs_the_season_fields_phase_and_forwards_no_forced_key(
    tmp_path, monkeypatch
):
    """#1368: the fields phase dispatches through the real run_phase and
    leaves the admission-day key to the preparation (``None``, not the match
    lane's forced ``final``); the capture runs as the season_fields entity."""
    seen = {}

    def load_exact_scope(*_args, **kwargs):
        return _scope()

    def prepare_workload_plan(**kwargs):
        seen["prepare"] = kwargs
        plan = tmp_path / "season_fields-plan.json"
        plan.write_text("{}", encoding="utf-8")
        return plan

    def run_capture(argv, manifest_store=None):
        seen["capture"] = list(argv)
        return 0

    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", load_exact_scope)
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    import dags.scripts.prepare_sofascore_workload as prepare
    import scrapers.sofascore.pipeline as scraper_pipeline

    monkeypatch.setattr(prepare, "prepare_workload_plan", prepare_workload_plan)
    monkeypatch.setattr(
        scraper_pipeline, "build_manifest_store", lambda *a, **k: MagicMock()
    )
    monkeypatch.setattr(
        "dags.scripts.run_sofascore_scraper.main", run_capture
    )

    assert cycle.main(_cycle_argv(tmp_path, "--phase", "season_fields")) == 0

    assert seen["prepare"]["phase"] == "season_fields"
    assert seen["prepare"]["season_freshness_key"] is None
    assert "--entity" in seen["capture"]
    entity = seen["capture"][seen["capture"].index("--entity") + 1]
    assert entity == "season_fields"


@pytest.mark.unit
def test_season_fields_phase_maps_to_its_own_entity_and_plan_phase():
    assert cycle.PLAN_PHASES["season_fields"] == "season_fields"
    assert cycle.CAPTURE_ENTITIES["season_fields"] == "season_fields"


@pytest.mark.unit
def test_source_has_no_players_writes_terminal_players_json_and_runs_zero_dq(
    tmp_path, monkeypatch
):
    from dags.scripts.prepare_sofascore_workload import SourceHasNoPlayers

    paths = cycle.ScopeOverlayPaths(
        tmp_path / "tournaments.json",
        tmp_path / "medallion" / "competitions.yaml",
    )
    monkeypatch.setattr(cycle, "load_exact_scope", lambda *a, **k: _scope())
    monkeypatch.setattr(cycle, "render_scope_overlays", lambda *a, **k: paths)
    seen_dq = {}

    def fake_dq(scope, phases, *, require_complete):
        seen_dq["phases"] = list(phases)
        seen_dq["require_complete"] = require_complete
        return {"status": "success"}

    monkeypatch.setattr(cycle, "run_scope_bronze_dq", fake_dq)
    with (
        patch(
            "dags.scripts.prepare_sofascore_workload.prepare_workload_plan",
            side_effect=SourceHasNoPlayers("SS-16439 has no player evidence"),
        ),
        patch("dags.scripts.run_sofascore_scraper.main") as runner,
    ):
        assert cycle.main(_cycle_argv(tmp_path, "--phase", "players")) == 0

    runner.assert_not_called()
    players_doc = json.loads((tmp_path / "run" / "players.json").read_text())
    assert players_doc["universe_players"] == 0
    assert players_doc["fallback"] is True
    assert players_doc["fallback_reason"] == "no_players_in_source"
    result = json.loads((tmp_path / "result.json").read_text())
    assert result["status"] == "success"
    assert seen_dq["require_complete"] is False
    assert seen_dq["phases"][0]["fallback_reason"] == "no_players_in_source"


def test_phase_report_forwards_player_universe_source_incompleteness_markers(tmp_path):
    """Stage 1: top-level player_universe_gaps and source_incomplete survive _phase_report."""
    output = tmp_path / "players.json"
    output.write_text(
        json.dumps(
            {
                "errors": [],
                "traffic": {"request_count": 4, "endpoint_completeness": 1.0},
                "player_universe_gaps": ["participants omitted scheduled team ids: 42"],
                "source_incomplete": True,
            }
        ),
        encoding="utf-8",
    )

    report = cycle._phase_report(output)

    assert report["player_universe_gaps"] == ["participants omitted scheduled team ids: 42"]
    assert report["source_incomplete"] is True
