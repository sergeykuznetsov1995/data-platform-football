from __future__ import annotations

import importlib
import json
import pathlib
import sys
from datetime import timedelta
from types import SimpleNamespace

import pytest


def _successful_bronze_dq():
    return {"status": "success", "checks": 1, "violations": [], "errors": []}


def _load_dag_module():
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

    BashOperator._instances.clear()
    PythonOperator._instances.clear()
    sys.modules.pop("dags.dag_backfill_sofascore_all_mens", None)
    return importlib.import_module("dags.dag_backfill_sofascore_all_mens")


@pytest.fixture(autouse=True)
def _offline_history_adapter(monkeypatch, tmp_path):
    from scrapers.sofascore import history_inventory
    from tests.unit.scrapers.test_sofascore_history_controller import evidence
    monkeypatch.setattr(history_inventory, "collect", lambda snapshot, **kwargs: (
        evidence(snapshot) if snapshot.get("tournaments") else {"observed_at": "test", "scopes": []}
    ))
    original = _load_dag_module
    def isolated():
        module = original()
        monkeypatch.setattr(module, "CONTROLLER_PATH", str(tmp_path / "controller.json"))
        return module
    monkeypatch.setattr(sys.modules[__name__], "_load_dag_module", isolated)


def _run_scope_operator():
    from airflow.operators.bash import BashOperator

    return next(
        item for item in BashOperator._instances
        if item.task_id == "run_historical_scope"
    )


@pytest.mark.unit
def test_all_mens_backfill_uses_one_bounded_dynamic_operator():
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

    BashOperator._instances.clear()
    PythonOperator._instances.clear()
    sys.modules.pop("dags.dag_backfill_sofascore_all_mens", None)
    module = importlib.import_module("dags.dag_backfill_sofascore_all_mens")
    dag = module.dag

    assert dag.schedule == "@continuous"
    assert dag._dag_kwargs["max_active_runs"] == 1
    assert dag._dag_kwargs["max_active_tasks"] == 3
    assert len(BashOperator._instances) + len(PythonOperator._instances) < 10
    mapped = next(
        item for item in BashOperator._instances
        if item.task_id == "run_historical_scope"
    )
    assert mapped._expand_kwargs["env"].operator.task_id == "plan_historical_batch"
    assert mapped._init_kwargs["pool"] == "sofascore_history_pool"
    assert mapped._init_kwargs["priority_weight"] == 1
    assert "run_sofascore_scope_cycle.py" in mapped.bash_command
    assert '--expected-snapshot-id "${SOFASCORE_EXPECTED_SNAPSHOT_ID}"' in (
        mapped.bash_command
    )
    assert '--dag-id "${AIRFLOW_CTX_DAG_ID}"' in mapped.bash_command
    assert '--run-id "${AIRFLOW_CTX_DAG_RUN_ID}"' in mapped.bash_command
    assert '--task-id "${AIRFLOW_CTX_TASK_ID}"' in mapped.bash_command
    # #1370: the daily registry leagues are refresh-only, never history scopes.
    assert "--registry-overlay" not in mapped.bash_command
    assert mapped._init_kwargs["do_xcom_push"] is False
    assert mapped._init_kwargs["max_active_tis_per_dag"] == 3


@pytest.mark.unit
def test_run_historical_scope_gets_one_airflow_retry_after_lease_grace():
    _load_dag_module()
    mapped = _run_scope_operator()

    # One retry with the same run_id reuses the signed plan and replays
    # finished allocations from raw; the delay must outlast the gateway
    # reaper grace (30 s) so a latched lease is reclaimable.
    assert mapped._init_kwargs["retries"] == 1
    assert mapped._init_kwargs["retry_delay"] >= timedelta(seconds=60)


def _planner_kwargs(module, monkeypatch):
    """Drive ``_plan_historical_batch`` to the planner and capture its kwargs."""

    captured = {}

    def _plan(snapshot, **kwargs):
        captured.update(kwargs)
        return []

    monkeypatch.setattr(
        module.state, "read_snapshot", lambda *a, **k: {"campaign_id": "c"}
    )
    monkeypatch.setattr(module.state, "read_completed", lambda *a, **k: set())
    monkeypatch.setattr(module.state, "read_failures", lambda *a, **k: {})
    monkeypatch.setattr(
        module, "load_static_workload_policy",
        lambda *a, **k: SimpleNamespace(classes={}),
    )
    monkeypatch.setattr(module.state, "plan_historical_batch", _plan)
    assert module._plan_historical_batch(run_id="manual__1") == []
    return captured


@pytest.mark.unit
def test_history_lane_defaults_offer_three_independent_slots(monkeypatch):
    for name in (
        "SOFASCORE_HISTORY_BATCH_SIZE",
        "SOFASCORE_HISTORY_POOL",
        "SOFASCORE_HISTORY_MAX_ACTIVE_TASKS",
        "SOFASCORE_HISTORY_FIRST_START_YEAR",
        "SOFASCORE_HISTORY_RATE_LIMIT_PER_MINUTE",
        "SOFASCORE_HISTORY_PROXY_CONTROL_URL",
        "SOFASCORE_HISTORY_MAX_SCOPE_ATTEMPTS",
    ):
        monkeypatch.delenv(name, raising=False)
    module = _load_dag_module()
    mapped = _run_scope_operator()

    assert module.dag._dag_kwargs["max_active_tasks"] == 3
    assert mapped._init_kwargs["pool"] == "sofascore_history_pool"
    assert mapped._init_kwargs["max_active_tis_per_dag"] == 3
    kwargs = _planner_kwargs(module, monkeypatch)
    assert kwargs["batch_size"] == 1
    assert kwargs["first_start_year"] == 2025
    assert kwargs["history_slots"] == 3
    assert kwargs["task_env"]["SOFASCORE_HISTORY_STATE"] == module.STATE_PATH
    assert kwargs["task_env"]["SOFASCORE_HISTORY_FAILURES"] == module.FAILURES_PATH
    assert kwargs["max_scope_attempts"] == 3
    assert kwargs["failures"] == {}


@pytest.mark.unit
def test_validate_is_isolated_from_sibling_scopes():
    """#1248 ступень 1: батч из трёх скоупов — падение одного не гасит учёт двух других.

    `validate_historical_scope` разложен по тому же плану, но не внутри mapped-группы:
    с дефолтным `all_success` упавший `run[1]` делал `upstream_failed` ВСЕ три validate,
    и finalize помечал failed два оплаченных и успешных скоупа. `all_done` даёт каждому
    validate дойти до своей проверки — «упал ли мой скоуп» он выясняет сам, по своему
    результату."""
    from airflow.operators.python import PythonOperator

    _load_dag_module()
    validate = next(
        item for item in PythonOperator._instances
        if item.task_id == "validate_historical_scope"
    )

    assert validate._init_kwargs.get("trigger_rule") == "all_done"


@pytest.mark.unit
def test_history_lane_knobs_come_from_env(monkeypatch):
    monkeypatch.setenv("SOFASCORE_HISTORY_BATCH_SIZE", "3")
    monkeypatch.setenv("SOFASCORE_HISTORY_POOL", "sofascore_history_pool")
    monkeypatch.setenv("SOFASCORE_HISTORY_MAX_ACTIVE_TASKS", "2")
    monkeypatch.setenv("SOFASCORE_HISTORY_FIRST_START_YEAR", "2024")
    monkeypatch.setenv("SOFASCORE_HISTORY_RATE_LIMIT_PER_MINUTE", "60")
    monkeypatch.setenv(
        "SOFASCORE_HISTORY_PROXY_CONTROL_URL", "http://sofascore-gw-history:8080"
    )
    monkeypatch.setenv("SOFASCORE_HISTORY_MAX_SCOPE_ATTEMPTS", "5")
    module = _load_dag_module()
    mapped = _run_scope_operator()

    assert module.dag._dag_kwargs["max_active_tasks"] == 2
    assert mapped._init_kwargs["pool"] == "sofascore_history_pool"
    assert mapped._init_kwargs["max_active_tis_per_dag"] == 2
    kwargs = _planner_kwargs(module, monkeypatch)
    assert kwargs["batch_size"] == 3
    assert kwargs["first_start_year"] == 2024
    assert kwargs["task_env"] == {
        "SOFASCORE_RATE_LIMIT_PER_MINUTE": "60",
        "SOFASCORE_PROXY_CONTROL_URL": "http://sofascore-gw-history:8080",
        "SOFASCORE_HISTORY_STATE": module.STATE_PATH,
        "SOFASCORE_HISTORY_FAILURES": module.FAILURES_PATH,
        "SOFASCORE_HISTORY_POOL": "sofascore_history_pool",
    }
    assert kwargs["max_scope_attempts"] == 5


@pytest.mark.unit
@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("SOFASCORE_HISTORY_BATCH_SIZE", "0"),
        ("SOFASCORE_HISTORY_MAX_ACTIVE_TASKS", "two"),
        ("SOFASCORE_HISTORY_FIRST_START_YEAR", "1999"),
        ("SOFASCORE_HISTORY_RATE_LIMIT_PER_MINUTE", "61"),
        ("SOFASCORE_HISTORY_MAX_SCOPE_ATTEMPTS", "0"),
    ],
)
def test_invalid_history_lane_knob_fails_dag_parse(monkeypatch, name, value):
    monkeypatch.setenv(name, value)

    with pytest.raises(ValueError, match=name):
        _load_dag_module()


@pytest.mark.unit
def test_history_plans_while_the_daily_ingest_runs(monkeypatch):
    """#1360: history has its own gateway and pool since 03.09, so a queued or
    running ``dag_ingest_sofascore`` must not empty its plan (it used to, and
    the lane idled 30 min per turn through the whole daily run)."""

    from tests.unit.utils.test_sofascore_all_mens_state import _snapshot

    repo_root = pathlib.Path(__file__).resolve().parents[3]
    shipped_policy = repo_root / "configs" / "sofascore" / "workload_policy.json"
    module = _load_dag_module()
    monkeypatch.setattr(module, "WORKLOAD_ARTIFACT", str(shipped_policy))
    # The daily run is in flight; before #1360 this emptied the plan.
    monkeypatch.setattr(module, "_production_dag_active", lambda: True, raising=False)
    monkeypatch.setattr(module.state, "read_snapshot", lambda *a, **k: _snapshot())
    monkeypatch.setattr(module.state, "read_completed", lambda *a, **k: set())
    monkeypatch.setattr(module.state, "read_failures", lambda *a, **k: {})

    assert module._plan_historical_batch(run_id="manual__1")
    assert not hasattr(module, "_history_start_allowed")
    assert not hasattr(module, "HISTORY_BLACKOUT_START_HOUR_UTC")


def _capture_env(scope_key):
    return {
        "SOFASCORE_CAMPAIGN_ACTION": "capture",
        "SOFASCORE_EXPECTED_CAMPAIGN_ID": scope_key.split(":")[0],
        "SOFASCORE_SCOPE_KEY": scope_key,
    }


@pytest.mark.unit
def test_finalize_remembers_failed_scopes_by_map_index(monkeypatch):
    module = _load_dag_module()
    planned = [_capture_env("c:8:825"), _capture_env("c:17:1725")]
    states = {0: "failed", 1: "success"}
    marked = []
    monkeypatch.setattr(
        module.state, "mark_failed",
        lambda path, **kw: marked.append((path, kw)),
    )

    def get_task_instance(task_id, map_index=-1):
        assert task_id in ("run_historical_scope", "validate_historical_scope")
        if task_id == "validate_historical_scope":
            # The bash step decides this case; validation followed it.
            return SimpleNamespace(
                state="upstream_failed" if states[map_index] == "failed"
                else "success"
            )
        return SimpleNamespace(state=states[map_index])

    context = {
        "ti": SimpleNamespace(
            xcom_pull=lambda **kw: planned, xcom_push=lambda **kw: None
        ),
        "dag_run": SimpleNamespace(get_task_instance=get_task_instance),
        "run_id": "manual__2",
    }

    monkeypatch.delenv("SOFASCORE_RELEASE_ROOT", raising=False)
    assert module._finalize_historical_run(**context)["did_work"] is True
    assert marked == [(
        module.FAILURES_PATH,
        {
            "campaign_id": "c", "scope_key": "c:8:825", "run_id": "manual__2",
            # No result path in this plan: the attempt's outcome is unknown,
            # which never extends a no-traffic streak (#1351).
            "reason": "scope result is unreadable",
            "source_requests": None,
            "release": "unknown",
            "season_identity": None,
        },
    )]
    # The memory lives next to the completed-state file.
    assert module.FAILURES_PATH == str(
        module.Path(module.STATE_PATH).with_name("failures.json")
    )


@pytest.mark.unit
def test_finalize_remembers_a_scope_whose_validation_failed(monkeypatch):
    """A paid scope that fails VALIDATION must age towards parking too.

    The bash step succeeds, so ``mark_completed``/``clear_failed`` are never
    reached (validation raises first) — and looking only at the bash task meant
    ``mark_failed`` was never reached either.  The scope stayed ``ready`` at
    ``depth=0``, came back first in the next @continuous run, was paid for in
    full again and failed identically: an unbounded paid loop on one broken
    scope.
    """

    module = _load_dag_module()
    planned = [_capture_env("c:8:825")]
    marked = []
    monkeypatch.setattr(
        module.state, "mark_failed",
        lambda path, **kw: marked.append(kw),
    )

    def get_task_instance(task_id, map_index=-1):
        # Bash green, validation red.
        return SimpleNamespace(
            state="success" if task_id == "run_historical_scope" else "failed"
        )

    context = {
        "ti": SimpleNamespace(
            xcom_pull=lambda **kw: planned, xcom_push=lambda **kw: None
        ),
        "dag_run": SimpleNamespace(get_task_instance=get_task_instance),
        "run_id": "manual__3",
    }

    monkeypatch.delenv("SOFASCORE_RELEASE_ROOT", raising=False)
    module._finalize_historical_run(**context)
    assert marked == [{
        "campaign_id": "c", "scope_key": "c:8:825", "run_id": "manual__3",
        "reason": "scope result is unreadable",
        "source_requests": None,
        "release": "unknown",
        "season_identity": None,
    }]


@pytest.mark.unit
def test_finalize_passes_the_scope_result_reason_traffic_and_release(
    monkeypatch, tmp_path
):
    """#1351: quarantine needs the class of the failure, whether the attempt
    reached the source at all, and which release ran it."""
    module = _load_dag_module()
    result = tmp_path / "result.json"
    long_tail = "x" * 400
    result.write_text(module.json.dumps({
        "status": "failed",
        "errors": [
            "season: capture_engine: endpoint standings_total is nonterminal: "
            "schema_error; attempts: [attempt 1: " + long_tail + "]\nsecond line",
            "matches: other",
        ],
        "phases": [
            {"phase": "season", "request_count": 0, "replay_hits": 9},
            {"phase": "matches", "source_request_count": 0, "request_count": 3},
        ],
    }))
    planned = [{**_capture_env("c:8:825"),
                "SOFASCORE_SCOPE_RESULT_PATH": str(result),
                "SOFASCORE_SEASON_ALIGNMENT_IDENTITY": "season-input-identity"}]
    marked = []
    monkeypatch.setattr(
        module.state, "mark_failed", lambda path, **kw: marked.append(kw)
    )
    monkeypatch.setenv(
        "SOFASCORE_RELEASE_ROOT", "/opt/sofascore/releases/release-1a3d9890"
    )
    context = {
        "ti": SimpleNamespace(
            xcom_pull=lambda **kw: planned, xcom_push=lambda **kw: None
        ),
        "dag_run": SimpleNamespace(
            get_task_instance=lambda task_id, map_index=-1: SimpleNamespace(
                state="failed" if task_id == "run_historical_scope"
                else "upstream_failed"
            )
        ),
        "run_id": "manual__4",
    }

    module._finalize_historical_run(**context)

    assert marked == [{
        "campaign_id": "c", "scope_key": "c:8:825", "run_id": "manual__4",
        "reason": (
            "season: capture_engine: endpoint standings_total is nonterminal: "
            "schema_error"
        ),
        # source_request_count where the phase has it, request_count otherwise.
        "source_requests": 0,
        "release": "1a3d9890",
        "season_identity": "season-input-identity",
    }]


@pytest.mark.unit
def test_finalize_counts_paid_phases_as_traffic(monkeypatch, tmp_path):
    module = _load_dag_module()
    result = tmp_path / "result.json"
    result.write_text(module.json.dumps({
        "status": "failed",
        "errors": ["season: capture_engine: boom"],
        "phases": [{"phase": "season", "source_request_count": 5}],
    }))
    planned = [{**_capture_env("c:8:825"),
                "SOFASCORE_SCOPE_RESULT_PATH": str(result),
                "SOFASCORE_SEASON_ALIGNMENT_IDENTITY": "season-input-identity"}]
    marked = []
    monkeypatch.setattr(
        module.state, "mark_failed", lambda path, **kw: marked.append(kw)
    )
    context = {
        "ti": SimpleNamespace(
            xcom_pull=lambda **kw: planned, xcom_push=lambda **kw: None
        ),
        "dag_run": SimpleNamespace(
            get_task_instance=lambda task_id, map_index=-1: SimpleNamespace(
                state="failed"
            )
        ),
        "run_id": "manual__5",
    }

    module._finalize_historical_run(**context)

    assert marked[0]["source_requests"] == 5
    assert marked[0]["reason"] == "season: capture_engine: boom"


@pytest.mark.unit
def test_validated_scope_clears_its_failure_memory(monkeypatch, tmp_path):
    module = _load_dag_module()
    result = tmp_path / "result.json"
    document = json.loads(
        '{"status": "success", "snapshot_id": "s", "campaign_id": "c",'
        ' "tournament_id": 8, "source_season_id": 825}'
    )
    document["bronze_dq"] = _successful_bronze_dq()
    result.write_text(json.dumps(document))
    calls = []
    monkeypatch.setattr(
        module.state, "mark_completed",
        lambda path, **kw: calls.append(("completed", kw["scope_key"])),
    )
    monkeypatch.setattr(
        module.state, "clear_failed",
        lambda path, **kw: calls.append(("cleared", kw["scope_key"])),
    )

    module._validate_historical_scope(
        SOFASCORE_CAMPAIGN_ACTION="capture",
        SOFASCORE_SCOPE_RESULT_PATH=str(result),
        SOFASCORE_EXPECTED_SNAPSHOT_ID="s",
        SOFASCORE_SCOPE_KEY="c:8:825",
    )

    assert calls == [("completed", "c:8:825"), ("cleared", "c:8:825")]


def _validate_capture(module, monkeypatch, tmp_path, document):
    result = tmp_path / "result.json"
    payload = json.loads(document)
    payload.setdefault("bronze_dq", _successful_bronze_dq())
    result.write_text(json.dumps(payload))
    calls = []
    monkeypatch.setattr(
        module.state, "mark_completed",
        lambda path, **kw: calls.append(("completed", kw["scope_key"])),
    )
    monkeypatch.setattr(
        module.state, "clear_failed",
        lambda path, **kw: calls.append(("cleared", kw["scope_key"])),
    )
    module._validate_historical_scope(
        SOFASCORE_CAMPAIGN_ACTION="capture",
        SOFASCORE_SCOPE_RESULT_PATH=str(result),
        SOFASCORE_EXPECTED_SNAPSHOT_ID="s",
        SOFASCORE_SCOPE_KEY="c:8:825",
    )
    return calls


@pytest.mark.unit
def test_scope_on_a_snapshot_revised_after_planning_is_completed(
    monkeypatch, tmp_path
):
    # #1354: the refresh lane's enrichment advances the snapshot between plan
    # and run; the paid scope of the same campaign/tournament/season counts.
    module = _load_dag_module()

    calls = _validate_capture(
        module, monkeypatch, tmp_path,
        '{"status": "success", "snapshot_id": "revised", "campaign_id": "c",'
        ' "tournament_id": 8, "source_season_id": 825}',
    )

    assert calls == [("completed", "c:8:825"), ("cleared", "c:8:825")]


@pytest.mark.unit
@pytest.mark.parametrize(
    "document",
    [
        '{"status": "success", "snapshot_id": "s", "campaign_id": "other",'
        ' "tournament_id": 8, "source_season_id": 825}',
        '{"status": "success", "snapshot_id": "s", "campaign_id": "c",'
        ' "tournament_id": 8, "source_season_id": 824}',
    ],
)
def test_scope_of_another_campaign_or_season_is_refused(
    monkeypatch, tmp_path, document
):
    from airflow.exceptions import AirflowException

    module = _load_dag_module()

    with pytest.raises(AirflowException, match="provenance mismatch"):
        _validate_capture(module, monkeypatch, tmp_path, document)


@pytest.mark.unit
def test_shipped_static_policy_authorizes_the_ready_history_scopes(monkeypatch):
    """#1245 regression: the static policy carries no measured tournaments.

    ``_plan_historical_batch`` derives ``authorized_season_classes`` from the
    shipped policy itself.  While that derivation handed the planner each
    class's (now always empty) measured tournaments, every ready historical
    scope was filtered out as ``deferred`` and the lane planned NOTHING.

    Nothing here is stubbed except the campaign files on disk: the real
    policy loader, the real derivation and the real planner all run, and
    ``plan_historical_batch`` refuses a mapping of measurement evidence, so
    restoring the original derivation turns this test red instead of green.
    """

    from tests.unit.utils.test_sofascore_all_mens_state import _snapshot

    repo_root = pathlib.Path(__file__).resolve().parents[3]
    shipped_policy = repo_root / "configs" / "sofascore" / "workload_policy.json"
    snapshot = _snapshot()

    module = _load_dag_module()
    monkeypatch.setattr(module, "WORKLOAD_ARTIFACT", str(shipped_policy))
    monkeypatch.setattr(module.state, "read_snapshot", lambda *a, **k: snapshot)
    monkeypatch.setattr(module.state, "read_completed", lambda *a, **k: set())
    monkeypatch.setattr(module.state, "read_failures", lambda *a, **k: {})
    monkeypatch.setattr(module, "HISTORY_BATCH_SIZE", 10)

    planned = module._plan_historical_batch(run_id="manual__1")

    from tests.unit.scrapers.test_sofascore_history_controller import evidence
    unfiltered = module.state.plan_historical_batch(
        snapshot, completed=set(), batch_size=10,
        history_inventory=evidence(snapshot), controller_path=module.CONTROLLER_PATH, dag_run_id="manual__1",
    )
    assert [item["SOFASCORE_SCOPE_KEY"] for item in planned] == [
        item["SOFASCORE_SCOPE_KEY"] for item in unfiltered
    ]
    assert planned


@pytest.mark.unit
def test_finalize_remembers_journaled_rejects_of_a_green_scope(
    monkeypatch, tmp_path
):
    """#1352 (Astra r3): a green scope that journaled rejects passes their
    count and the running release on, so a new release replays it once."""

    module = _load_dag_module()
    result_path = tmp_path / "scope.json"
    result_path.write_text(json.dumps({
        "status": "success",
        "phases": [
            {"phase": "season", "rejected_endpoints": 0},
            {"phase": "matches", "rejected_endpoints": 5},
        ],
    }))
    planned = [{
        **_capture_env("c:8:825"),
        "SOFASCORE_SCOPE_RESULT_PATH": str(result_path),
    }]
    remembered = []
    monkeypatch.setattr(
        module.state, "mark_completed_rejects",
        lambda path, **kw: remembered.append((path, kw)),
    )
    monkeypatch.setattr(
        module.state, "mark_failed",
        lambda path, **kw: pytest.fail("a green scope is not a failure"),
    )
    context = {
        "ti": SimpleNamespace(
            xcom_pull=lambda **kw: planned, xcom_push=lambda **kw: None
        ),
        "dag_run": SimpleNamespace(
            get_task_instance=lambda task_id, map_index=-1: SimpleNamespace(
                state="success"
            )
        ),
        "run_id": "manual__4",
    }

    monkeypatch.setenv(
        "SOFASCORE_RELEASE_ROOT", "/opt/sofascore/releases/release-abcd1234"
    )
    module._finalize_historical_run(**context)
    assert remembered == [(
        module.FAILURES_PATH,
        {
            "campaign_id": "c", "scope_key": "c:8:825",
            "rejected_endpoints": 5, "run_id": "manual__4",
            "release": "abcd1234",
        },
    )]


@pytest.mark.unit
@pytest.mark.parametrize("old_state,allowed", [("failed", True), ("success", True), ("running", False), ("queued", False)])
def test_orphan_checkpoint_reconciles_only_terminal_airflow_run(monkeypatch, tmp_path, old_state, allowed):
    import types
    from contextlib import contextmanager
    from scrapers.sofascore import history_controller
    from tests.unit.scrapers.test_sofascore_history_controller import snapshot, evidence, denominator
    module = _load_dag_module()
    snap = snapshot()
    planned = history_controller.plan(snap, inventory=evidence(snap), checkpoint_path=module.CONTROLLER_PATH,
                                      denominator=denominator(), dag_run_id="old-run")
    old = SimpleNamespace(state=old_state)
    query = SimpleNamespace(filter=lambda *args: SimpleNamespace(one_or_none=lambda: old))
    @contextmanager
    def session():
        yield SimpleNamespace(query=lambda model: query)
    dagrun = types.ModuleType("airflow.models.dagrun")
    dagrun.DagRun = SimpleNamespace(dag_id="dag", run_id="run")
    sessions = types.ModuleType("airflow.utils.session")
    sessions.create_session = session
    monkeypatch.setitem(sys.modules, "airflow.models.dagrun", dagrun)
    monkeypatch.setitem(sys.modules, "airflow.utils.session", sessions)
    captured = []
    def finalize(**context):
        captured.append(context)
        assert context["ti"].xcom_pull(task_ids="plan_historical_batch") == planned
        history_controller.finalize(module.CONTROLLER_PATH, campaign_id=snap["campaign_id"], run_id=context["run_id"])
    monkeypatch.setattr(module, "_finalize_historical_run", finalize)
    if allowed:
        module._recover_history_reservation(snap, "new-run")
        assert captured[0]["run_id"] == "old-run"
        assert history_controller.read_summary(module.CONTROLLER_PATH, snap["campaign_id"])["run"]["finalized"]
    else:
        with pytest.raises(Exception, match="no terminal DagRun"):
            module._recover_history_reservation(snap, "new-run")
        assert captured == []


@pytest.mark.unit
def test_july_portion_does_not_mark_whole_legacy_season_completed(monkeypatch, tmp_path):
    module = _load_dag_module()
    env = _capture_env("campaign-test:17:1725")
    path = tmp_path / "july-result.json"
    path.write_text(json.dumps({"status": "success", "campaign_id": "campaign-test", "tournament_id": 17, "source_season_id": 1725,
                                "bronze_dq": _successful_bronze_dq()}))
    env.update(SOFASCORE_SCOPE_RESULT_PATH=str(path), SOFASCORE_HISTORY_GROUP="july")
    completed, cleared = [], []
    monkeypatch.setattr(module.state, "mark_completed", lambda *args, **kwargs: completed.append(kwargs))
    monkeypatch.setattr(module.state, "clear_failed", lambda *args, **kwargs: cleared.append(kwargs))
    module._validate_historical_scope(**env)
    assert completed == [] and len(cleared) == 1


@pytest.mark.unit
def test_slot_finalizer_recovers_terminal_worker_without_failing_unissued(monkeypatch,tmp_path):
    from scrapers.sofascore import history_controller as controller
    from tests.unit.scrapers.test_sofascore_history_controller import snapshot,evidence,denominator,NOW
    module=_load_dag_module()
    snap=snapshot(ids=(8,17,22,24))
    workers=controller.plan(snap,inventory=evidence(snap),checkpoint_path=module.CONTROLLER_PATH,
        denominator=denominator((8,17,22,24)),dag_run_id='old',slot_count=3,
        result_dir=str(tmp_path/'results'),moment=NOW)
    index,env=controller.claim_scope(module.CONTROLLER_PATH,campaign_id=snap['campaign_id'],run_id='old',slot=0,now=NOW)
    controller.record_scope(module.CONTROLLER_PATH,campaign_id=snap['campaign_id'],run_id='old',slot=0,index=index,started_attempt=True)
    monkeypatch.setattr(module,'STATE_PATH',str(tmp_path/'state.json'))
    monkeypatch.setattr(module,'FAILURES_PATH',str(tmp_path/'failures.json'))
    monkeypatch.setattr(module,'RESULT_DIR',str(tmp_path/'results'))
    monkeypatch.setattr(module.state,'read_snapshot',lambda *args,**kwargs:snap)
    ti=SimpleNamespace(xcom_pull=lambda **kwargs:workers,xcom_push=lambda **kwargs:None)
    dr=SimpleNamespace(get_task_instance=lambda *args,**kwargs:SimpleNamespace(state='failed'))
    result=module._finalize_historical_run(ti=ti,dag_run=dr,run_id='old')
    report=controller.read_summary(module.CONTROLLER_PATH,snap['campaign_id'])['run']
    assert report['finalized'] and report['items']['0']['accounted']
    assert len(report['items'])==1  # unissued scopes remain debt, not failures
    assert len(module.state.read_failures(module.FAILURES_PATH,campaign_id=snap['campaign_id']))==1
    receipt=json.loads(pathlib.Path(result['receipt']).read_text())
    assert receipt['dag_run_id']=='old' and receipt['history_slots_receipt']
    assert receipt['items'][0]['environment']['SOFASCORE_SCOPE_KEY']==env['SOFASCORE_SCOPE_KEY']
    before=pathlib.Path(module.FAILURES_PATH).read_bytes()
    module._finalize_historical_run(ti=ti,dag_run=dr,run_id='old')
    assert pathlib.Path(module.FAILURES_PATH).read_bytes()==before


@pytest.mark.unit
@pytest.mark.parametrize('saved_outcome', [False, True])
def test_slot_finalizer_recovers_durable_season_continuation(monkeypatch, tmp_path, saved_outcome):
    from scrapers.sofascore import history_controller as controller
    from scrapers.sofascore.history_worker import scope_outcome
    from tests.unit.scrapers.test_sofascore_history_controller import (
        snapshot, evidence, denominator, NOW, continuation_report,
    )
    module = _load_dag_module()
    snap = snapshot(ids=(8,))
    controller.plan(snap, inventory=evidence(snap), checkpoint_path=module.CONTROLLER_PATH,
        denominator=denominator((8,)), dag_run_id='old', slot_count=1,
        result_dir=str(tmp_path/'results'), moment=NOW)
    index, env = controller.claim_scope(module.CONTROLLER_PATH, campaign_id=snap['campaign_id'],
                                        run_id='old', slot=0, now=NOW)
    controller.record_scope(module.CONTROLLER_PATH, campaign_id=snap['campaign_id'],
                             run_id='old', slot=0, index=index, started_attempt=True)
    dest = pathlib.Path(env['SOFASCORE_SCOPE_RESULT_PATH'])
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(continuation_report(run_id=env['SOFASCORE_SCOPE_RUN_ID'])))
    if saved_outcome:
        controller.record_scope(module.CONTROLLER_PATH, campaign_id=snap['campaign_id'],
                                 run_id='old', slot=0, index=index, outcome=scope_outcome(env, 0))
    monkeypatch.setattr(module, 'STATE_PATH', str(tmp_path/'state.json'))
    monkeypatch.setattr(module, 'FAILURES_PATH', str(tmp_path/'failures.json'))
    monkeypatch.setattr(module, 'RESULT_DIR', str(tmp_path/'results'))
    monkeypatch.setattr(module.state, 'read_snapshot', lambda *a, **kw:snap)
    ti = SimpleNamespace(xcom_pull=lambda **kw:[], xcom_push=lambda **kw:None)
    dr = SimpleNamespace(get_task_instance=lambda *a, **kw:SimpleNamespace(state='failed'))
    result = module._finalize_historical_run(ti=ti, dag_run=dr, run_id='old')
    ledger = controller.read_summary(module.CONTROLLER_PATH, snap['campaign_id'])['run']
    assert ledger['finalized'] and ledger['items']['0']['accounted']
    assert ledger['items']['0']['outcome']['status'] == 'partial'
    assert not pathlib.Path(module.STATE_PATH).exists()
    assert not pathlib.Path(module.FAILURES_PATH).exists()
    receipt = json.loads(pathlib.Path(result['receipt']).read_text())
    assert receipt['items'][0]['outcome']['status'] == 'partial'
    from dags.utils.sofascore_red_share import history_scope_counts
    stamp = json.loads(dest.read_text())['history_slot']['started_at']
    from datetime import datetime
    end = datetime.fromisoformat(json.loads(dest.read_text())['history_slot']['finished_at'])
    # The fixture starts on NOW; include its real terminal stamp in the readback.
    from datetime import timedelta
    assert history_scope_counts(tmp_path/'results', stamp[:10]+'T00:00:00Z',
        (end + timedelta(days=1)).strftime('%Y-%m-%dT00:00:00Z'), {'old'}) == (0, 1)


@pytest.mark.unit
def test_slot_finalizer_will_not_steal_a_running_capture(monkeypatch,tmp_path):
    from scrapers.sofascore import history_controller as controller
    from tests.unit.scrapers.test_sofascore_history_controller import snapshot,evidence,denominator,NOW
    module=_load_dag_module()
    snap=snapshot()
    workers=controller.plan(snap,inventory=evidence(snap),checkpoint_path=module.CONTROLLER_PATH,
        denominator=denominator(),dag_run_id='old',slot_count=3,moment=NOW)
    controller.claim_scope(module.CONTROLLER_PATH,campaign_id=snap['campaign_id'],run_id='old',slot=0,now=NOW)
    monkeypatch.setattr(module.state,'read_snapshot',lambda *args,**kwargs:snap)
    ti=SimpleNamespace(xcom_pull=lambda **kwargs:workers,xcom_push=lambda **kwargs:None)
    dr=SimpleNamespace(get_task_instance=lambda *args,**kwargs:SimpleNamespace(state='running'))
    with pytest.raises(Exception,match='not terminal'):
        module._finalize_historical_run(ti=ti,dag_run=dr,run_id='old')


@pytest.mark.unit
@pytest.mark.parametrize("verified", [True, False])
def test_legacy_history_waiting_does_not_mark_scope_complete(monkeypatch, tmp_path, verified):
    module = _load_dag_module()
    inventory = {"verified": verified, "tournament_id": 8, "source_season_id": 825,
                 "canonical_season": "2526", "finished_matches": 0, "schedule_events": 153}
    path = tmp_path / "result.json"
    path.write_text(json.dumps({"status": "waiting", "waiting_reason": "season_has_no_finished_matches",
        "campaign_id": "c", "tournament_id": 8, "source_season_id": 825, "run_id": "r",
        "phases": [{"phase": "season", "status": "success", "schedule_inventory": inventory}]}))
    monkeypatch.setattr(module.state, "mark_completed", lambda *a, **k: pytest.fail("waiting is not completion"))
    monkeypatch.setattr(module.state, "clear_failed", lambda *a, **k: pytest.fail("waiting preserves prior failure evidence"))
    env = {"SOFASCORE_CAMPAIGN_ACTION": "capture", "SOFASCORE_SCOPE_RESULT_PATH": str(path),
           "SOFASCORE_SCOPE_KEY": "c:8:825", "SOFASCORE_SCOPE_RUN_ID": "r",
           "SOFASCORE_CANONICAL_SEASON": "2526"}
    if verified:
        assert module._validate_historical_scope(**env) == {"status": "waiting", "scope_key": "c:8:825"}
    else:
        with pytest.raises(module.AirflowException, match="unverified"):
            module._validate_historical_scope(**env)


@pytest.mark.unit
def test_green_slot_worker_keeps_failures_visible_and_does_not_park_control_plane(monkeypatch, tmp_path):
    """S8/S9: the slot task exits 0 once every scope is accounted; red_share
    still counts both failed scopes from the receipt, failures.json keeps the
    source failure, and a lease-API 503 at 0 source requests is not parked."""
    from datetime import datetime
    from scrapers.sofascore import history_controller as controller
    from scrapers.sofascore.history_worker import run_slot
    from dags.utils.sofascore_red_share import history_scope_counts
    from tests.unit.scrapers.test_sofascore_history_controller import snapshot, evidence, denominator, NOW
    module = _load_dag_module()
    snap = snapshot(ids=(8, 17))
    workers = controller.plan(snap, inventory=evidence(snap), checkpoint_path=module.CONTROLLER_PATH,
        denominator=denominator((8, 17)), dag_run_id='run1', slot_count=1,
        result_dir=str(tmp_path/'results'), moment=NOW)
    outcomes = {
        '8': (['matches: SofaScore endpoint did not reach a publishable state: event'], 5),
        '17': (['season: capture_engine: proxy lease API rejected POST /v1/leases (HTTP 503): '
                'durable accounting unavailable'], 0),
    }
    def execute(env, timeout):
        errors, requests = outcomes.get(env['SOFASCORE_TOURNAMENT_ID'], ([], 3))
        dest = pathlib.Path(env['SOFASCORE_SCOPE_RESULT_PATH'])
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text(json.dumps({
            'status': 'failed' if errors else 'success', 'errors': errors,
            'bronze_dq': _successful_bronze_dq(), 'campaign_id': snap['campaign_id'],
            'scope_digest': env['SOFASCORE_SCOPE_KEY'],
            'tournament_id': int(env['SOFASCORE_TOURNAMENT_ID']),
            'source_season_id': int(env['SOFASCORE_SOURCE_SEASON_ID']),
            'run_id': env['SOFASCORE_SCOPE_RUN_ID'],
            'phases': [{'phase': 'season', 'errors': errors, 'source_request_count': requests}]}))
        return 1 if errors else 0
    monkeypatch.setattr(module, 'STATE_PATH', str(tmp_path/'state.json'))
    monkeypatch.setattr(module, 'FAILURES_PATH', str(tmp_path/'failures.json'))
    monkeypatch.setattr(module, 'RESULT_DIR', str(tmp_path/'results'))
    monkeypatch.setattr(module.state, 'read_snapshot', lambda *a, **kw: snap)

    assert run_slot(checkpoint=module.CONTROLLER_PATH, campaign_id=snap['campaign_id'], run_id='run1',
                    slot=0, state_path=module.STATE_PATH, failures_path=module.FAILURES_PATH,
                    admitted=lambda: True, execute=execute, clock=lambda: NOW,
                    sleep=lambda _: None, release='test') == 0

    ledger = controller.read_summary(module.CONTROLLER_PATH, snap['campaign_id'])['run']
    failed_tids = sorted(ledger['plan'][item['plan_index']]['SOFASCORE_TOURNAMENT_ID']
                         for item in ledger['items'].values() if item['outcome']['status'] == 'failed')
    assert failed_tids == ['17', '8'] and all(item['accounted'] for item in ledger['items'].values())
    failures = module.state.read_failures(module.FAILURES_PATH, campaign_id=snap['campaign_id'])
    assert [key.split(':')[1] for key in failures] == ['8']
    assert failures[next(iter(failures))]['count'] == 1

    ti = SimpleNamespace(xcom_pull=lambda **kw: workers, xcom_push=lambda **kw: None)
    dr = SimpleNamespace(get_task_instance=lambda *a, **kw: SimpleNamespace(state='success'))
    result = module._finalize_historical_run(ti=ti, dag_run=dr, run_id='run1')
    receipt = json.loads(pathlib.Path(result['receipt']).read_text())
    failed = sum(item['outcome']['status'] == 'failed' for item in receipt['items'])
    assert failed == 2
    end = max(datetime.fromisoformat(item['finished_at']) for item in receipt['items'])
    assert history_scope_counts(tmp_path/'results', NOW.strftime('%Y-%m-%dT00:00:00Z'),
        (end + timedelta(days=1)).strftime('%Y-%m-%dT00:00:00Z'), {'run1'}) == (2, len(receipt['items']))
