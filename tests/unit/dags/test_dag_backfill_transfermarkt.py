"""Production shape and ownership tests for Transfermarkt historical backfill."""

from __future__ import annotations

import importlib
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from utils import transfermarkt_backfill_state as state


def _reload():
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator

    BashOperator._instances.clear()
    PythonOperator._instances.clear()
    sys.modules.pop("dag_backfill_transfermarkt", None)
    sys.modules.pop("dags.dag_backfill_transfermarkt", None)
    return importlib.import_module("dag_backfill_transfermarkt")


_ADMITTED_NOW = datetime(2026, 11, 8, 12, 0, 14, tzinfo=timezone.utc)


def _pinned_datetime(moment):
    class _PinnedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return moment.astimezone().replace(tzinfo=None)
            return moment.astimezone(tz)
    return _PinnedDatetime


@pytest.fixture
def module(monkeypatch):
    monkeypatch.setenv('TM_HISTORY_STREAMS', '1')
    from contextlib import nullcontext
    from scrapers.transfermarkt import history_portion
    monkeypatch.setattr(history_portion, 'bounded_trino', nullcontext)
    from utils import transfermarkt_history_authority
    # These orchestration fixtures use policy stand-ins. Real policy validation
    # is exercised by test_transfermarkt_history_safety against actual policies.
    monkeypatch.setattr(transfermarkt_history_authority, "validate_batch_policy", lambda *_a, **_k: None)
    module = _reload()
    monkeypatch.setattr(module, "existing_batch_requires_paid_io", lambda *_a: True)
    monkeypatch.setattr(module, "datetime", _pinned_datetime(_ADMITTED_NOW))
    return module


def _bash(task_id: str):
    from airflow.operators.bash import BashOperator

    return next(item for item in BashOperator._instances if item.task_id == task_id)


def _python(task_id: str):
    from airflow.operators.python import PythonOperator

    return next(item for item in PythonOperator._instances if item.task_id == task_id)


def test_dag_is_continuous_single_run_and_has_no_scope_selectors(module):
    from dags.utils.transfermarkt_current_timetable import TransfermarktCurrentTimetable

    assert module.dag.dag_id == "dag_backfill_transfermarkt"
    assert isinstance(module.dag.schedule, TransfermarktCurrentTimetable)
    assert module.dag._dag_kwargs["max_active_runs"] == 1
    assert module.dag._dag_kwargs['dagrun_timeout'].total_seconds() == 2700
    assert module.dag._dag_kwargs["catchup"] is False
    params = module.dag._dag_kwargs["params"]
    assert set(params) == {"max_batch", "resume_platform_block"}
    assert params["max_batch"].default == 8
    assert params["max_batch"]._kw["maximum"] == 8
    assert params["resume_platform_block"].default is False


def test_paid_task_is_native_only_raw_first_and_uses_dedicated_pool(module):
    task = _bash("run_historical_scope")
    assert task.is_mapped is True
    assert task._expand_kwargs["env"].operator.task_id == "plan_historical_batch"
    assert task._init_kwargs["pool"] == "transfermarkt_backfill_proxy"
    assert task._init_kwargs["pool_slots"] == 1
    assert task._init_kwargs["priority_weight"] == 10
    assert task._init_kwargs["max_active_tis_per_dag"] == 1
    assert task._init_kwargs["do_xcom_push"] is False
    command = task.bash_command
    assert "--write-mode native-only" in command
    assert "--refresh-mode historical" in command
    assert "--standing-policy" in command
    assert "exit 0" in command
    assert '"${TM_BACKFILL_FINALIZE_ONLY:-false}" != "true"' in command
    assert "trigger" not in command.lower()


def test_strict_preflight_precedes_paid_task_and_finalizer_is_all_done(module):
    preflight = _python("strict_cutover_preflight")
    planner = _python("plan_historical_batch")
    paid = _bash("run_historical_scope")
    finalizer = _python("finalize_historical_batch")
    cooldown = _python("wait_before_next_continuous_run")
    assert planner.task_id in preflight.downstream_task_ids
    assert paid.task_id in planner.downstream_task_ids
    assert finalizer.task_id in paid.downstream_task_ids
    assert finalizer._init_kwargs["trigger_rule"] == "all_done"
    assert cooldown.task_id in finalizer.downstream_task_ids
    assert cooldown._init_kwargs["mode"] == "reschedule"
    assert cooldown._init_kwargs["trigger_rule"] == "all_done"
    assert {
        task._init_kwargs["pool"]
        for task in (preflight, planner, finalizer, cooldown)
    } == {module.BACKFILL_CONTROL_POOL}


def test_mapped_environment_carries_frozen_campaign_not_proxy_secrets(module):
    payload = {
        "scope_id": "GB1__2020",
        "resume_cycle_id": "a" * 64,
        "result_paths": {},
    }
    environment = module._environment_for_scope(
        payload=payload,
        preflight={"revision": 9, "candidate_slot": "b"},
        policy_hash="b" * 64,
        run_id="scheduled__one",
        batch_id="c" * 64,
        lease_id="d" * 64,
        claim_generation=1,
    )

    assert environment["TM_DAG_ID"] == "dag_backfill_transfermarkt"
    assert environment["TM_WRITE_MODE"] == "native-only"
    assert environment["TM_PARSER_VERSION"] == "registry-v2"
    assert environment["TM_SCHEMA_VERSION"] == "4"
    assert environment["TM_REFRESH_MODE"] == "historical"
    assert environment["TRANSFERMARKT_REQUIRE_RAW_STORE"] == "true"
    assert environment["TM_BACKFILL_CLAIM_GENERATION"] == "1"
    assert environment["TM_BACKFILL_ATTEMPT_SEQUENCE"] == "1"
    assert json.loads(environment["TM_SCOPE_PAYLOAD_JSON"]) == payload
    assert "TM_PROXY_CONTROL_TOKEN" not in environment
    assert "TM_BACKFILL_PROXY_CONTROL_TOKEN" not in environment
    # #1387: history keeps its batch-local byte envelope byte for byte.
    assert environment["TM_PARENT_BYTE_BUDGET"] == "352321536"
    assert environment["TM_PARENT_SOFT_BYTE_STOP"] == "335544320"


def test_daily_task_has_strictly_higher_airflow_priority(module):
    sys.modules.pop("dag_ingest_transfermarkt", None)
    sys.modules.pop("dags.dag_ingest_transfermarkt", None)
    dag_ingest_transfermarkt = importlib.import_module("dag_ingest_transfermarkt")

    daily = next(
        item
        for item in __import__(
            "airflow.operators.bash", fromlist=["BashOperator"]
        ).BashOperator._instances
        if item.task_id == "run_exact_child_cycle"
    )
    assert (
        daily._init_kwargs["priority_weight"]
        > _bash("run_historical_scope")._init_kwargs["priority_weight"]
    )
    assert dag_ingest_transfermarkt.dag.dag_id == "dag_ingest_transfermarkt"


def test_finalizer_can_never_authorize_silver(module, monkeypatch):
    from utils import transfermarkt_backfill_finalize as finalize

    monkeypatch.setattr(
        finalize,
        "reconcile_campaign_completion",
        lambda: {"status": "idle", "silver_trigger_allowed": False},
    )

    class _Ti:
        @staticmethod
        def xcom_pull(task_ids):
            assert task_ids == "plan_historical_batch"
            return []

    result = module._finalize_historical_batch(ti=_Ti())
    assert result == {"status": "idle", "silver_trigger_allowed": False}


class _PreflightTi:
    @staticmethod
    def xcom_pull(task_ids):
        assert task_ids == "strict_cutover_preflight"
        return {
            "paid_io_allowed": True,
            "revision": 7,
            "candidate_slot": "b",
        }


def _planner_context(module, *, resume_platform_block):
    return {
        "ti": _PreflightTi(),
        "dag": module.dag,
        "run_id": "manual__incident-resume",
        "params": {
            "max_batch": 8,
            "resume_platform_block": resume_platform_block,
        },
    }


def test_planner_converges_active_open_incident_before_refusing_source_work(
    module,
    monkeypatch,
):
    campaign = SimpleNamespace(
        campaign_id="a" * 64,
        policy_sha256="c" * 64,
        status=state.CampaignStatus.ACTIVE,
    )
    blocked = SimpleNamespace(
        campaign_id=campaign.campaign_id,
        status=state.CampaignStatus.BLOCKED_PLATFORM,
    )
    incident_batch = SimpleNamespace(batch_id="b" * 64)

    class _Repository:
        def __init__(self):
            self.calls = []

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

        def ensure_schema(self):
            pass

        def open_campaign(self):
            return campaign

        def load_scopes(self, campaign_id):
            assert campaign_id == campaign.campaign_id
            return ()

        def reconcile_open_platform_incident(self, current, *, now):
            assert current is campaign
            self.calls.append("incident_converged")
            return blocked, incident_batch

        def reconcile_platform_block(self, current, *, now):
            assert current is blocked
            self.calls.append("blocked_reconciled")

    repository = _Repository()
    monkeypatch.setattr(
        module.BackfillStateRepository,
        "connect",
        lambda: repository,
    )
    monkeypatch.setattr(
        module,
        "_load_backfill_policy",
        lambda: SimpleNamespace(policy_hash="c" * 64),
    )

    with pytest.raises(
        module.AirflowException,
        match="resume_platform_block=true",
    ):
        module._plan_historical_batch(
            **_planner_context(module, resume_platform_block=False)
        )

    assert repository.calls == ["incident_converged", "blocked_reconciled"]


def test_explicit_scope_platform_resume_maps_one_new_source_attempt(
    module,
    monkeypatch,
):
    campaign_id = "a" * 64
    batch_id = "b" * 64
    scope_id = "GB1__2020"
    campaign = SimpleNamespace(
        campaign_id=campaign_id,
        registry_snapshot_id="registry-1",
        policy_sha256="c" * 64,
        status=state.CampaignStatus.ACTIVE,
    )
    blocked = SimpleNamespace(
        campaign_id=campaign_id,
        registry_snapshot_id="registry-1",
        status=state.CampaignStatus.BLOCKED_PLATFORM,
    )
    scope = SimpleNamespace(
        target=SimpleNamespace(scope_id=scope_id),
        status=state.ScopeStatus.RUNNING,
        lease_id="lease-1",
        attempt_count=1,
    )
    batch = SimpleNamespace(
        batch_id=batch_id,
        scope_ids=(scope_id,),
        scope_claim_generations=(1,),
        status=state.BatchStatus.RUNNING,
        registry_snapshot_id=None, standing_policy=None, policy_sha256=None,
        stream_id=None, scope_stream_ids=None, scope_writer_pins=None, recovery_probe=False,
    )

    class _Repository:
        def __init__(self):
            self.recover_called = False

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

        def ensure_schema(self):
            pass

        def open_campaign(self):
            return campaign

        def load_scopes(self, current_campaign_id):
            assert current_campaign_id == campaign_id
            return (scope,)

        def reconcile_open_platform_incident(self, current, *, now):
            assert current is campaign
            return blocked, batch

        def resume_platform_campaign(self, current, *, lease_owner, now):
            assert current is blocked
            return campaign, (scope,), batch

        def load_batches(self, current_campaign_id):
            assert current_campaign_id == campaign_id
            return (batch,)

        def load_attempts(self, current_campaign_id):
            assert current_campaign_id == campaign_id
            return ()

        def recover_batch_claim(self, *_args, **_kwargs):
            self.recover_called = True
            raise AssertionError("incident resume must not reopen scope work")

    repository = _Repository()
    monkeypatch.setattr(
        module.BackfillStateRepository,
        "connect",
        lambda: repository,
    )
    monkeypatch.setattr(
        module,
        "_load_backfill_policy",
        lambda: SimpleNamespace(policy_hash="c" * 64),
    )
    monkeypatch.setattr(module, "read_promoted_registry", lambda **_kwargs: ({},))
    monkeypatch.setattr(
        module,
        "select_recoverable_batch",
        lambda *_args: batch,
    )
    monkeypatch.setattr(
        module,
        "plan_existing_batch",
        lambda *_args, **_kwargs: (
            {
                "scope_id": scope_id,
                "resume_cycle_id": campaign_id,
                "child_cycle_id": "tm-child-one",
                "result_paths": {
                    "base_dir": "/tmp/tm-backfill-test",
                    "entity_staging_dir": "/tmp/tm-backfill-test/entities",
                },
            },
        ),
    )
    monkeypatch.setattr(
        module, "has_matching_scope_attempt_result", lambda **_kwargs: False
    )

    planned = module._plan_historical_batch(
        **_planner_context(module, resume_platform_block=True)
    )

    assert repository.recover_called is False
    assert len(planned) == 1
    assert planned[0]["TM_BACKFILL_FINALIZE_ONLY"] == "false"


def test_legacy_batch_policy_rotation_requires_original_policy(module, monkeypatch):
    campaign = SimpleNamespace(campaign_id="a" * 64, registry_snapshot_id="original-registry",
                              policy_sha256="b" * 64, status=state.CampaignStatus.ACTIVE)
    batch = SimpleNamespace(batch_id="d" * 64, registry_snapshot_id=None, standing_policy=None,
                            policy_sha256=campaign.policy_sha256)
    held = SimpleNamespace(status=state.BatchStatus.WAITING_POLICY)
    batch.transition = lambda status, **_k: held
    suspended = []
    class Repository:
        def __enter__(self): return self
        def __exit__(self, *_a): pass
        def ensure_schema(self): pass
        def open_campaign(self): return campaign
        def load_scopes(self, *_a): return ()
        def load_batches(self, *_a): return (batch,)
        def reconcile_open_platform_incident(self, *_a, **_k): return campaign, None
        def persist_batch_transition(self, before, after): suspended.append(after)
    monkeypatch.setattr(module.BackfillStateRepository, "connect", Repository)
    monkeypatch.setattr(module, "_load_backfill_policy", lambda: SimpleNamespace(policy_hash="c" * 64))
    monkeypatch.setattr(module, "select_recoverable_batch", lambda *_a: batch)
    monkeypatch.setattr(module, "read_promoted_registry", lambda **_k: ({},))
    monkeypatch.setattr(module, "plan_existing_batch", lambda *_a, **_k: ())
    Repository.load_attempts = lambda *_a: ()
    monkeypatch.setattr(module, "_persist_planner_platform_incident", lambda **_k: None)
    assert module._plan_historical_batch(**_planner_context(module, resume_platform_block=False)) == []
    assert suspended == [held]


def test_post_claim_environment_failure_is_bound_to_exact_durable_batch(
    module,
    monkeypatch,
):
    campaign_id = "a" * 64
    batch_id = "b" * 64
    scope_id = "GB1__2020"
    campaign = SimpleNamespace(
        campaign_id=campaign_id,
        registry_snapshot_id="registry-1",
        policy_sha256="c" * 64,
        status=state.CampaignStatus.ACTIVE,
    )
    scope = SimpleNamespace(
        target=SimpleNamespace(scope_id=scope_id),
        status=state.ScopeStatus.RUNNING,
        lease_id="lease-1",
        attempt_count=0,
    )
    batch = SimpleNamespace(
        batch_id=batch_id,
        scope_ids=(scope_id,),
        scope_claim_generations=(1,),
        status=state.BatchStatus.RUNNING,
        registry_snapshot_id=None, standing_policy=None, policy_sha256=None,
        stream_id=None, scope_stream_ids=None, scope_writer_pins=None, recovery_probe=False,
    )

    class _Repository:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            pass

        def ensure_schema(self):
            pass

        def open_campaign(self):
            return campaign

        def load_scopes(self, current_campaign_id):
            assert current_campaign_id == campaign_id
            return (scope,)

        def reconcile_open_platform_incident(self, current, *, now):
            assert current is campaign
            return campaign, None

        def load_batches(self, current_campaign_id):
            assert current_campaign_id == campaign_id
            return (batch,)

        def recover_batch_claim(self, current, scopes, **_kwargs):
            assert current is batch
            return scopes

        def load_attempts(self, current_campaign_id):
            assert current_campaign_id == campaign_id
            return ()

    monkeypatch.setattr(
        module.BackfillStateRepository, "connect", lambda: _Repository()
    )
    monkeypatch.setattr(
        module,
        "_load_backfill_policy",
        lambda: SimpleNamespace(policy_hash="c" * 64),
    )
    monkeypatch.setattr(module, "read_promoted_registry", lambda **_kwargs: ({},))
    monkeypatch.setattr(module, "select_recoverable_batch", lambda *_args: batch)
    monkeypatch.setattr(
        module,
        "plan_existing_batch",
        lambda *_args, **_kwargs: ({
            "scope_id": scope_id,
            "resume_cycle_id": campaign_id,
            "child_cycle_id": "tm-child-one",
            "result_paths": {
                "base_dir": "/tmp/tm-backfill-test",
                "entity_staging_dir": "/tmp/tm-backfill-test/entities",
            },
        },),
    )
    monkeypatch.setattr(
        module,
        "has_matching_scope_attempt_result",
        lambda **_kwargs: (_ for _ in ()).throw(OSError("filesystem drift")),
    )
    incidents = []
    monkeypatch.setattr(
        module,
        "_persist_planner_platform_incident",
        lambda **kwargs: incidents.append(kwargs),
    )

    with pytest.raises(module.AirflowException, match="attempt fence"):
        module._plan_historical_batch(
            **_planner_context(module, resume_platform_block=False)
        )

    assert len(incidents) == 1
    assert incidents[0]["campaign_id"] == campaign_id
    assert incidents[0]["batch_id"] == batch_id
    assert isinstance(incidents[0]["exc"], module.AirflowException)


def test_cooldown_leaf_preserves_upstream_failure(module):
    class _Ti:
        @staticmethod
        def xcom_pull(*, task_ids, key):
            assert task_ids == "plan_historical_batch"
            assert key == "next_poll_at"
            return "2000-01-01T00:00:00+00:00"

    dag_run = SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(task_id="plan_historical_batch", state="failed")
        ]
    )
    with pytest.raises(module.AirflowException, match="upstream task failure"):
        module._backfill_poll_ready(ti=_Ti(), dag_run=dag_run)


def test_history_uses_the_registered_timetable_class(monkeypatch):
    from dags.utils import transfermarkt_current_timetable as registered

    class RegisteredTimetable:
        pass

    # The source plugin registers the dags.utils class. A second import via
    # utils creates another class identity that real Airflow cannot serialize.
    monkeypatch.setattr(registered, 'TransfermarktCurrentTimetable', RegisteredTimetable)
    module = _reload()
    assert isinstance(module.dag.schedule, RegisteredTimetable)


def test_bounded_task_proceeds_under_pinned_admitted_clock(module):
    observed = {}

    @module._bounded_historical_task
    def _probe(**context):
        observed["now"] = module.datetime.now(timezone.utc)
        observed["deadline_at"] = os.environ["TM_HISTORY_DEADLINE_AT"]
        return "admitted"

    assert module.datetime is not datetime
    assert module.datetime.now(timezone.utc) == _ADMITTED_NOW
    assert _probe() == "admitted"
    assert observed["now"] == _ADMITTED_NOW
    expected_deadline = _ADMITTED_NOW + timedelta(seconds=module.MAX_PORTION_SECONDS)
    assert observed["deadline_at"] == expected_deadline.isoformat()


def test_bounded_task_refuses_start_inside_quiet_window(module, monkeypatch):
    monkeypatch.setattr(
        module,
        "datetime",
        _pinned_datetime(datetime(2026, 11, 8, 0, 38, 14, tzinfo=timezone.utc)),
    )

    @module._bounded_historical_task
    def _probe(**context):
        raise AssertionError("decorated body must not run during the quiet window")

    with pytest.raises(module.AirflowException, match="deadline or delivery window"):
        _probe()


def test_history_club_values_propagates_failure_and_finalizer_is_all_done(module):
    scope = _bash('run_historical_scope')
    command = scope['bash_command'] if isinstance(scope, dict) else scope.bash_command
    club_values = command.index('python dags/scripts/run_transfermarkt_club_values.py')
    initialized = command.rfind('club_values_rc=0', 0, club_values)
    captured = command.index('|| club_values_rc=$?', club_values)
    checked = command.index('if [[ "$club_values_rc" -ne 0 ]]; then', captured)
    propagated = command.index('exit "$club_values_rc"', checked)
    final_success = command.rindex('exit 0')
    assert 0 <= initialized < club_values < captured < checked < propagated < final_success
    finalizer = _python('finalize_historical_batch')
    trigger_rule = finalizer._init_kwargs['trigger_rule']
    assert trigger_rule == 'all_done'


def test_run_historical_scope_uses_transfermarkt_bash_operator_without_env_templating(module):
    from utils.transfermarkt_bash_operator import TransfermarktBashOperator

    scope = _bash('run_historical_scope')
    assert isinstance(scope, TransfermarktBashOperator)
    assert 'env' not in scope.template_fields
