"""Generation binding and cross-stack FotMob publication fence tests."""

from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
import hashlib
import importlib
import json
import sys
from contextlib import contextmanager
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock

import pytest

from scrapers.fotmob.catalog_contract import build_catalog_contract
from scripts import fotmob_runtime
from utils import fotmob_publication as publication


pytestmark = pytest.mark.unit
GIT_SHA = "a" * 40
OTHER_SHA = "b" * 40
START = datetime(2026, 7, 20, 14, tzinfo=timezone.utc)
END = START + timedelta(days=1)


def _automatic_catalog_admission(
    *,
    deployment_id: str = "f" * 32,
    git_sha: str = "a" * 40,
    scheduler_container_id: str = "1" * 64,
    now: datetime | None = None,
) -> dict:
    entities = (
        "leaderboards",
        "matches",
        "season",
        "teams",
        "transfers",
    )
    entity_policy = {
        "match_policy": "finished_only",
        "leaderboard_policy": "all_advertised",
        "team_policy": "global_observed_snapshot",
        "player_policy": "global_observed_snapshot",
        "transfer_policy": {
            "window": "1year",
            "pagination": "unique_hits",
            "completion_scope": "included_ids",
            "completion_signature": "catalog_contract",
        },
    }
    contract = build_catalog_contract(
        catalog_batch_id="batch-1",
        catalog_content_hash="a" * 64,
        classifier_version="fotmob-men-v1",
        included_ids=[47],
        scopes=[(47, "2025 Apertura")],
        entities=entities,
        entity_policy=entity_policy,
    ).as_dict()
    now = now or datetime.now(timezone.utc)
    generation_id = "11111111-1111-1111-1111-111111111111"
    runner_report = {
        "run_id": generation_id,
        "mode": "daily",
        "status": "success",
        "complete": True,
        "completed_at": now.isoformat(),
        "transport": {"proxy_bytes": 0},
        "budget": {
            "requests": 1,
            "direct_bytes": 1024,
            "proxy_bytes": 0,
            "max_requests": 10_000,
            "max_direct_bytes": 512 * 1024 * 1024,
            "max_proxy_bytes": 0,
        },
        "selection": {
            "scope_lane": "current",
            "catalog_contract": contract,
            "entities": list(entities),
            "explicit_scopes": [],
            "competition_limit": 0,
            "season_limit": 0,
            "requests_per_minute": 60,
            "catalog_ids": [47],
            "catalog_decisions": [
                {
                    "competition_id": 47,
                    "catalog_name": "Premier League",
                    "profile_name": "Premier League",
                    "source_gender": "male",
                    "source_age_group": "adult",
                    "source_type": "league",
                    "probe_status": "success",
                    "decision": "included",
                    "reason": "structurally confirmed adult men's competition",
                    "policy_rule": "include_structural_male_adult",
                    "classifier_version": "fotmob-men-v1",
                    "profile_target_key": "leagues?id=47",
                    "profile_content_hash": "b" * 64,
                }
            ],
            "scope_plan_signature": contract["plan_signature"],
            "planned_scopes": ["47=2025 Apertura"],
            "scope_attempts": [
                {
                    "competition_id": 47,
                    "source_season_key": "2025 Apertura",
                    "plan_signature": contract["plan_signature"],
                    "attempt_count": 1,
                    "last_attempt_at": now.isoformat(),
                    "next_retry_at": None,
                    "outcome": "success",
                    "reason": "scope completed",
                    "attempt_identities": [],
                }
            ],
            "completed_transfer_competition_ids": [47],
            "transfer_plan_signature": contract["plan_signature"],
            "deferrals": [],
        },
    }
    catalog_sha = fotmob_runtime._automatic_id_digest([47], label="catalog")[1]
    decision_sha = fotmob_runtime.automatic_decision_digest(
        runner_report["selection"]["catalog_decisions"]
    )[1]
    candidate = {
        "generation_id": generation_id,
        "digest": "d" * 64,
        "transform_task_ids": None,
    }
    publication_payload = {
        "generation_id": generation_id,
        "binding": {
            "schema": "fotmob-publication-v1",
            "source": "fotmob",
            "owner": "isolated",
            "data_interval_start": now.isoformat(),
            "data_interval_end": now.isoformat(),
            "runtime_fingerprint": git_sha,
        },
    }
    return {
        "schema_version": "fotmob-automatic-admission-v1",
        "validated_at": now.isoformat(),
        "classifier_version": "fotmob-men-v1",
        "contract_schema": "fotmob-catalog-v1",
        "scope_observations": {
            "table": "fotmob_competition_scope_observations",
            "table_exists": True,
            "current_view": "fotmob_competition_scope_observations_current",
            "current_view_exists": True,
            "snapshot_run_id": generation_id,
            "catalog_batch_id": contract["catalog_batch_id"],
            "catalog_content_hash": contract["catalog_content_hash"],
            "catalog_id_count": 1,
            "catalog_ids_sha256": catalog_sha,
            "decision_count": 1,
            "decision_ids_sha256": catalog_sha,
            "decision_evidence_sha256": decision_sha,
            "duplicate_decision_count": 0,
            "classifier_version": "fotmob-men-v1",
            "included_id_count": 1,
            "included_ids_sha256": contract["included_ids_sha256"],
        },
        "writer_snapshot": {
            "schema_version": "fotmob-writer-snapshot-v1",
            "transaction_id": "e" * 32,
            "observed_at": now.isoformat(),
            "pause_states": {dag_id: True for dag_id in fotmob_runtime.EXPECTED_DAGS},
            "active_runs": {},
        },
        "legacy_owners": {
            dag_id: {
                "schedule": "@daily" if dag_id == "dag_collect_fotmob_players" else None,
                "is_paused": True,
            }
            for dag_id in (
                "dag_trigger_fotmob_daily",
                "dag_refresh_fotmob",
                "dag_backfill_fotmob",
                "dag_collect_fotmob_players",
            )
        },
        "lane_budgets": {
            lane: {"max_proxy_mib": 0}
            for lane in ("daily", "refresh", "backfill")
        },
        "active_writers": [],
        "current_run_reports": [runner_report],
        "canary": {
            "schema_version": "fotmob-automatic-canary-v1",
            "deployment_id": deployment_id,
            "git_sha": git_sha,
            "scheduler_container_id": scheduler_container_id,
            "generation_id": generation_id,
            "ingest_run_state": "success",
            "candidate_digest": candidate["digest"],
            "runner_report_sha256": "c" * 64,
            "publication": publication_payload,
            "final_publication": {
                "generation_id": generation_id,
                "status": "succeeded",
                "phase": "abandoned",
                "active": False,
                "released": True,
                "published": False,
                "candidate": candidate,
            },
        },
    }


def _automatic_rollout_certificate(admission, *, evidence_dir, handoff):
    raw_boundary = handoff.get("next_scheduled_interval") or {}
    start = datetime.fromisoformat(
        str(raw_boundary.get("data_interval_start", "2026-08-07T14:00:00+00:00"))
    )
    end = datetime.fromisoformat(
        str(raw_boundary.get("data_interval_end", "2026-08-08T14:00:00+00:00"))
    )
    boundary = {
        "schema_version": "fotmob-automatic-boundary-v1",
        "checked_at": (end - timedelta(minutes=30)).isoformat(),
        "selected_date": end.date().isoformat(),
        "state": "future",
        "data_interval_start": start.isoformat(),
        "data_interval_end": end.isoformat(),
        "safe_start": (end - timedelta(minutes=30)).isoformat(),
        "safe_cutoff": (end + timedelta(minutes=45)).isoformat(),
        "passed": True,
    }
    scheduler_state = {
        "next_background_lane": "refresh",
        "daily_date": None,
        "generation": 0,
        "updated_at": "1970-01-01T00:00:00+00:00",
    }
    all_paused = {dag_id: True for dag_id in fotmob_runtime.AUTOMATIC_DAGBAG_DAGS}
    children_paused = {
        dag_id: dag_id not in {"dag_ingest_fotmob"}
        for dag_id in fotmob_runtime.AUTOMATIC_DAGBAG_DAGS
    }
    active_paused = {
        dag_id: dag_id in fotmob_runtime.AUTOMATIC_PAUSED_DAGS
        for dag_id in fotmob_runtime.AUTOMATIC_DAGBAG_DAGS
    }

    def isolated_tx(phase, before, after, minute):
        return {
            "schema_version": "fotmob-writer-snapshot-v1",
            "transaction_id": f"{minute:x}"[-1] * 32,
            "observed_at": (end - timedelta(minutes=minute)).isoformat(),
            "pause_states": before,
            "active_runs": {},
            "pause_states_after": after,
            "phase": phase,
            "scheduler_state": scheduler_state,
        }

    shared_before = dict(fotmob_runtime.EXPECTED_SHARED_PAUSE_STATES)
    shared_after = dict(shared_before)
    shared_after[fotmob_runtime.SHARED_CONSUMER_DAG_ID] = False

    def shared_tx(phase, before, minute):
        return {
            "schema_version": "fotmob-shared-consumer-snapshot-v1",
            "transaction_id": f"{minute:x}"[-1] * 32,
            "observed_at": (end - timedelta(minutes=minute)).isoformat(),
            "dag_id": fotmob_runtime.SHARED_CONSUMER_DAG_ID,
            "phase": phase,
            "pause_states_before": before,
            "pause_states_after": shared_after,
            "schedule_owner": "isolated",
            "active_runs": [],
        }

    return {
        "automatic_rollout": {
            "schema_version": fotmob_runtime.AUTOMATIC_ROLLOUT_SCHEMA,
            "phase": "active",
            "scope_observation_bootstrap": {
                "table": fotmob_runtime.SCOPE_OBSERVATIONS_TABLE,
                "table_exists": True,
                "current_view": fotmob_runtime.SCOPE_OBSERVATIONS_CURRENT_VIEW,
                "current_view_exists": True,
            },
            "canary_report": str(Path(evidence_dir) / "automatic-canary.json"),
        },
        "automatic_activation": {
            "fresh_shared_handoff": {**copy.deepcopy(handoff), "passed": True},
            "daily_boundary_initial": boundary,
            "daily_boundary_commit": dict(boundary),
            "quiescence_before": {"source": "fotmob", "safe": True, "active": False},
            "live_canary": {
                "runner_sha256": admission["canary"]["runner_report_sha256"],
                "runner_bytes": 123,
            },
            "children_transaction": isolated_tx(
                "children", all_paused, children_paused, 28
            ),
            "shared_consumer_unpaused": True,
            "shared_consumer_transaction": shared_tx(
                "unpause", shared_before, 27
            ),
            "shared_consumer_readback": shared_tx(
                "inspect_unpaused", shared_after, 26
            ),
            "control_quiescence_at_commit": {
                "source": "fotmob",
                "safe": True,
                "active": False,
            },
            "owner_unpaused_last": True,
            "owner_transaction": isolated_tx(
                "owner", children_paused, active_paused, 25
            ),
        },
    }


@pytest.mark.parametrize("changes", [{"schedule": None}, {"is_paused": False}])
def test_automatic_admission_requires_daily_collector_to_remain_paused(changes):
    payload = _automatic_catalog_admission()
    payload["legacy_owners"]["dag_collect_fotmob_players"].update(changes)
    with pytest.raises(fotmob_runtime.RuntimeBindingError, match="legacy owner"):
        fotmob_runtime.validate_automatic_catalog_admission(payload)


def test_c1_updater_and_player_collector_are_bound_into_runtime_contract():
    assert fotmob_runtime.EXPECTED_DAGS == publication.FOTMOB_EXPECTED_ISOLATED_DAGS
    assert len(fotmob_runtime.EXPECTED_DAGS) == 7

    collector_id = "dag_collect_fotmob_players"
    collector_path = f"dags/{collector_id}.py"
    assert collector_id in fotmob_runtime.LEGACY_OWNER_DAGS
    assert fotmob_runtime.AUTOMATIC_EXPECTED_SCHEDULES[collector_id] == "@daily"
    assert fotmob_runtime.PROJECTION_SOURCES[f"{collector_id}.py"] == collector_path
    assert collector_path in fotmob_runtime.ISOLATED_DAG_ROOT_PATHS
    assert collector_path in fotmob_runtime.SHARED_REQUIRED_RUNTIME_PATHS

    c1_id = "dag_refresh_fotmob_c1"
    c1_path = f"dags/{c1_id}.py"
    assert fotmob_runtime.AUTOMATIC_EXPECTED_SCHEDULES[c1_id] == "15 * * * *"
    assert fotmob_runtime.PROJECTION_SOURCES[f"{c1_id}.py"] == c1_path
    assert c1_path in fotmob_runtime.ISOLATED_DAG_ROOT_PATHS
    assert c1_path in fotmob_runtime.SHARED_REQUIRED_RUNTIME_PATHS
    assert c1_id not in fotmob_runtime.PAUSED_SERVICE_DAGS
    assert c1_id not in fotmob_runtime.AUTOMATIC_PAUSED_DAGS
    assert c1_id in fotmob_runtime.AUTOMATIC_ACTIVE_DAGS


def test_player_collector_is_bound_into_publication_runtime_identity():
    dag_id = "dag_collect_fotmob_players"
    dag_path = "dags/dag_collect_fotmob_players.py"

    assert dag_id in publication.FOTMOB_EXPECTED_ISOLATED_DAGS
    assert dag_path in publication.FOTMOB_ISOLATED_REQUIRED_RUNTIME_PATHS
    assert dag_path in publication.FOTMOB_SHARED_REQUIRED_RUNTIME_PATHS


def _ceremony_env(monkeypatch):
    """Pin a deployed ceremony so strict fail-closed semantics stay under test."""

    monkeypatch.setenv(
        publication.FOTMOB_DEPLOYMENT_REPORT_PATH_ENV, "/deployment-report.json"
    )


def _issue_930_scope_file() -> Path:
    return (
        Path(__file__).resolve().parents[3]
        / "configs"
        / "fotmob"
        / "issue-930-scopes.txt"
    )


def _issue_930_source_refresh_file() -> Path:
    return (
        Path(__file__).resolve().parents[3]
        / "configs"
        / "fotmob"
        / "issue-930-player-source-refresh.json"
    )


def _isolated_runtime_evidence(tmp_path: Path):
    roots = {
        prefix: tmp_path / prefix.replace("/", "-")
        for prefix in publication.FOTMOB_ISOLATED_RUNTIME_ROOTS
    }
    for root in roots.values():
        root.mkdir(parents=True)
    for relative_path in publication.FOTMOB_ISOLATED_REQUIRED_RUNTIME_PATHS:
        prefix = next(
            candidate
            for candidate in sorted(roots, key=len, reverse=True)
            if relative_path.startswith(candidate + "/")
        )
        path = roots[prefix] / relative_path.removeprefix(prefix + "/")
        path.parent.mkdir(parents=True, exist_ok=True)
        if relative_path == "configs/fotmob/issue-930-scopes.txt":
            path.write_bytes(_issue_930_scope_file().read_bytes())
        elif relative_path == publication.PLAYER_SOURCE_REFRESH_ARTIFACT:
            path.write_bytes(_issue_930_source_refresh_file().read_bytes())
        else:
            path.write_text(relative_path, encoding="utf-8")
    manifest = publication.isolated_runtime_manifest(roots=roots)
    report_path = (tmp_path / "deployment.json").resolve()
    deployment_id = "f" * 32
    container_id = "1" * 64
    automatic_admission = _automatic_catalog_admission(
        deployment_id=deployment_id,
        git_sha=GIT_SHA,
        scheduler_container_id=container_id,
    )
    handoff = {
        "passed": True,
        "shared_scheduler_container": "3" * 64,
        "shared_admission_mount": {"read_only": True},
        "runtime_code_sha256": {"dags/example.py": "e" * 64},
        "runtime_git_sha": GIT_SHA,
        "control_database": {"same_shared_database": True},
        "schedule_owner": "isolated",
        "next_scheduled_interval": {
            "logical_date": "2026-08-07T14:00:00+00:00",
            "data_interval_start": "2026-08-07T14:00:00+00:00",
            "data_interval_end": "2026-08-08T14:00:00+00:00",
            "run_after": "2026-08-08T14:00:00+00:00",
        },
    }
    rollout = _automatic_rollout_certificate(
        automatic_admission,
        evidence_dir=tmp_path,
        handoff=handoff,
    )
    report = {
        "schema_version": "fotmob-deploy-v2",
        "passed": True,
        "activation_state": "active",
        "kept_paused": False,
        "paused": sorted(
            {
                publication.FOTMOB_ISOLATED_DAILY_DAG_ID,
                "dag_refresh_fotmob",
                "dag_backfill_fotmob",
                "dag_collect_fotmob_players",
            }
        ),
        "unpaused": sorted(
            {
                publication.FOTMOB_AUTOMATIC_OWNER_DAG_ID,
                "dag_ingest_fotmob",
                "dag_refresh_fotmob_c1",
            }
        ),
        "container_report_path": str(report_path),
        "evidence_dir": str(tmp_path.resolve()),
        "generated_at": automatic_admission["validated_at"],
        "deployment_id": deployment_id,
        "git_sha": GIT_SHA,
        "scheduler_container_id": container_id,
        "resolved_image_id": "sha256:" + "2" * 64,
        "isolated_runtime_sha256": manifest,
        "shared_handoff_final": handoff,
        "automatic_catalog_admission": automatic_admission,
        **rollout,
    }
    report_path.write_text(json.dumps(report), encoding="utf-8")
    environment = {
        publication.FOTMOB_ISOLATED_STACK_ENV: "1",
        publication.FOTMOB_DEPLOYMENT_ID_ENV: deployment_id,
        publication.FOTMOB_RUNTIME_FINGERPRINT_ENV: GIT_SHA,
        publication.FOTMOB_DEPLOYMENT_REPORT_PATH_ENV: str(report_path),
        "TELEGRAM_BOT_TOKEN": "must-not-appear",
    }
    dag_run = SimpleNamespace(
        dag_id=publication.FOTMOB_AUTOMATIC_OWNER_DAG_ID,
        run_type="scheduled",
    )
    return roots, report_path, report, environment, dag_run


def _shared_runtime_evidence(tmp_path: Path):
    roots = {
        prefix: tmp_path / ("shared-" + prefix.replace("/", "-"))
        for prefix in publication.FOTMOB_SHARED_RUNTIME_ROOTS
    }
    for root in roots.values():
        root.mkdir(parents=True)
    for relative_path in publication.FOTMOB_SHARED_REQUIRED_RUNTIME_PATHS:
        prefix = next(
            candidate
            for candidate in sorted(roots, key=len, reverse=True)
            if relative_path.startswith(candidate + "/")
        )
        path = roots[prefix] / relative_path.removeprefix(prefix + "/")
        path.parent.mkdir(parents=True, exist_ok=True)
        if relative_path == "configs/fotmob/issue-930-scopes.txt":
            path.write_bytes(_issue_930_scope_file().read_bytes())
        elif relative_path == publication.PLAYER_SOURCE_REFRESH_ARTIFACT:
            path.write_bytes(_issue_930_source_refresh_file().read_bytes())
        else:
            path.write_text(relative_path, encoding="utf-8")
    manifest = publication.shared_runtime_manifest(roots=roots)
    report_path = (tmp_path / "shared-deployment.json").resolve()
    deployment_id = "e" * 32
    container_id = "3" * 64
    control = {
        "same_runtime_configuration": True,
        "shared": {
            "same_shared_database": True,
            "migrations": {
                "status": "passed",
                "checksum_verified": True,
                "versions": [1],
            },
        },
        "isolated": {
            "same_shared_database": True,
            "migrations": {
                "status": "passed",
                "checksum_verified": True,
                "versions": [1],
            },
        },
    }
    handoff = {
        "passed": True,
        "schedule_owner": "isolated",
        "runtime_git_sha": GIT_SHA,
        "shared_scheduler_container": container_id,
        "shared_admission_mount": {
            "type": "bind",
            "source": str(tmp_path.resolve()),
            "destination": publication.FOTMOB_SHARED_EVIDENCE_ROOT,
            "read_only": True,
            "report_path": str(report_path),
        },
        "runtime_code_sha256": manifest,
        "control_database": control["shared"],
    }
    report = {
        "schema_version": "fotmob-deploy-v2",
        "passed": True,
        "activation_state": "kept_paused",
        "kept_paused": True,
        "paused": sorted(publication.FOTMOB_EXPECTED_ISOLATED_DAGS),
        "unpaused": [],
        "deployment_id": deployment_id,
        "git_sha": GIT_SHA,
        "shared_container_report_path": str(report_path),
        "control_database": control,
        "shared_handoff_initial": handoff,
        "shared_handoff_final": dict(handoff),
    }
    report_path.write_text(json.dumps(report), encoding="utf-8")
    environment = {
        publication.FOTMOB_RUNTIME_FINGERPRINT_ENV: GIT_SHA,
        publication.FOTMOB_SHARED_DEPLOYMENT_REPORT_PATH_ENV: str(report_path),
        "FBREF_CONTROL_DB_URI": "postgresql://control.example/airflow",
        "TRINO_PASSWORD": "must-not-appear",
    }
    dag_run = SimpleNamespace(
        dag_id=publication.FOTMOB_SHARED_MASTER_DAG_ID,
        run_type="scheduled",
    )
    return roots, report_path, report, environment, dag_run


def _pending_automatic_shared_wait_report(tmp_path: Path, report: dict) -> dict:
    deployment_id = report["deployment_id"]
    isolated_id = "1" * 64
    handoff = dict(report["shared_handoff_final"])
    handoff["next_scheduled_interval"] = {
        "logical_date": "2026-08-07T14:00:00+00:00",
        "data_interval_start": "2026-08-07T14:00:00+00:00",
        "data_interval_end": "2026-08-08T14:00:00+00:00",
        "run_after": "2026-08-08T14:00:00+00:00",
    }
    admission = _automatic_catalog_admission(
        deployment_id=deployment_id,
        git_sha=GIT_SHA,
        scheduler_container_id=isolated_id,
        now=datetime(2026, 8, 8, 13, 35, tzinfo=timezone.utc),
    )
    certificate = _automatic_rollout_certificate(
        admission,
        evidence_dir=tmp_path,
        handoff=handoff,
    )
    full_activation = certificate["automatic_activation"]
    pending_activation = {
        key: full_activation[key]
        for key in (
            "fresh_shared_handoff",
            "daily_boundary_initial",
            "daily_boundary_commit",
            "quiescence_before",
            "live_canary",
            "children_transaction",
        )
    }
    pending_activation.update(
        shared_consumer_unpaused=False,
        owner_unpaused_last=False,
    )
    report.update(
        activation_state="pending_automatic",
        kept_paused=False,
        passed=True,
        paused=sorted(
            {
                publication.FOTMOB_AUTOMATIC_OWNER_DAG_ID,
                publication.FOTMOB_ISOLATED_DAILY_DAG_ID,
                "dag_refresh_fotmob",
                "dag_backfill_fotmob",
                "dag_collect_fotmob_players",
            }
        ),
        unpaused=["dag_ingest_fotmob", "dag_refresh_fotmob_c1"],
        evidence_dir=str(tmp_path.resolve()),
        generated_at="2026-08-08T13:36:00+00:00",
        scheduler_container_id=isolated_id,
        shared_handoff_initial=handoff,
        shared_handoff_final=handoff,
        automatic_catalog_admission=admission,
        automatic_rollout={
            **certificate["automatic_rollout"],
            "phase": "pending_owner",
        },
        automatic_activation=pending_activation,
    )
    return certificate


def _pending_consumer_report(report: dict) -> dict[str, str]:
    boundary = {
        "logical_date": START.isoformat(timespec="microseconds"),
        "data_interval_start": START.isoformat(timespec="microseconds"),
        "data_interval_end": END.isoformat(timespec="microseconds"),
        "run_after": END.isoformat(timespec="microseconds"),
    }
    report.update(
        activation_state="pending_consumer",
        kept_paused=False,
        paused=[publication.FOTMOB_ISOLATED_DAILY_DAG_ID],
        unpaused=sorted(
            publication.FOTMOB_EXPECTED_ISOLATED_DAGS
            - {publication.FOTMOB_ISOLATED_DAILY_DAG_ID}
        ),
        schedule_boundary={
            "shared_dag_id": "dag_sofascore_pipeline",
            "isolated_dag_id": publication.FOTMOB_ISOLATED_DAILY_DAG_ID,
            **{
                name: dict(boundary)
                for name in (
                    "shared_initial",
                    "shared_final",
                    "isolated_initial",
                    "isolated_final",
                    "shared_commit",
                    "isolated_commit",
                )
            },
            "exact_match": True,
        },
        activation_safety_window={
            "checked_at": (END - timedelta(hours=1)).isoformat(timespec="microseconds"),
            "next_boundary": END.isoformat(timespec="microseconds"),
            "remaining_seconds": 3600,
            "required_seconds": 900,
            "timeout_seconds": 300,
            "passed": True,
        },
        scheduled_activation={
            "status": "pending",
            "producer_dag_id": publication.FOTMOB_ISOLATED_DAILY_DAG_ID,
            "consumer_dag_id": "dag_sofascore_pipeline",
            "resume_required": True,
        },
    )
    return boundary


def _mutate_pending_consumer_report(report: dict, case: str) -> None:
    proof = report["schedule_boundary"]
    activation = report["scheduled_activation"]
    safety = report["activation_safety_window"]
    if case == "valid":
        return
    if case == "valid_last_error":
        activation["last_error"] = "TimeoutError: consumer not created yet"
    elif case == "missing_proof_boundary":
        del proof["shared_commit"]
    elif case == "extra_proof_key":
        proof["forged"] = True
    elif case == "missing_boundary_field":
        del proof["shared_initial"]["run_after"]
    elif case == "extra_boundary_field":
        proof["shared_initial"]["forged"] = "value"
    elif case == "wrong_proof_dag":
        proof["shared_dag_id"] = "dag_master_pipeline"
    elif case == "wrong_isolated_proof_dag":
        proof["isolated_dag_id"] = "dag_ingest_fotmob"
    elif case == "false_exact_match":
        proof["exact_match"] = False
    elif case == "wrong_activation_dag":
        activation["consumer_dag_id"] = "dag_master_pipeline"
    elif case == "extra_activation_key":
        activation["forged"] = True
    elif case == "empty_last_error":
        activation["last_error"] = " "
    elif case == "missing_safety_field":
        del safety["checked_at"]
    elif case == "extra_safety_key":
        safety["forged"] = True
    elif case == "boolean_safety_integer":
        safety["timeout_seconds"] = True
    elif case == "bad_safety_formula":
        safety["timeout_seconds"] = 1200
        safety["required_seconds"] = 900
    elif case == "insufficient_remaining":
        safety["remaining_seconds"] = 899
    elif case == "inverted_safety_window":
        safety["next_boundary"] = safety["checked_at"]
    else:  # pragma: no cover - the parametrized corpus is exhaustive
        raise AssertionError(f"unknown pending mutation: {case}")


@pytest.mark.parametrize(
    ("case", "accepted"),
    (
        ("valid", True),
        ("valid_last_error", True),
        ("missing_proof_boundary", False),
        ("extra_proof_key", False),
        ("missing_boundary_field", False),
        ("extra_boundary_field", False),
        ("wrong_proof_dag", False),
        ("wrong_isolated_proof_dag", False),
        ("false_exact_match", False),
        ("wrong_activation_dag", False),
        ("extra_activation_key", False),
        ("empty_last_error", False),
        ("missing_safety_field", False),
        ("extra_safety_key", False),
        ("boolean_safety_integer", False),
        ("bad_safety_formula", False),
        ("insufficient_remaining", False),
        ("inverted_safety_window", False),
    ),
)
def test_pending_consumer_task_runtime_rejects_forged_reports(
    case, accepted
):
    report = {}
    _pending_consumer_report(report)
    _mutate_pending_consumer_report(report, case)
    binding = _binding()
    generation_id = publication.make_generation_id(binding)
    writer_identity = {
        "component": "bronze_runner",
        "mode": "daily",
        "publication": {"generation_id": generation_id, "binding": binding},
    }
    publication_error = type(publication._airflow_exception("test"))
    try:
        publication._validate_pending_consumer_runtime(
            report,
            require_scheduled_owner=False,
            writer_identity=writer_identity,
            context={},
            runtime_fingerprint_value=GIT_SHA,
        )
        outcome = True
    except publication_error:
        outcome = False

    assert outcome is accepted


def test_scheduled_runtime_attestation_binds_report_container_and_manifest(tmp_path):
    roots, _path, _report, environment, dag_run = _isolated_runtime_evidence(tmp_path)

    result = publication.attest_fotmob_isolated_runtime(
        environ=environment,
        hostname="1" * 12,
        roots=roots,
        dag_run=dag_run,
    )

    assert result["deployment_id"] == "f" * 32
    assert result["scheduler_container_id"] == "1" * 64
    assert result["runtime_file_count"] == len(
        publication.FOTMOB_ISOLATED_REQUIRED_RUNTIME_PATHS
    )
    assert "must-not-appear" not in json.dumps(result)


@pytest.mark.parametrize("run_type", ["manual", "scheduled"])
def test_deployed_player_collector_owner_gets_retry_stable_nonzero_identity(
    tmp_path, monkeypatch, run_type
):
    roots, _path, _report, environment, _dag_run = _isolated_runtime_evidence(
        tmp_path
    )
    dag_run = SimpleNamespace(
        dag_id="dag_collect_fotmob_players",
        run_type=run_type,
        run_id=f"{run_type}__collector-1",
        logical_date=START,
        data_interval_start=START,
        data_interval_end=START + timedelta(days=1) if run_type == "scheduled" else START,
    )
    context = {
        "dag_run": dag_run,
        "data_interval_start": START,
        "data_interval_end": START + timedelta(days=1) if run_type == "scheduled" else START,
    }
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)

    admitted = publication.attest_fotmob_player_collector_runtime(
        environ=environment,
        hostname="1" * 12,
        roots=roots,
        **context,
    )
    first = publication.expected_player_collector_publication(context)
    second = publication.expected_player_collector_publication(context)

    assert admitted["deployment_id"] == "f" * 32
    assert first == second
    if run_type == "scheduled":
        assert first["binding"]["data_interval_start"] == START.isoformat(timespec="microseconds")
        assert first["binding"]["data_interval_end"] == (START + timedelta(days=1)).isoformat(timespec="microseconds")
    assert first["binding"]["data_interval_start"] < first["binding"][
        "data_interval_end"
    ]


@pytest.mark.parametrize("run_type", ["manual", "scheduled"])
def test_deployed_player_collector_initializer_uses_same_owner_admission(
    tmp_path, monkeypatch, run_type
):
    roots, _path, _report, environment, _dag_run = _isolated_runtime_evidence(
        tmp_path
    )
    for key, value in environment.items():
        monkeypatch.setenv(key, value)
    initialize = MagicMock(return_value={"phase": "writing", "active": True})
    monkeypatch.setattr(
        publication,
        "_control_store",
        lambda: SimpleNamespace(initialize_publication_generation=initialize),
    )
    dag_run = SimpleNamespace(
        dag_id="dag_collect_fotmob_players",
        run_type=run_type,
        run_id=f"{run_type}__collector-1",
        logical_date=START,
        data_interval_start=START,
        data_interval_end=START + timedelta(days=1) if run_type == "scheduled" else START,
    )

    result = publication.initialize_fotmob_player_collector_publication(
        dag_run=dag_run,
        data_interval_start=START,
        data_interval_end=START + timedelta(days=1) if run_type == "scheduled" else START,
        hostname="1" * 12,
        roots=roots,
        ti=MagicMock(),
    )

    assert initialize.call_args.kwargs["dag_id"] == "dag_collect_fotmob_players"
    assert initialize.call_args.kwargs["binding"] == result["binding"]
    assert result["binding"]["data_interval_start"] < result["binding"][
        "data_interval_end"
    ]


@pytest.mark.parametrize("run_type", ["manual", "scheduled"])
def test_player_collector_finalizer_targets_the_initialized_generation(
    monkeypatch, run_type,
):
    _ceremony_env(monkeypatch)
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    dag_run = SimpleNamespace(
        dag_id="dag_collect_fotmob_players",
        run_type=run_type,
        run_id=f"{run_type}__collector-1",
        logical_date=START,
        data_interval_start=START,
        data_interval_end=START + timedelta(days=1) if run_type == "scheduled" else START,
        get_task_instances=lambda: [
            SimpleNamespace(
                task_id="trigger_fotmob_player_collector", state="success"
            )
        ],
    )
    context = {
        "dag_run": dag_run,
        "data_interval_start": START,
        "data_interval_end": START + timedelta(days=1) if run_type == "scheduled" else START,
    }

    initialized = publication.expected_player_collector_publication(context)
    finalized = publication.fail_unsealed_fotmob_player_collector_publication(
        success_task_id="trigger_fotmob_player_collector",
        writer_task_ids=["trigger_fotmob_player_collector"],
        **context,
    )

    assert finalized["generation_id"] == initialized["generation_id"]


def test_active_player_collector_writer_requires_exact_child_and_profile(
    tmp_path, monkeypatch
):
    roots, _path, _report, environment, _dag_run = _isolated_runtime_evidence(tmp_path)
    binding = _binding()
    generation_id = publication.make_generation_id(binding)
    payload = {"generation_id": generation_id, "binding": binding}
    profile = {
        "mode": "players",
        "scope": "",
        "catalog_contract": "",
        "entities": "players",
        "max_requests": publication.PLAYER_COLLECTOR_MAX_REQUESTS,
        "max_direct_mib": publication.PLAYER_COLLECTOR_MAX_DIRECT_MIB,
        "max_proxy_mib": 0,
        "competition_limit": 0,
        "season_limit": 0,
        "match_limit": 0,
        "team_limit": 0,
        "player_limit": publication.PLAYER_COLLECTOR_PLAYER_LIMIT,
        "requests_per_minute": publication.PLAYER_COLLECTOR_REQUESTS_PER_MINUTE,
        "max_attempts": 4,
        "deadline": "",
        "source_refresh_profile": "",
        "source_refresh_targets_sha256": "",
    }
    authorization = {
        "owner_run_id": "manual__collector-1",
        "ingest_run_id": f"fotmob_players__{generation_id}",
        "lane": "players",
        "conf": profile,
    }
    monkeypatch.setattr(
        publication,
        "_active_owner_writer_authorization",
        lambda *_args, **_kwargs: dict(authorization),
    )

    ingest = SimpleNamespace(
        dag_id="dag_ingest_fotmob",
        run_id=authorization["ingest_run_id"],
        conf={**profile, publication.FOTMOB_PUBLICATION_CONF_KEY: payload},
    )
    admitted = publication.attest_fotmob_isolated_runtime(
        environ=environment,
        hostname="1" * 12,
        roots=roots,
        require_scheduled_owner=False,
        dag_run=ingest,
    )
    assert admitted["automatic_writer_lifecycle"]["lane"] == "players"

    ingest.conf = {
        **ingest.conf,
        "player_limit": publication.PLAYER_COLLECTOR_PLAYER_LIMIT + 1,
    }
    with pytest.raises(Exception, match="player collector profile differs"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            require_scheduled_owner=False,
            dag_run=ingest,
        )


def test_active_orchestrated_players_writer_allows_1915_deadline_and_runner_defaults(
    tmp_path, monkeypatch
):
    roots, _path, _report, environment, _dag_run = _isolated_runtime_evidence(tmp_path)
    binding = _binding()
    generation_id = publication.make_generation_id(binding)
    payload = {"generation_id": generation_id, "binding": binding}
    deadline = f"2026-08-08T{publication.PLAYER_COLLECTOR_DEADLINE.isoformat()}+00:00"
    owner_conf = {
        "mode": "players",
        "scope": "",
        "catalog_contract": "",
        "entities": "players",
        "max_requests": publication.PLAYER_COLLECTOR_MAX_REQUESTS,
        "max_direct_mib": publication.PLAYER_COLLECTOR_MAX_DIRECT_MIB,
        "max_proxy_mib": 0,
        "competition_limit": 0,
        "season_limit": 0,
        "player_limit": publication.PLAYER_COLLECTOR_PLAYER_LIMIT,
        "requests_per_minute": publication.PLAYER_COLLECTOR_REQUESTS_PER_MINUTE,
        "deadline": deadline,
    }
    authorization = {
        "owner_dag_id": publication.FOTMOB_AUTOMATIC_OWNER_DAG_ID,
        "owner_run_id": "scheduled__owner",
        "ingest_run_id": f"fotmob_orchestrated__{generation_id}",
        "lane": "players",
        "conf": owner_conf,
    }
    monkeypatch.setattr(
        publication,
        "_active_owner_writer_authorization",
        lambda *_args, **_kwargs: dict(authorization),
    )

    ingest = SimpleNamespace(
        dag_id="dag_ingest_fotmob",
        run_id=authorization["ingest_run_id"],
        conf={**owner_conf, publication.FOTMOB_PUBLICATION_CONF_KEY: payload},
    )
    admitted = publication.attest_fotmob_isolated_runtime(
        environ=environment,
        hostname="1" * 12,
        roots=roots,
        require_scheduled_owner=False,
        dag_run=ingest,
    )
    assert admitted["automatic_writer_lifecycle"]["lane"] == "players"

    runner_identity = {
        "component": "bronze_runner",
        "dag_id": "dag_ingest_fotmob",
        "run_id": authorization["ingest_run_id"],
        "scopes": [],
        **owner_conf,
        "match_limit": 0,
        "team_limit": 0,
        "max_attempts": 4,
        "next_build_id": "",
        "source_refresh_profile": "",
        "source_refresh_targets_sha256": "",
        "source_refresh_target_count": 0,
        "publication": payload,
    }
    assert publication._validate_active_automatic_writer(runner_identity)["lane"] == "players"

    for bad_deadline in ("", "2026-08-08T20:00:00+00:00"):
        bad_ingest = SimpleNamespace(
            dag_id="dag_ingest_fotmob",
            run_id=authorization["ingest_run_id"],
            conf={
                **owner_conf,
                "deadline": bad_deadline,
                publication.FOTMOB_PUBLICATION_CONF_KEY: payload,
            },
        )
        with pytest.raises(Exception, match="player collector profile differs"):
            publication.attest_fotmob_isolated_runtime(
                environ=environment,
                hostname="1" * 12,
                roots=roots,
                require_scheduled_owner=False,
                dag_run=bad_ingest,
            )


@pytest.mark.parametrize("lane", ["daily", "transfers"])
def test_active_automatic_writer_requires_exact_child_ids_and_owner_profile(
    tmp_path, monkeypatch, lane
):
    roots, _report_path, _report, environment, _dag_run = (
        _isolated_runtime_evidence(tmp_path)
    )
    binding = _binding()
    generation_id = publication.make_generation_id(binding)
    payload = {"generation_id": generation_id, "binding": binding}
    profile = {
        "mode": "daily",
        "scope": "",
        "catalog_contract": publication.FOTMOB_CATALOG_CONTRACT_SCHEMA,
        "entities": ",".join(publication.FOTMOB_DAILY_ENTITIES),
        "max_requests": publication.FOTMOB_DAILY_MAX_REQUESTS,
        "max_direct_mib": publication.FOTMOB_DAILY_MAX_DIRECT_MIB,
        "max_proxy_mib": 0,
        "competition_limit": 0,
        "season_limit": 0,
        "requests_per_minute": publication.FOTMOB_DAILY_REQUESTS_PER_MINUTE,
        "deadline": "",
    }
    if lane == "transfers":
        profile.update(
            mode="transfers",
            entities="transfers",
            max_requests=6000,
            max_direct_mib=512,
            deadline="2026-08-08T02:00:00+00:00",
        )
    authorization = {
        "owner_run_id": "scheduled__owner",
        "ingest_run_id": f"fotmob_orchestrated__{generation_id}",
        "lane": lane,
        "conf": profile,
    }
    monkeypatch.setattr(
        publication,
        "_active_owner_writer_authorization",
        lambda *_args, **_kwargs: dict(authorization),
    )

    ingest = SimpleNamespace(
        dag_id="dag_ingest_fotmob",
        run_id=authorization["ingest_run_id"],
        conf={**profile, publication.FOTMOB_PUBLICATION_CONF_KEY: payload},
    )
    admitted = publication.attest_fotmob_isolated_runtime(
        environ=environment,
        hostname="1" * 12,
        roots=roots,
        require_scheduled_owner=False,
        dag_run=ingest,
    )
    assert admitted["automatic_writer_lifecycle"]["lane"] == lane

    for mutation in (
        {"run_id": "manual__borrowed"},
        {"entities": "season,matches"},
        {"max_requests": publication.FOTMOB_DAILY_MAX_REQUESTS - 1},
        {"season_limit": 1},
        {"deadline": "2026-08-08T13:30:00+00:00"},
    ):
        candidate = SimpleNamespace(
            dag_id="dag_ingest_fotmob",
            run_id=mutation.get("run_id", authorization["ingest_run_id"]),
            conf={
                **profile,
                **{key: value for key, value in mutation.items() if key != "run_id"},
                publication.FOTMOB_PUBLICATION_CONF_KEY: payload,
            },
        )
        with pytest.raises(Exception, match="identity differs|profile differs"):
            publication.attest_fotmob_isolated_runtime(
                environ=environment,
                hostname="1" * 12,
                roots=roots,
                require_scheduled_owner=False,
                dag_run=candidate,
            )

    runner_identity = {
        "component": "bronze_runner",
        "dag_id": "dag_ingest_fotmob",
        "run_id": authorization["ingest_run_id"],
        "scopes": [],
        "entities": list(publication.FOTMOB_DAILY_ENTITIES),
        **profile,
        "match_limit": 0,
        "team_limit": 0,
        "player_limit": 0,
        "max_attempts": 4,
        "next_build_id": "",
        "source_refresh_profile": None,
        "source_refresh_targets_sha256": None,
        "source_refresh_target_count": None,
        "publication": payload,
    }
    runner = publication.attest_fotmob_isolated_runtime(
        environ=environment,
        hostname="1" * 12,
        roots=roots,
        require_scheduled_owner=False,
        writer_identity=runner_identity,
    )
    assert runner["automatic_writer_lifecycle"]["ingest_run_id"] == (
        authorization["ingest_run_id"]
    )
    with pytest.raises(Exception, match="runner profile differs"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            require_scheduled_owner=False,
            writer_identity={**runner_identity, "player_limit": 1},
        )

    # #1590: the legacy Silver child is no longer an authorized writer.
    silver = SimpleNamespace(
        dag_id="dag_transform_fotmob_silver",
        run_id=f"fotmob_silver__{generation_id}",
        conf={publication.FOTMOB_PUBLICATION_CONF_KEY: payload},
    )
    with pytest.raises(Exception, match="component is not authorized"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            require_scheduled_owner=False,
            dag_run=silver,
        )


def test_pending_runtime_allows_only_the_exact_scheduled_producer(
    tmp_path, monkeypatch
):
    roots, report_path, report, environment, _dag_run = _isolated_runtime_evidence(
        tmp_path
    )
    _pending_consumer_report(report)
    report_path.write_text(json.dumps(report), encoding="utf-8")

    class DagRun:
        @staticmethod
        def generate_run_id(_run_type, logical_date):
            return "scheduled__" + logical_date.isoformat()

    models = sys.modules["airflow.models"]
    monkeypatch.setattr(models, "DagRun", DagRun, raising=False)
    types_module = ModuleType("airflow.utils.types")
    types_module.DagRunType = SimpleNamespace(SCHEDULED="scheduled")
    monkeypatch.setitem(sys.modules, "airflow.utils.types", types_module)
    expected_run_id = "scheduled__" + START.isoformat()
    dag_run = SimpleNamespace(
        dag_id=publication.FOTMOB_ISOLATED_DAILY_DAG_ID,
        run_type="scheduled",
        run_id=expected_run_id,
    )

    admitted = publication.attest_fotmob_isolated_runtime(
        environ=environment,
        hostname="1" * 12,
        roots=roots,
        dag_run=dag_run,
        data_interval_start=START,
        data_interval_end=END,
    )
    assert admitted["pending_consumer"]["generation_id"] == (
        publication.make_generation_id(_binding())
    )

    dag_run.run_id = "scheduled__forged"
    with pytest.raises(Exception, match="pending producer interval differs"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            dag_run=dag_run,
            data_interval_start=START,
            data_interval_end=END,
        )


def test_pending_runtime_allows_only_exact_daily_child_writers(tmp_path):
    roots, report_path, report, environment, _dag_run = _isolated_runtime_evidence(
        tmp_path
    )
    _pending_consumer_report(report)
    report_path.write_text(json.dumps(report), encoding="utf-8")
    binding = _binding()
    generation_id = publication.make_generation_id(binding)
    payload = {"generation_id": generation_id, "binding": binding}

    bronze = publication.attest_fotmob_isolated_runtime(
        environ=environment,
        hostname="1" * 12,
        roots=roots,
        require_scheduled_owner=False,
        writer_identity={
            "component": "bronze_runner",
            "mode": "daily",
            "publication": payload,
        },
    )
    assert bronze["pending_consumer"]["generation_id"] == generation_id

    # #1590: the legacy Silver child is no longer a pending writer.
    silver_run = SimpleNamespace(
        dag_id="dag_transform_fotmob_silver",
        run_id=f"fotmob_silver__{generation_id}",
        conf={publication.FOTMOB_PUBLICATION_CONF_KEY: payload},
    )
    with pytest.raises(Exception, match="pending writer identity differs"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            require_scheduled_owner=False,
            dag_run=silver_run,
        )

    with pytest.raises(Exception, match="pending Bronze writer is not daily"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            require_scheduled_owner=False,
            writer_identity={
                "component": "bronze_runner",
                "mode": "replay",
                "publication": payload,
            },
        )



def test_scheduled_runtime_attestation_rejects_drift_manual_and_pending(tmp_path):
    roots, report_path, report, environment, dag_run = _isolated_runtime_evidence(
        tmp_path
    )
    service = roots["scrapers"] / "fotmob/service.py"
    service.write_text("drift", encoding="utf-8")
    with pytest.raises(Exception, match="runtime bytes differ"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            dag_run=dag_run,
        )

    service.write_text("scrapers/fotmob/service.py", encoding="utf-8")
    with pytest.raises(Exception, match="exact scheduled DagRun"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            dag_run=SimpleNamespace(
                dag_id=publication.FOTMOB_ISOLATED_DAILY_DAG_ID,
                run_type="manual",
            ),
        )

    report["activation_state"] = "committed_pending_trigger"
    report_path.write_text(json.dumps(report), encoding="utf-8")
    with pytest.raises(Exception, match="no completed active"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            dag_run=dag_run,
        )


def test_shared_runtime_attestation_binds_report_container_control_and_bytes(
    tmp_path,
):
    roots, _path, _report, environment, dag_run = _shared_runtime_evidence(tmp_path)

    result = publication.attest_fotmob_shared_runtime(
        environ=environment,
        hostname="3" * 12,
        roots=roots,
        dag_run=dag_run,
    )

    assert result["deployment_id"] == "e" * 32
    assert result["shared_scheduler_container_id"] == "3" * 64
    assert result["runtime_file_count"] == len(
        publication.FOTMOB_SHARED_REQUIRED_RUNTIME_PATHS
    )
    assert result["control_database_bound"] is True
    assert "must-not-appear" not in json.dumps(result)


def test_shared_task_and_host_admission_cover_the_same_required_runtime():
    assert publication.FOTMOB_SHARED_REQUIRED_RUNTIME_PATHS == frozenset(
        fotmob_runtime.SHARED_REQUIRED_RUNTIME_PATHS
    )
    assert "scrapers/fotmob/scope_codec.py" in (
        publication.FOTMOB_ISOLATED_REQUIRED_RUNTIME_PATHS
    )
    assert "scrapers/fotmob/scope_codec.py" in (
        publication.FOTMOB_SHARED_REQUIRED_RUNTIME_PATHS
    )


def test_shared_runtime_attestation_rejects_drift_manual_and_stale_handoff(
    tmp_path,
):
    roots, report_path, report, environment, dag_run = _shared_runtime_evidence(
        tmp_path
    )
    service = roots["scrapers"] / "fotmob/service.py"
    service.write_text("drift", encoding="utf-8")
    with pytest.raises(Exception, match="runtime bytes differ"):
        publication.attest_fotmob_shared_runtime(
            environ=environment,
            hostname="3" * 12,
            roots=roots,
            dag_run=dag_run,
        )

    service.write_text("scrapers/fotmob/service.py", encoding="utf-8")
    with pytest.raises(Exception, match="exact scheduled master DagRun"):
        publication.attest_fotmob_shared_runtime(
            environ=environment,
            hostname="3" * 12,
            roots=roots,
            dag_run=SimpleNamespace(
                dag_id=publication.FOTMOB_SHARED_MASTER_DAG_ID,
                run_type="manual",
            ),
        )

    report["shared_handoff_final"]["shared_scheduler_container"] = "4" * 64
    report_path.write_text(json.dumps(report), encoding="utf-8")
    with pytest.raises(Exception, match="exact handoff identity"):
        publication.attest_fotmob_shared_runtime(
            environ=environment,
            hostname="3" * 12,
            roots=roots,
            dag_run=dag_run,
        )


def test_shared_runtime_attestation_rejects_active_isolated_admission(tmp_path):
    roots, report_path, report, environment, dag_run = _shared_runtime_evidence(
        tmp_path
    )
    report.update(
        activation_state="active",
        kept_paused=False,
        paused=[],
        unpaused=sorted(publication.FOTMOB_EXPECTED_ISOLATED_DAGS),
    )
    report_path.write_text(json.dumps(report), encoding="utf-8")

    with pytest.raises(Exception, match="no completed deployment admission"):
        publication.attest_fotmob_shared_runtime(
            environ=environment,
            hostname="3" * 12,
            roots=roots,
            dag_run=dag_run,
        )


def test_pending_automatic_sofa_sensor_waits_without_claim_then_active_claims(
    tmp_path, monkeypatch
):
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    roots, report_path, report, environment, _dag_run = _shared_runtime_evidence(
        tmp_path
    )
    certificate = _pending_automatic_shared_wait_report(tmp_path, report)
    report_path.write_text(json.dumps(report), encoding="utf-8")
    context = _context()
    context["dag_run"].dag_id = publication.FOTMOB_SHARED_CONSUMER_DAG_ID
    context["dag_run"].run_type = "scheduled"
    context["ti"].task_id = "wait_for_fotmob_publication"
    context.update(environ=environment, hostname="3" * 12, roots=roots)
    store = SimpleNamespace(
        get_publication_generation=MagicMock(),
        claim_publication_generation=MagicMock(),
    )
    monkeypatch.setattr(publication, "_control_store", lambda: store)

    assert (
        publication.wait_and_claim_fotmob_publication(
            publication_owner="isolated", **context
        )
        is False
    )
    store.get_publication_generation.assert_not_called()
    store.claim_publication_generation.assert_not_called()

    report.update(
        activation_state="active",
        paused=sorted(
            {
                publication.FOTMOB_ISOLATED_DAILY_DAG_ID,
                "dag_refresh_fotmob",
                "dag_backfill_fotmob",
                "dag_collect_fotmob_players",
            }
        ),
        unpaused=sorted(
            {
                publication.FOTMOB_AUTOMATIC_OWNER_DAG_ID,
                "dag_ingest_fotmob",
                "dag_refresh_fotmob_c1",
            }
        ),
        automatic_rollout=certificate["automatic_rollout"],
        automatic_activation=certificate["automatic_activation"],
    )
    report_path.write_text(json.dumps(report), encoding="utf-8")
    binding = _binding()
    store.get_publication_generation.return_value = {
        "binding": binding,
        "phase": "ready",
        "status": "succeeded",
        "active": True,
    }
    store.claim_publication_generation.return_value = {
        "binding": binding,
        "phase": "consuming",
        "status": "succeeded",
        "active": True,
    }

    assert (
        publication.wait_and_claim_fotmob_publication(
            publication_owner="isolated", **context
        )
        is True
    )
    store.claim_publication_generation.assert_called_once()


def test_pending_automatic_report_never_authorizes_non_sensor_task(tmp_path):
    roots, report_path, report, environment, _dag_run = _shared_runtime_evidence(
        tmp_path
    )
    _pending_automatic_shared_wait_report(tmp_path, report)
    report_path.write_text(json.dumps(report), encoding="utf-8")

    with pytest.raises(Exception, match="wait-sensor-only"):
        publication.attest_fotmob_shared_runtime(
            environ=environment,
            hostname="3" * 12,
            roots=roots,
            allow_pending_wait=True,
            require_scheduled_owner=False,
            dag_run=SimpleNamespace(
                dag_id=publication.FOTMOB_SHARED_CONSUMER_DAG_ID,
                run_type="scheduled",
            ),
            ti=SimpleNamespace(task_id="finalize_fotmob_publication"),
        )


def test_kept_paused_attestation_allows_only_exact_issue930_bronze(
    tmp_path,
):
    roots, report_path, report, environment, _dag_run = _isolated_runtime_evidence(
        tmp_path
    )
    report.update(
        activation_state="kept_paused",
        kept_paused=True,
        paused=sorted(publication.FOTMOB_EXPECTED_ISOLATED_DAGS),
        unpaused=[],
        generated_at="2026-07-21T10:00:00Z",
    )
    start = datetime(2026, 7, 22, 10, 0, 1, tzinfo=timezone.utc)
    binding = publication.make_publication_binding(
        owner="isolated",
        data_interval_start=start,
        data_interval_end=start + timedelta(seconds=1),
        fingerprint=GIT_SHA,
    )
    lifecycle_publication = {
        "generation_id": publication.make_generation_id(binding),
        "binding": binding,
    }
    report_path.write_text(json.dumps(report), encoding="utf-8")
    scopes = _issue_930_scope_file().read_text(encoding="utf-8").splitlines()
    bronze = publication.attest_fotmob_isolated_runtime(
        environ=environment,
        hostname="1" * 12,
        roots=roots,
        require_scheduled_owner=False,
        allow_kept_paused_writer=True,
        writer_identity={
            "component": "bronze_runner",
            "mode": "replay",
            "scopes": scopes,
            "entities": sorted(publication.FOTMOB_ISSUE930_WRITER_ENTITIES),
            "competition_limit": 0,
            "season_limit": 0,
            "publication": lifecycle_publication,
        },
    )
    assert bronze["issue930_lifecycle"] == {
        "mode": "replay",
        "attempt": 1,
        "generation_id": lifecycle_publication["generation_id"],
    }

    # #1590: the legacy Silver child is no longer a coordinator writer.
    silver_run = SimpleNamespace(
        dag_id="dag_transform_fotmob_silver",
        run_id="fotmob_silver__" + lifecycle_publication["generation_id"],
        conf={"fotmob_publication": lifecycle_publication},
    )
    with pytest.raises(Exception, match="not coordinator-owned"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            require_scheduled_owner=False,
            allow_kept_paused_writer=True,
            dag_run=silver_run,
        )

    with pytest.raises(Exception, match="mode/attempt identity differs"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            require_scheduled_owner=False,
            allow_kept_paused_writer=True,
            writer_identity={
                "component": "bronze_runner",
                "mode": "daily",
                "publication": lifecycle_publication,
            },
        )


def test_kept_paused_attestation_rejects_removed_rollback_silver(tmp_path):
    roots, report_path, report, environment, _dag_run = _isolated_runtime_evidence(
        tmp_path
    )
    report.update(
        activation_state="kept_paused",
        kept_paused=True,
        paused=sorted(publication.FOTMOB_EXPECTED_ISOLATED_DAGS),
        unpaused=[],
        generated_at="2026-07-21T10:00:00Z",
    )
    start = datetime(2026, 7, 21, 10, 0, 3, tzinfo=timezone.utc)
    binding = publication.make_publication_binding(
        owner="isolated",
        data_interval_start=start,
        data_interval_end=start + timedelta(seconds=1),
        fingerprint=GIT_SHA,
    )
    lifecycle_publication = {
        "generation_id": publication.make_generation_id(binding),
        "binding": binding,
    }
    report_path.write_text(json.dumps(report), encoding="utf-8")
    run_id = "rollback_silver__" + lifecycle_publication["generation_id"].replace(
        "-", ""
    )
    # #1590: the rollback Silver namespace no longer exists.
    with pytest.raises(Exception, match="coordinator namespace"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            require_scheduled_owner=False,
            allow_kept_paused_writer=True,
            dag_run=SimpleNamespace(
                dag_id="dag_transform_fotmob_silver",
                run_id=run_id,
                conf={"fotmob_publication": lifecycle_publication},
            ),
        )

    with pytest.raises(Exception, match="coordinator namespace"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            require_scheduled_owner=False,
            allow_kept_paused_writer=True,
            dag_run=SimpleNamespace(
                dag_id="dag_ingest_fotmob",
                run_id=run_id,
                conf={"fotmob_publication": lifecycle_publication},
            ),
        )


def test_kept_paused_attestation_binds_exact_source_refresh_profile(tmp_path):
    roots, report_path, report, environment, _dag_run = _isolated_runtime_evidence(
        tmp_path
    )
    report.update(
        activation_state="kept_paused",
        kept_paused=True,
        paused=sorted(publication.FOTMOB_EXPECTED_ISOLATED_DAGS),
        unpaused=[],
        generated_at="2026-07-21T10:00:00Z",
    )
    start = datetime(2026, 7, 22, 10, 0, 0, tzinfo=timezone.utc)
    binding = publication.make_publication_binding(
        owner="isolated",
        data_interval_start=start,
        data_interval_end=start + timedelta(seconds=1),
        fingerprint=GIT_SHA,
    )
    lifecycle_publication = {
        "generation_id": publication.make_generation_id(binding),
        "binding": binding,
    }
    report_path.write_text(json.dumps(report), encoding="utf-8")
    identity = {
        "component": "bronze_runner",
        "mode": "backfill",
        "scopes": [],
        "entities": ["players"],
        "competition_limit": 0,
        "season_limit": 0,
        "match_limit": 0,
        "team_limit": 0,
        "player_limit": 0,
        "max_requests": publication.PLAYER_SOURCE_REFRESH_MAX_REQUESTS,
        "max_direct_mib": publication.PLAYER_SOURCE_REFRESH_MAX_DIRECT_MIB,
        "max_proxy_mib": 0,
        "requests_per_minute": 30,
        "max_attempts": 4,
        "next_build_id": "",
        "source_refresh_profile": publication.PLAYER_SOURCE_REFRESH_PROFILE,
        "source_refresh_targets_sha256": (publication.PLAYER_SOURCE_REFRESH_SHA256),
        "source_refresh_target_count": (publication.PLAYER_SOURCE_REFRESH_TARGET_COUNT),
        "publication": lifecycle_publication,
    }

    admitted = publication.attest_fotmob_isolated_runtime(
        environ=environment,
        hostname="1" * 12,
        roots=roots,
        require_scheduled_owner=False,
        allow_kept_paused_writer=True,
        writer_identity=identity,
    )

    assert admitted["issue930_lifecycle"] == {
        "mode": "backfill",
        "attempt": 1,
        "generation_id": lifecycle_publication["generation_id"],
        "source_refresh_profile": publication.PLAYER_SOURCE_REFRESH_PROFILE,
        "source_refresh_targets_sha256": publication.PLAYER_SOURCE_REFRESH_SHA256,
        "source_refresh_target_count": publication.PLAYER_SOURCE_REFRESH_TARGET_COUNT,
    }

    mutations = {
        "source_refresh_profile": "unreviewed",
        "source_refresh_targets_sha256": "0" * 64,
        "source_refresh_target_count": 8,
        "max_requests": publication.PLAYER_SOURCE_REFRESH_MAX_REQUESTS - 1,
        "player_limit": 7,
    }
    for field, value in mutations.items():
        with pytest.raises(Exception, match="source-refresh contract differs"):
            publication.attest_fotmob_isolated_runtime(
                environ=environment,
                hostname="1" * 12,
                roots=roots,
                require_scheduled_owner=False,
                allow_kept_paused_writer=True,
                writer_identity={**identity, field: value},
            )

    with pytest.raises(Exception, match="source-refresh contract differs"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            require_scheduled_owner=False,
            allow_kept_paused_writer=True,
            writer_identity={**identity, "scopes": ""},
        )


def test_kept_paused_validator_accepts_spaced_exact_source_season(monkeypatch):
    scope = "230=2025 Apertura"
    scope_sha256 = hashlib.sha256(f"{scope}\n".encode("utf-8")).hexdigest()
    monkeypatch.setattr(publication, "FOTMOB_DAILY_SCOPE_COUNT", 1)
    monkeypatch.setattr(publication, "FOTMOB_DAILY_SCOPE_SHA256", scope_sha256)
    binding = publication.make_publication_binding(
        owner="isolated",
        data_interval_start=START + timedelta(days=1),
        data_interval_end=START + timedelta(days=1, seconds=1),
        fingerprint=GIT_SHA,
    )
    lifecycle_publication = {
        "generation_id": publication.make_generation_id(binding),
        "binding": binding,
    }

    lifecycle = publication._validate_issue930_kept_paused_writer(
        {"git_sha": GIT_SHA, "generated_at": START.isoformat()},
        {
            "component": "bronze_runner",
            "mode": "backfill",
            "scopes": [scope],
            "entities": sorted(publication.FOTMOB_ISSUE930_WRITER_ENTITIES),
            "competition_limit": 0,
            "season_limit": 0,
            "publication": lifecycle_publication,
        },
    )

    assert lifecycle == {
        "mode": "backfill",
        "attempt": 1,
        "generation_id": lifecycle_publication["generation_id"],
    }


def test_isolated_owner_missing_role_env_never_skips_attestation(tmp_path):
    roots, _path, _report, environment, dag_run = _isolated_runtime_evidence(tmp_path)
    environment.pop(publication.FOTMOB_ISOLATED_STACK_ENV)
    with pytest.raises(Exception, match="runtime identity differs"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            dag_run=dag_run,
        )


def test_daily_contract_derives_exact_competitions_from_immutable_scope_bytes():
    contract = publication.load_fotmob_daily_competition_contract(
        _issue_930_scope_file(),
        scope_sha256=publication.FOTMOB_DAILY_SCOPE_SHA256,
        competition_ids_sha256=(publication.FOTMOB_DAILY_COMPETITION_IDS_SHA256),
    )

    assert contract["scope_count"] == 158
    assert contract["competition_count"] == 21
    assert contract["competition_ids"] == list(publication.FOTMOB_DAILY_COMPETITION_IDS)
    assert contract["competition_ids_sha256"] == (
        "664f972d5d86002131293bcc8da8382f6b7378cd43a8bd37a247c321decf689a"
    )


def test_daily_contract_codec_accepts_spaced_exact_source_season(tmp_path, monkeypatch):
    raw = b"230=2025 Apertura\n"
    scope_file = tmp_path / "scopes.txt"
    scope_file.write_bytes(raw)
    scope_sha256 = hashlib.sha256(raw).hexdigest()
    competition_ids_sha256 = publication._competition_ids_digest((230,))
    monkeypatch.setattr(publication, "FOTMOB_DAILY_SCOPE_SHA256", scope_sha256)
    monkeypatch.setattr(publication, "FOTMOB_DAILY_SCOPE_COUNT", 1)
    monkeypatch.setattr(publication, "FOTMOB_DAILY_COMPETITION_COUNT", 1)
    monkeypatch.setattr(publication, "FOTMOB_DAILY_COMPETITION_IDS", (230,))
    monkeypatch.setattr(
        publication,
        "FOTMOB_DAILY_COMPETITION_IDS_SHA256",
        competition_ids_sha256,
    )

    contract = publication.load_fotmob_daily_competition_contract(
        scope_file,
        scope_sha256=scope_sha256,
        competition_ids_sha256=competition_ids_sha256,
    )

    assert contract["competition_ids"] == [230]


def test_daily_contract_rejects_same_count_identity_substitution(tmp_path):
    raw = _issue_930_scope_file().read_text(encoding="utf-8")
    mutated = tmp_path / "scopes.txt"
    mutated.write_text(raw.replace("42=2010/2011", "41=2010/2011"), encoding="utf-8")

    with pytest.raises(ValueError, match="artifact bytes differ"):
        publication.load_fotmob_daily_competition_contract(
            mutated,
            scope_sha256=publication.FOTMOB_DAILY_SCOPE_SHA256,
            competition_ids_sha256=(publication.FOTMOB_DAILY_COMPETITION_IDS_SHA256),
        )


def test_daily_trigger_conf_is_exact_all_entity_profile():
    assert publication.fotmob_daily_trigger_conf() == {
        "mode": "daily",
        "scope": "",
        "daily_contract": "fotmob-daily-v1",
        "competition_scope_file": publication.FOTMOB_DAILY_SCOPE_FILE,
        "competition_scope_sha256": publication.FOTMOB_DAILY_SCOPE_SHA256,
        "competition_ids_sha256": (publication.FOTMOB_DAILY_COMPETITION_IDS_SHA256),
        "entities": "season,leaderboards,matches,teams,transfers",
        "max_requests": 10_000,
        "max_direct_mib": 512,
        "competition_limit": 0,
        "season_limit": 0,
        "requests_per_minute": 60,
    }


def test_catalog_trigger_conf_has_no_historical_issue930_scope_contract():
    conf = publication.fotmob_catalog_trigger_conf("refresh")

    assert conf["mode"] == "refresh"
    assert conf["catalog_contract"] == "fotmob-catalog-v1"
    assert conf["scope"] == ""
    assert not {
        "daily_contract",
        "competition_scope_file",
        "competition_scope_sha256",
        "competition_ids_sha256",
    } & set(conf)


def test_catalog_trigger_conf_rejects_discover_and_preserves_live_modes():
    with pytest.raises(ValueError, match="automatic catalog mode"):
        publication.fotmob_catalog_trigger_conf("discover")

    for mode in ("daily", "refresh", "backfill"):
        conf = publication.fotmob_catalog_trigger_conf(mode)
        assert conf == {
            "mode": mode,
            "scope": "",
            "catalog_contract": "fotmob-catalog-v1",
            "entities": "season,leaderboards,matches,teams,transfers",
            "max_requests": 10_000,
            "max_direct_mib": 512,
            "max_proxy_mib": 0,
            "competition_limit": 0,
            "season_limit": 0,
            "requests_per_minute": 60,
        }


def _binding(owner: str = "isolated", fingerprint: str = GIT_SHA):
    return publication.make_publication_binding(
        owner=owner,
        data_interval_start=START,
        data_interval_end=END,
        fingerprint=fingerprint,
    )


def _context(binding=None, generation_id=None, **states):
    binding = binding or _binding()
    generation_id = generation_id or publication.make_generation_id(binding)
    dag_run = SimpleNamespace(
        dag_id="dag_master_pipeline",
        run_id="scheduled__2026-07-20T14:00:00+00:00",
        conf={
            "fotmob_publication": {
                "generation_id": generation_id,
                "binding": binding,
            }
        },
        data_interval_start=START,
        data_interval_end=END,
        get_task_instances=lambda: [
            SimpleNamespace(task_id=task_id, state=state)
            for task_id, state in states.items()
        ],
    )
    return {
        "dag_run": dag_run,
        "data_interval_start": START,
        "data_interval_end": END,
        "ti": MagicMock(),
    }


def test_generation_id_binds_exact_interval_runtime_and_owner(monkeypatch):
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    binding = _binding()

    assert publication.make_generation_id(binding) == publication.make_generation_id(
        dict(binding)
    )
    assert publication.make_generation_id(binding) != publication.make_generation_id(
        _binding(owner="shared")
    )
    assert publication.make_generation_id(binding) != publication.make_generation_id(
        _binding(fingerprint=OTHER_SHA)
    )
    shifted = dict(binding)
    shifted["data_interval_start"] = (START + timedelta(days=1)).isoformat(
        timespec="microseconds"
    )
    shifted["data_interval_end"] = (END + timedelta(days=1)).isoformat(
        timespec="microseconds"
    )
    assert publication.make_generation_id(binding) != publication.make_generation_id(
        shifted
    )


def test_child_rejects_stale_runtime_and_wrong_generation(monkeypatch):
    _ceremony_env(monkeypatch)
    binding = _binding()
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, OTHER_SHA)
    with pytest.raises(Exception, match="runtime fingerprint mismatch"):
        publication.publication_from_context(_context(binding=binding))

    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    with pytest.raises(Exception, match="does not match its binding"):
        publication.publication_from_context(
            _context(binding=binding, generation_id=str("1" * 32))
        )


def test_child_rejects_noncanonical_binding_even_with_matching_id(monkeypatch):
    _ceremony_env(monkeypatch)
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    binding = _binding()
    generation_id = publication.make_generation_id(binding)
    binding["source"] = "not-fotmob"

    with pytest.raises(Exception, match="binding is not canonical"):
        publication.publication_from_context(
            _context(binding=binding, generation_id=generation_id)
        )


def test_master_waits_for_writing_and_claims_only_exact_ready(monkeypatch):
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    context = _context()
    binding = _binding()
    generation_id = publication.make_generation_id(binding)
    store = SimpleNamespace(
        get_publication_generation=MagicMock(
            return_value={
                "generation_id": generation_id,
                "binding": binding,
                "phase": "writing",
                "status": "running",
                "active": True,
            }
        ),
        claim_publication_generation=MagicMock(),
    )
    monkeypatch.setattr(publication, "_control_store", lambda: store)
    monkeypatch.setattr(
        publication, "attest_fotmob_shared_runtime", lambda **_kwargs: {}
    )

    assert (
        publication.wait_and_claim_fotmob_publication(
            publication_owner="isolated", **context
        )
        is False
    )
    store.claim_publication_generation.assert_not_called()

    store.get_publication_generation.return_value.update(
        phase="ready", status="succeeded"
    )
    store.claim_publication_generation.return_value = {"phase": "consuming"}
    assert (
        publication.wait_and_claim_fotmob_publication(
            publication_owner="isolated", **context
        )
        is True
    )
    kwargs = store.claim_publication_generation.call_args.kwargs
    assert kwargs["binding"] == binding
    assert kwargs["consumer"] == {
        "dag_id": "dag_master_pipeline",
        "run_id": "scheduled__2026-07-20T14:00:00+00:00",
    }
    assert kwargs["ttl_seconds"] == 14 * 24 * 60 * 60


def test_initializer_acquires_exact_generation_before_return(monkeypatch):
    _ceremony_env(monkeypatch)
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    monkeypatch.setenv(publication.FOTMOB_ISOLATED_STACK_ENV, "1")
    attestation = MagicMock(return_value={"runtime_manifest_sha256": "c" * 64})
    monkeypatch.setattr(publication, "attest_fotmob_isolated_runtime", attestation)
    initialize = MagicMock(return_value={"phase": "writing", "active": True})
    store = SimpleNamespace(initialize_publication_generation=initialize)
    monkeypatch.setattr(publication, "_control_store", lambda: store)
    context = _context()
    context["dag_run"].dag_id = "dag_trigger_fotmob_daily"

    result = publication.initialize_fotmob_publication(
        publication_owner="isolated", **context
    )

    attestation.assert_called_once()
    assert result["generation_id"] == publication.make_generation_id(_binding())
    args, kwargs = initialize.call_args
    assert args == (result["generation_id"],)
    assert kwargs["dag_id"] == "dag_trigger_fotmob_daily"
    assert kwargs["binding"] == _binding()
    assert kwargs["source"] == "fotmob"
    assert kwargs["ttl_seconds"] == 14 * 24 * 60 * 60


def test_shared_initializer_attests_admitted_runtime_before_acquire(monkeypatch):
    _ceremony_env(monkeypatch)
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    attestation = MagicMock(return_value={"runtime_manifest_sha256": "c" * 64})
    monkeypatch.setattr(publication, "attest_fotmob_shared_runtime", attestation)
    initialize = MagicMock(return_value={"phase": "writing", "active": True})
    monkeypatch.setattr(
        publication,
        "_control_store",
        lambda: SimpleNamespace(initialize_publication_generation=initialize),
    )
    context = _context(binding=_binding(owner="shared"))

    result = publication.initialize_fotmob_publication(
        publication_owner="shared", **context
    )

    attestation.assert_called_once()
    assert result["generation_id"] == publication.make_generation_id(
        _binding(owner="shared")
    )
    assert initialize.call_args.kwargs["binding"] == _binding(owner="shared")


def test_writer_preflight_holds_exact_phase_guard(monkeypatch):
    _ceremony_env(monkeypatch)
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    monkeypatch.setenv(publication.FOTMOB_ISOLATED_STACK_ENV, "1")
    events = []
    attestation = MagicMock(
        side_effect=lambda **_kwargs: (
            events.append("attest") or {"runtime_manifest_sha256": "c" * 64}
        )
    )
    monkeypatch.setattr(publication, "attest_fotmob_isolated_runtime", attestation)

    @contextmanager
    def guard(run_id, *, source):
        events.append(("enter", run_id, source))
        try:
            yield {"phase": "writing"}
        finally:
            events.append(("exit", run_id, source))

    monkeypatch.setattr(
        publication,
        "_control_store",
        lambda: SimpleNamespace(guard_publication_writer=guard),
    )
    expected_id = publication.make_generation_id(_binding())

    assert (
        publication.validate_fotmob_writer_fence(**_context())["generation_id"]
        == expected_id
    )
    assert events == [
        "attest",
        ("enter", expected_id, "fotmob"),
        "attest",
        ("exit", expected_id, "fotmob"),
    ]
    assert attestation.call_count == 2
    assert attestation.call_args.kwargs["require_scheduled_owner"] is False
    assert attestation.call_args.kwargs["allow_kept_paused_writer"] is True


def test_shared_writer_attests_bind_bytes_before_and_after_guarded_work(monkeypatch):
    _ceremony_env(monkeypatch)
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    events = []
    attestation = MagicMock(
        side_effect=lambda **_kwargs: (
            events.append("attest") or {"runtime_manifest_sha256": "d" * 64}
        )
    )
    monkeypatch.setattr(publication, "attest_fotmob_shared_runtime", attestation)

    @contextmanager
    def guard(run_id, *, source):
        events.append(("enter", run_id, source))
        try:
            yield {"phase": "writing"}
        finally:
            events.append(("exit", run_id, source))

    monkeypatch.setattr(
        publication,
        "_control_store",
        lambda: SimpleNamespace(guard_publication_writer=guard),
    )
    binding = _binding(owner="shared")

    result = publication.validate_fotmob_writer_fence(**_context(binding=binding))

    assert result["binding"] == binding
    assert events == [
        "attest",
        ("enter", publication.make_generation_id(binding), "fotmob"),
        "attest",
        ("exit", publication.make_generation_id(binding), "fotmob"),
    ]
    assert attestation.call_count == 2
    assert attestation.call_args.kwargs["require_scheduled_owner"] is False


def test_writer_post_attestation_drift_fails_before_guard_release(monkeypatch):
    _ceremony_env(monkeypatch)
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    monkeypatch.setenv(publication.FOTMOB_ISOLATED_STACK_ENV, "1")
    events = []

    def attest(**_kwargs):
        events.append("attest")
        if events.count("attest") == 2:
            raise RuntimeError("post-operation runtime drift")
        return {"runtime_manifest_sha256": "c" * 64}

    @contextmanager
    def guard(_run_id, *, source):
        assert source == "fotmob"
        events.append("guard_enter")
        try:
            yield {"phase": "writing"}
        finally:
            events.append("guard_exit")

    monkeypatch.setattr(publication, "attest_fotmob_isolated_runtime", attest)
    monkeypatch.setattr(
        publication,
        "_control_store",
        lambda: SimpleNamespace(guard_publication_writer=guard),
    )

    with pytest.raises(RuntimeError, match="post-operation runtime drift"):
        with publication.fotmob_publication_writer(_context()):
            events.append("bronze_write")

    assert events == [
        "attest",
        "guard_enter",
        "bronze_write",
        "attest",
        "guard_exit",
    ]


def test_isolated_writer_missing_role_cannot_skip_runtime_attestation(monkeypatch):
    # Without a deployment report the ceremony is disabled, so the writer
    # fence falls back to the plain isolation gate — which must still hold.
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    monkeypatch.delenv(publication.FOTMOB_ISOLATED_STACK_ENV, raising=False)
    store = MagicMock()
    monkeypatch.setattr(publication, "_control_store", store)

    with pytest.raises(Exception, match="requires FOTMOB_ISOLATED_STACK=1"):
        publication.validate_fotmob_writer_fence(**_context())

    store.assert_not_called()


def test_candidate_is_exact_digested_and_seal_renews_full_lease(monkeypatch):
    _ceremony_env(monkeypatch)
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    record = MagicMock(return_value={"phase": "writing"})
    seal = MagicMock(return_value={"phase": "ready"})
    monkeypatch.setattr(
        publication,
        "_control_store",
        lambda: SimpleNamespace(
            record_publication_candidate=record,
            seal_publication_generation=seal,
        ),
    )
    context = _context()
    context["ti"].xcom_pull.return_value = {
        "status": "success",
        "bronze_inputs_changed": ["iceberg.bronze.fotmob_matches"],
    }

    candidate = publication.record_fotmob_bronze_only_candidate(
        validation_task_id="validate_data", **context
    )
    assert candidate["candidate_kind"] == "bronze_only"
    assert len(candidate["digest"]) == 64
    assert record.call_args.args[1] == candidate

    assert publication.seal_fotmob_publication(**context)["phase"] == "ready"
    assert seal.call_args.kwargs["ttl_seconds"] == 14 * 24 * 60 * 60


def test_silver_candidate_path_is_removed():
    # #1590: the legacy FotMob Silver candidate and its DQ switch are gone.
    assert not hasattr(publication, "record_fotmob_silver_candidate")
    assert not hasattr(publication, "SILVER_DQ_BLOCKING")
    assert not hasattr(publication, "_validate_rollback_kept_paused_writer")
    assert "dag_transform_fotmob_silver" not in (
        publication.FOTMOB_EXPECTED_ISOLATED_DAGS
    )


def test_bronze_only_candidate_is_deterministic_from_validated_evidence(monkeypatch):
    _ceremony_env(monkeypatch)
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    record = MagicMock(return_value={"phase": "writing"})
    monkeypatch.setattr(
        publication,
        "_control_store",
        lambda: SimpleNamespace(record_publication_candidate=record),
    )
    validation = {
        "status": "success",
        "run_id": "bronze-no-op",
        "mode": "refresh",
        "rows": {},
        "tables": ["iceberg.bronze.fotmob_competition_profiles"],
        "bronze_inputs_changed": [
            "iceberg.bronze.fotmob_competition_profiles"
        ],
        "selection": {"scope_plan_signature": "fmplan1-" + "a" * 64},
        "transport": {"attempts": 1, "direct_bytes": 1, "proxy_bytes": 0},
        "budget": {"requests": 1, "max_requests": 10_000},
    }
    context = _context()
    context["ti"].xcom_pull.return_value = validation

    first = publication.record_fotmob_bronze_only_candidate(
        validation_task_id="validate_data",
        **context,
    )
    second = publication.record_fotmob_bronze_only_candidate(
        validation_task_id="validate_data",
        **context,
    )

    assert first == second
    assert first["candidate_kind"] == "bronze_only"
    assert first["validated_bronze"] == validation
    assert len(first["digest"]) == 64
    assert [call.args[1] for call in record.call_args_list] == [first, first]
    assert all(call.kwargs["source"] == "fotmob" for call in record.call_args_list)


def test_bronze_candidate_is_recorded_for_any_changed_bronze_input(monkeypatch):
    # #1590: no Silver child exists, so every validated Bronze change seals
    # the bronze-only candidate (the former ``silver_required`` path is gone).
    _ceremony_env(monkeypatch)
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    record = MagicMock(return_value={"phase": "writing"})
    monkeypatch.setattr(
        publication,
        "_control_store",
        lambda: SimpleNamespace(record_publication_candidate=record),
    )
    context = _context()
    context["ti"].xcom_pull.return_value = {
        "status": "success",
        "bronze_inputs_changed": ["iceberg.bronze.fotmob_player_snapshots"],
    }

    result = publication.record_fotmob_bronze_only_candidate(
        validation_task_id="validate_data", **context
    )

    assert result["candidate_kind"] == "bronze_only"
    assert result["validated_bronze"]["bronze_inputs_changed"] == [
        "iceberg.bronze.fotmob_player_snapshots"
    ]
    assert record.call_count == 1
    assert record.call_args.args[1] == result


def test_xref_consumer_preflight_requires_full_active_claim(monkeypatch):
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    context = _context()
    context["dag_run"].conf.update(
        publication_owner="dag_sofascore_pipeline",
        master_run_id="scheduled__2026-07-20T14:00:00+00:00",
    )
    consumer = {
        "dag_id": "dag_sofascore_pipeline",
        "run_id": "scheduled__2026-07-20T14:00:00+00:00",
    }
    store = SimpleNamespace(
        get_publication_generation=MagicMock(
            return_value={
                "binding": _binding(),
                "phase": "consuming",
                "status": "succeeded",
                "active": True,
                "consumer": consumer,
            }
        )
    )
    monkeypatch.setattr(publication, "_control_store", lambda: store)
    runtime_attestation = MagicMock(return_value={"deployment_id": "admitted"})
    monkeypatch.setattr(
        publication, "attest_fotmob_shared_runtime", runtime_attestation
    )

    result = publication.validate_fotmob_consumer_fence(**context)
    assert result["consumer"] == consumer
    assert result["phase"] == "consuming"
    assert result["runtime"] == {"deployment_id": "admitted"}
    assert runtime_attestation.call_args.kwargs["require_scheduled_owner"] is False

    store.get_publication_generation.return_value["consumer"] = {
        "dag_id": "dag_master_pipeline",
        "run_id": consumer["run_id"],
    }
    with pytest.raises(Exception, match="consumer identity mismatch"):
        publication.validate_fotmob_consumer_fence(**context)


def test_raw_manual_xref_has_no_publication_authority(monkeypatch):
    _ceremony_env(monkeypatch)
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    context = _context()
    context["dag_run"].conf = {}
    monkeypatch.setattr(
        publication, "attest_fotmob_shared_runtime", lambda **_kwargs: {}
    )

    with pytest.raises(Exception, match="DagRun conf requires fotmob_publication"):
        publication.validate_fotmob_consumer_fence(**context)


@pytest.mark.parametrize(
    "phase,status", [("failed", "failed"), ("published", "succeeded")]
)
def test_master_rejects_failed_or_already_published_generation(
    monkeypatch, phase, status
):
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    binding = _binding()
    store = SimpleNamespace(
        get_publication_generation=lambda *_args, **_kwargs: {
            "binding": binding,
            "phase": phase,
            "status": status,
            "active": phase != "published",
        }
    )
    monkeypatch.setattr(publication, "_control_store", lambda: store)
    monkeypatch.setattr(
        publication, "attest_fotmob_shared_runtime", lambda **_kwargs: {}
    )

    with pytest.raises(Exception, match="terminal or invalid"):
        publication.wait_and_claim_fotmob_publication(
            publication_owner="isolated", **_context(binding=binding)
        )


def test_lost_child_response_never_releases_failed_writer(monkeypatch):
    """A failed writer task may leave its exact child still writing."""

    _ceremony_env(monkeypatch)

    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    fail = MagicMock(return_value={"phase": "failed", "released": False})
    monkeypatch.setattr(
        publication,
        "_control_store",
        lambda: SimpleNamespace(fail_publication_generation=fail),
    )
    context = _context(
        scrape_fotmob_data="failed",
        seal_fotmob_publication_ready="upstream_failed",
    )

    with pytest.raises(Exception, match="lock retained"):
        publication.fail_unsealed_fotmob_publication(
            success_task_id="seal_fotmob_publication_ready",
            writer_task_ids=["scrape_fotmob_data"],
            **context,
        )
    assert fail.call_args.kwargs["safe_to_release"] is False


def test_master_publishes_and_releases_only_after_sensor_and_report(monkeypatch):
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    complete = MagicMock(return_value={"phase": "published", "released": True})
    store = SimpleNamespace(
        get_publication_generation=lambda *_args, **_kwargs: {
            "binding": _binding(),
            "phase": "consuming",
            "status": "succeeded",
        },
        complete_publication_generation=complete,
    )
    monkeypatch.setattr(publication, "_control_store", lambda: store)
    monkeypatch.setattr(
        publication, "attest_fotmob_shared_runtime", lambda **_kwargs: {}
    )
    context = _context(
        wait_for_fotmob_publication="success",
        generate_pipeline_report="success",
    )

    result = publication.finalize_fotmob_publication_consumer(
        publication_owner="isolated",
        report_task_id="generate_pipeline_report",
        sensor_task_id="wait_for_fotmob_publication",
        **context,
    )
    assert result == {"phase": "published", "released": True}
    assert complete.call_args.kwargs["published"] is True
    assert complete.call_args.kwargs["consumer"] == {
        "dag_id": "dag_master_pipeline",
        "run_id": "scheduled__2026-07-20T14:00:00+00:00",
    }


@pytest.mark.parametrize("phase", ["ready", "consuming"])
def test_sofascore_failure_retains_ready_or_consuming_lock(monkeypatch, phase):
    monkeypatch.setenv(publication.FOTMOB_RUNTIME_FINGERPRINT_ENV, GIT_SHA)
    complete = MagicMock()
    fail = MagicMock()
    store = SimpleNamespace(
        get_publication_generation=lambda *_args, **_kwargs: {
            "binding": _binding(),
            "phase": phase,
            "status": "succeeded",
            "active": True,
        },
        complete_publication_generation=complete,
        fail_publication_generation=fail,
    )
    monkeypatch.setattr(publication, "_control_store", lambda: store)
    monkeypatch.setattr(
        publication, "attest_fotmob_shared_runtime", lambda **_kwargs: {}
    )
    context = _context(
        wait_for_fotmob_publication=("failed" if phase == "ready" else "success"),
        trigger_e4_transforms="failed",
    )

    with pytest.raises(Exception, match="lock retained"):
        publication.finalize_fotmob_publication_consumer(
            publication_owner="isolated",
            report_task_id="trigger_e4_transforms",
            sensor_task_id="wait_for_fotmob_publication",
            release_unclaimed_ready_on_failure=False,
            **context,
        )
    complete.assert_not_called()
    fail.assert_not_called()


def test_consumer_trigger_conf_is_complete_and_uses_exact_sensor_xcom():
    conf = publication.fotmob_consumer_trigger_conf("dag_master_pipeline")

    assert conf["publication_owner"] == "dag_master_pipeline"
    assert conf["master_run_id"] == "{{ run_id }}"
    payload = conf["fotmob_publication"]
    assert "wait_for_fotmob_publication" in payload["generation_id"]
    assert set(payload["binding"]) == set(publication.FOTMOB_PUBLICATION_BINDING_FIELDS)
    assert all(
        "wait_for_fotmob_publication" in value for value in payload["binding"].values()
    )


def test_isolated_owner_initializes_before_deterministic_exact_trigger(
    monkeypatch,
):
    from airflow.operators.python import PythonOperator

    monkeypatch.setenv("FOTMOB_ISOLATED_STACK", "1")
    PythonOperator._instances.clear()
    sys.modules.pop("dag_trigger_fotmob_daily", None)
    sys.modules.pop("dags.dag_trigger_fotmob_daily", None)
    module = importlib.import_module("dag_trigger_fotmob_daily")
    tasks = {task.task_id: task for task in PythonOperator._instances}
    initializer = tasks["initialize_fotmob_publication"]
    trigger = tasks["trigger_fotmob_ingest"]
    finalizer = tasks["finalize_fotmob_publication"]

    assert trigger.upstream_task_ids == {initializer.task_id}
    assert trigger._init_kwargs["trigger_run_id"].startswith("fotmob_ingest__")
    assert trigger._init_kwargs["logical_date"] == "{{ logical_date.isoformat() }}"
    assert trigger._init_kwargs["reset_dag_run"] is False
    assert trigger._init_kwargs["execution_timeout"].total_seconds() == 14 * 3600
    expected_daily = publication.fotmob_daily_trigger_conf()
    assert {
        key: trigger._init_kwargs["conf"][key] for key in expected_daily
    } == expected_daily
    assert "execution_date" not in trigger._init_kwargs
    assert finalizer.upstream_task_ids == {trigger.task_id}
    assert finalizer._init_kwargs["trigger_rule"] == "all_done"
    assert module.dag._dag_kwargs["schedule"] is None


# ---------------------------------------------------------------------------
# Ceremony-free contour: no deployment report configured
# ---------------------------------------------------------------------------


def _ceremony_free_env(monkeypatch):
    monkeypatch.delenv(publication.FOTMOB_DEPLOYMENT_REPORT_PATH_ENV, raising=False)
    monkeypatch.delenv(
        publication.FOTMOB_SHARED_DEPLOYMENT_REPORT_PATH_ENV, raising=False
    )
    monkeypatch.setenv(publication.FOTMOB_ISOLATED_STACK_ENV, "1")


def test_ceremony_free_attestation_keeps_only_the_isolation_gate():
    assert publication.attest_fotmob_isolated_runtime(
        environ={publication.FOTMOB_ISOLATED_STACK_ENV: "1"}
    ) == {"ceremony": "disabled"}

    with pytest.raises(Exception, match="requires FOTMOB_ISOLATED_STACK=1"):
        publication.attest_fotmob_isolated_runtime(environ={})

    # A configured report path keeps the full fail-closed attestation.
    with pytest.raises(Exception, match="unavailable or invalid"):
        publication.attest_fotmob_isolated_runtime(
            environ={
                publication.FOTMOB_ISOLATED_STACK_ENV: "1",
                publication.FOTMOB_DEPLOYMENT_REPORT_PATH_ENV: "/missing.json",
            }
        )


def test_ceremony_free_initializer_mints_deterministic_stub_without_store(
    monkeypatch,
):
    _ceremony_free_env(monkeypatch)
    store = MagicMock()
    monkeypatch.setattr(publication, "_control_store", store)
    context = _context()

    result = publication.initialize_fotmob_publication(
        publication_owner="isolated", **context
    )

    assert result["ceremony"] == "disabled"
    assert result["binding"]["schema"] == (
        publication.FOTMOB_PUBLICATION_DISABLED_SCHEMA
    )
    assert result["binding"]["owner"] == "isolated"
    store.assert_not_called()
    context["ti"].xcom_push.assert_called_once_with(
        key=publication.FOTMOB_PUBLICATION_XCOM_KEY, value=result
    )

    repeat = publication.initialize_fotmob_publication(
        publication_owner="isolated", **context
    )
    assert repeat["generation_id"] == result["generation_id"]

    context["dag_run"].run_id = "scheduled__2026-07-21T14:00:00+00:00"
    assert (
        publication.initialize_fotmob_publication(
            publication_owner="isolated", **context
        )["generation_id"]
        != result["generation_id"]
    )


def test_ceremony_free_writer_fence_passes_missing_conf_and_owner_stub(
    monkeypatch,
):
    _ceremony_free_env(monkeypatch)
    store = MagicMock()
    monkeypatch.setattr(publication, "_control_store", store)
    context = _context()
    context["dag_run"].conf = {}

    assert publication.validate_fotmob_writer_fence(**context) == {
        "ceremony": "disabled"
    }

    stub = publication._ceremony_disabled_publication("isolated", context)
    context["dag_run"].conf = {publication.FOTMOB_PUBLICATION_CONF_KEY: stub}
    assert publication.validate_fotmob_writer_fence(**context) == stub
    store.assert_not_called()


def test_ceremony_free_seal_and_finalize_keep_the_child_verdict(monkeypatch):
    _ceremony_free_env(monkeypatch)
    store = MagicMock()
    monkeypatch.setattr(publication, "_control_store", store)

    sealed = publication.seal_fotmob_publication(**_context())
    assert sealed["ceremony"] == "disabled"

    green = _context(trigger_fotmob_refresh="success")
    assert (
        publication.fail_unsealed_fotmob_publication(
            publication_owner="isolated",
            success_task_id="trigger_fotmob_refresh",
            writer_task_ids=["trigger_fotmob_refresh"],
            **green,
        )["status"]
        == "ready"
    )

    red = _context(trigger_fotmob_refresh="failed")
    with pytest.raises(Exception, match="did not reach ready"):
        publication.fail_unsealed_fotmob_publication(
            publication_owner="isolated",
            success_task_id="trigger_fotmob_refresh",
            writer_task_ids=["trigger_fotmob_refresh"],
            **red,
        )
    store.assert_not_called()


def test_deployed_owner_gate_admits_refresh_and_backfill_scheduled_runs(tmp_path):
    roots, _path, _report, environment, _dag_run = _isolated_runtime_evidence(
        tmp_path
    )

    for dag_id in sorted(publication.FOTMOB_ISOLATED_OWNER_DAG_IDS):
        admitted = publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            dag_run=SimpleNamespace(dag_id=dag_id, run_type="scheduled"),
        )
        assert admitted["deployment_id"] == "f" * 32

    with pytest.raises(Exception, match="exact scheduled DagRun"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            dag_run=SimpleNamespace(dag_id="dag_refresh_fotmob", run_type="manual"),
        )
    with pytest.raises(Exception, match="exact scheduled DagRun"):
        publication.attest_fotmob_isolated_runtime(
            environ=environment,
            hostname="1" * 12,
            roots=roots,
            dag_run=SimpleNamespace(dag_id="dag_ingest_fotmob", run_type="scheduled"),
        )


@pytest.mark.parametrize("run_type", ["manual", "scheduled"])
def test_ceremony_authorizes_child_of_daily_or_manual_player_collector(
    monkeypatch, run_type
):
    binding = _binding()
    generation_id = publication.make_generation_id(binding)
    payload = {"generation_id": generation_id, "binding": binding}

    class Column:
        def __eq__(self, _other):
            return True

        def in_(self, _values):
            return True

        def desc(self):
            return self

    class Model:
        dag_id = run_id = task_id = key = timestamp = Column()

    class XCom(Model):
        @staticmethod
        def deserialize_value(row):
            return row.value

    class DagRun(Model):
        pass

    class TaskInstance(Model):
        pass

    owner_run_id = f"{run_type}__collector-1"
    dag_runs = [
        SimpleNamespace(run_type=run_type, state="running"),
        SimpleNamespace(
            state="running",
            conf={publication.FOTMOB_PUBLICATION_CONF_KEY: payload, "mode": "players"},
        ),
    ]
    results = {
        XCom: [
            SimpleNamespace(
                dag_id="dag_collect_fotmob_players", run_id=owner_run_id, value=payload
            )
        ],
        TaskInstance: [SimpleNamespace(state="success")],
        DagRun: dag_runs,
    }

    class Query:
        def __init__(self, model):
            self.model = model

        def filter(self, *_args):
            return self

        order_by = limit = filter

        def all(self):
            return results[self.model]

        def one_or_none(self):
            return results[self.model].pop(0)

    class Session:
        def query(self, model):
            return Query(model)

        def close(self):
            pass

    models = sys.modules["airflow.models"]
    for name, value in {"DagRun": DagRun, "TaskInstance": TaskInstance, "XCom": XCom}.items():
        monkeypatch.setattr(models, name, value, raising=False)
    settings = ModuleType("airflow.settings")
    settings.Session = Session
    monkeypatch.setitem(sys.modules, "airflow.settings", settings)

    authorized = publication._active_owner_writer_authorization(generation_id, payload)

    assert authorized["owner_run_id"] == owner_run_id
    assert authorized["ingest_run_id"] == f"fotmob_players__{generation_id}"
