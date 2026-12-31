from __future__ import annotations

import dis
import inspect
import json
import logging
import os
import subprocess
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from dags.utils import fbref_pipeline_tasks


@pytest.fixture(autouse=True)
def _select_test_browser_interpreter(monkeypatch):
    monkeypatch.setenv(
        fbref_pipeline_tasks.LEGACY_SCRAPER_PYTHON_ENV,
        sys.executable,
    )


def _freshness_summary(*, stale_kind: str | None = None) -> dict:
    by_kind = {}
    for kind in fbref_pipeline_tasks.FBREF_REQUIRED_CURRENT_PAGE_KINDS:
        stale = int(kind == stale_kind)
        by_kind[kind] = {
            "sla_seconds": (
                fbref_pipeline_tasks.FBREF_CURRENT_SCOPE_FRESHNESS_HOURS[kind]
                * 60
                * 60
            ),
            "total_targets": 1,
            "fresh_targets": 1 - stale,
            "stale_targets": stale,
            "never_fetched_targets": 0,
            "oldest_last_fetched_at": "2026-07-14T00:00:00+00:00",
        }
    return {
        "freshness_by_page_kind": by_kind,
        "current_scope_freshness": {
            "total_targets": len(by_kind),
            "fresh_targets": len(by_kind) - int(stale_kind is not None),
            "stale_targets": int(stale_kind is not None),
            "never_fetched_targets": 0,
            "all_within_sla": stale_kind is None,
        },
    }


def test_default_task_settings_reserve_largest_supported_body_plus_overhead():
    settings = fbref_pipeline_tasks._settings(
        run_type="current",
        request_limit=100,
        byte_limit_mb=50,
        shard_size=25,
    )

    assert settings.request_reservation_bytes == 9 * 1024 * 1024


@pytest.mark.unit
def test_runtime_limits_allow_only_hard_production_canary_and_replay_profiles():
    production = fbref_pipeline_tasks.validate_fbref_runtime_limits(
        run_type="current", request_limit=4096, byte_limit_mb=2048, shard_size=25
    )
    canary = fbref_pipeline_tasks.validate_fbref_runtime_limits(
        run_type="backfill", request_limit=100, byte_limit_mb=50, shard_size=1
    )
    replay = fbref_pipeline_tasks.validate_fbref_runtime_limits(
        run_type="replay", request_limit=0, byte_limit_mb=0, shard_size=25
    )

    assert production["profile"] == "production"
    assert canary["profile"] == "canary"
    assert replay["profile"] == "replay"

    with pytest.raises(ValueError, match="Unsupported FBref live safety profile"):
        fbref_pipeline_tasks.validate_fbref_runtime_limits(
            run_type="current",
            request_limit=4096,
            byte_limit_mb=50,
            shard_size=25,
        )
    with pytest.raises(ValueError, match="between 1 and 25"):
        fbref_pipeline_tasks.validate_fbref_runtime_limits(
            run_type="current",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=26,
        )
    with pytest.raises(ValueError, match="Unknown FBref run_type"):
        fbref_pipeline_tasks.validate_fbref_runtime_limits(
            run_type="adhoc",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
        )


@pytest.mark.unit
def test_persistent_http_switch_is_exact_default_off_and_replay_forced_off(
    monkeypatch,
):
    monkeypatch.delenv("FBREF_PERSISTENT_HTTP_SESSION", raising=False)
    assert fbref_pipeline_tasks._settings(
        run_type="current", request_limit=100, byte_limit_mb=50
    ).persistent_http_session is False

    monkeypatch.setenv("FBREF_PERSISTENT_HTTP_SESSION", "1")
    assert fbref_pipeline_tasks._settings(
        run_type="current", request_limit=100, byte_limit_mb=50
    ).persistent_http_session is True
    assert fbref_pipeline_tasks._settings(
        run_type="replay", request_limit=0, byte_limit_mb=0
    ).persistent_http_session is False

    for invalid in ("true", " 1 ", "yes", "2"):
        monkeypatch.setenv("FBREF_PERSISTENT_HTTP_SESSION", invalid)
        with pytest.raises(ValueError, match="exactly 0 or 1"):
            fbref_pipeline_tasks._settings(
                run_type="current", request_limit=100, byte_limit_mb=50
            )


@pytest.mark.unit
def test_production_safety_circuit_has_worst_case_request_headroom():
    worst_case = 80 * 25 * 2 + 4 * 20

    assert worst_case == 4080
    assert worst_case < fbref_pipeline_tasks.FBREF_PRODUCTION_REQUEST_LIMIT
    assert fbref_pipeline_tasks.FBREF_PRODUCTION_REQUEST_LIMIT == 4096
    assert fbref_pipeline_tasks.FBREF_PRODUCTION_BYTE_LIMIT_MB == 2048
    assert (
        fbref_pipeline_tasks.FBREF_CANARY_REQUEST_LIMIT,
        fbref_pipeline_tasks.FBREF_CANARY_BYTE_LIMIT_MB,
    ) == (100, 50)


@pytest.mark.unit
def test_live_wave_limits_allow_exactly_eighty_batches(monkeypatch):
    assert fbref_pipeline_tasks.FBREF_MAX_LIVE_BATCHES == 80
    assert fbref_pipeline_tasks.LIVE_WAVES_TIMEOUT_SECONDS == 6 * 60 * 60
    assert fbref_pipeline_tasks.FBREF_SCRAPER_POOL == "fbref_scraper_pool"
    assert fbref_pipeline_tasks.FBREF_MAX_LIVE_BATCHES * 25 == 2_000
    spawn = MagicMock()
    interpreter = MagicMock(return_value=sys.executable)
    monkeypatch.setattr(fbref_pipeline_tasks.subprocess, "Popen", spawn)
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_legacy_scraper_python", interpreter
    )

    for invalid in (False, True, 0, 81, 1.5, "1.5"):
        with pytest.raises(
            ValueError,
            match=r"max_batches must be (?:an integer|between 1 and 80)",
        ):
            fbref_pipeline_tasks.run_fbref_live_waves(
                airflow_run_id="manual__invalid_batches",
                dag_id="dag_ingest_fbref",
                worker_id="current-live",
                page_kinds=["match"],
                run_type="current",
                request_limit=4096,
                byte_limit_mb=2048,
                shard_size=25,
                max_batches=invalid,
            )
    interpreter.assert_not_called()
    spawn.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize("max_batches", [1, 80, "1", "80"])
def test_live_wave_wrapper_accepts_int_and_templated_int_string(
    monkeypatch, max_batches
):
    captured = {}

    class Process:
        pid = 1234
        returncode = 0

        def communicate(self, *, timeout=None):
            return (
                'FBREF_LIVE_WAVES_RESULT:{"batches": 1, "frontier_closed": true}\n',
                "",
            )

    def popen(command, **_kwargs):
        captured["command"] = command
        return Process()

    monkeypatch.setattr(fbref_pipeline_tasks.subprocess, "Popen", popen)
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_process_group_exists",
        lambda _process_group_id: False,
    )

    fbref_pipeline_tasks.run_fbref_live_waves(
        airflow_run_id="manual__valid_batches",
        dag_id="dag_ingest_fbref",
        worker_id="current-live",
        page_kinds=["match"],
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
        max_batches=max_batches,
    )

    assert captured["command"][
        captured["command"].index("--max-batches") + 1
    ] == str(int(max_batches))
    # The deadline always travels with the cap, so a run cannot be bounded by
    # batch count alone by accident.
    assert "--deadline-seconds" in captured["command"]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("deadline_seconds", "expected"),
    [(0, "0.0"), (19800, "19800.0"), ("19800", "19800.0")],
)
def test_live_wave_wrapper_forwards_the_templated_wave_deadline(
    monkeypatch, deadline_seconds, expected
):
    captured = {}

    class Process:
        pid = 1234
        returncode = 0

        def communicate(self, *, timeout=None):
            return (
                'FBREF_LIVE_WAVES_RESULT:{"batches": 1, "frontier_closed": true}\n',
                "",
            )

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda command, **_kwargs: captured.update(command=command) or Process(),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_process_group_exists",
        lambda _process_group_id: False,
    )

    fbref_pipeline_tasks.run_fbref_live_waves(
        airflow_run_id="manual__deadline",
        dag_id="dag_ingest_fbref",
        worker_id="current-live",
        page_kinds=["match"],
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
        max_batches=14,
        deadline_seconds=deadline_seconds,
    )

    assert captured["command"][
        captured["command"].index("--deadline-seconds") + 1
    ] == expected


@pytest.mark.unit
def test_canary_publication_path_is_non_publishing():
    assert (
        fbref_pipeline_tasks.choose_fbref_publication_path(
            request_limit=100, byte_limit_mb=50
        )
        == "validate_canary_run"
    )
    assert (
        fbref_pipeline_tasks.choose_fbref_publication_path(
            request_limit=4096, byte_limit_mb=2048
        )
        == "validate_current_scope_freshness"
    )


@pytest.mark.unit
def test_bootstrap_mode_is_manual_exact_and_non_publishing():
    scheduled = fbref_pipeline_tasks.validate_fbref_current_execution_mode(
        bootstrap_only=False,
        dag_run_type="scheduled",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
    )
    bootstrap = fbref_pipeline_tasks.validate_fbref_current_execution_mode(
        bootstrap_only=True,
        dag_run_type="manual",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
    )
    canary = fbref_pipeline_tasks.validate_fbref_current_execution_mode(
        bootstrap_only=False,
        dag_run_type="manual",
        request_limit=100,
        byte_limit_mb=50,
        shard_size=7,
    )

    assert scheduled["execution_mode"] == "publishing"
    assert scheduled["publication_eligible"] is True
    assert bootstrap["execution_mode"] == "bootstrap_only"
    assert bootstrap["publication_eligible"] is False
    assert canary["execution_mode"] == "canary_nonpublishing"

    invalid = (
        {
            "bootstrap_only": True,
            "dag_run_type": "scheduled",
            "request_limit": 4096,
            "byte_limit_mb": 2048,
            "shard_size": 25,
        },
        {
            "bootstrap_only": True,
            "dag_run_type": "manual",
            "request_limit": 100,
            "byte_limit_mb": 50,
            "shard_size": 25,
        },
        {
            "bootstrap_only": True,
            "dag_run_type": "manual",
            "request_limit": 4096,
            "byte_limit_mb": 2048,
            "shard_size": 24,
        },
    )
    for kwargs in invalid:
        with pytest.raises(ValueError, match="bootstrap_only"):
            fbref_pipeline_tasks.validate_fbref_current_execution_mode(
                **kwargs
            )
    with pytest.raises(ValueError, match="must be a boolean"):
        fbref_pipeline_tasks.validate_fbref_current_execution_mode(
            bootstrap_only="sometimes",
            dag_run_type="manual",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
        )


@pytest.mark.unit
def test_readiness_rejects_scheduled_bootstrap_before_dependency_checks(
    monkeypatch,
):
    import utils.alerts as alerts

    alert_check = MagicMock()
    monkeypatch.setattr(alerts, "validate_alert_environment", alert_check)

    with pytest.raises(ValueError, match="requires a manual DagRun"):
        fbref_pipeline_tasks.validate_fbref_production_readiness(
            run_type="current",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
            bootstrap_only=True,
            dag_run_type="scheduled",
        )

    alert_check.assert_not_called()


@pytest.mark.unit
def test_initialize_bootstrap_records_control_execution_evidence(monkeypatch):
    pipeline = MagicMock()
    pipeline.initialize_run.return_value = (
        "11111111-1111-4111-8111-111111111111"
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    fbref_pipeline_tasks.initialize_fbref_run(
        airflow_run_id="manual__bootstrap",
        dag_id="dag_ingest_fbref",
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
        bootstrap_only=True,
        dag_run_type="manual",
    )

    evidence = pipeline.initialize_run.call_args.kwargs[
        "execution_metadata"
    ]
    assert evidence["execution_mode"] == "bootstrap_only"
    assert evidence["bootstrap_only"] is True
    assert evidence["publication_eligible"] is False
    assert evidence["runtime_profile"] == "production"
    assert "shard_size" not in evidence


@pytest.mark.unit
def test_initialize_current_requires_profile_from_execution_decision(monkeypatch):
    pipeline = MagicMock()
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "validate_fbref_current_execution_mode",
        MagicMock(
            return_value={
                "bootstrap_only": True,
                "dag_run_type": "manual",
                "execution_mode": "bootstrap_only",
                "publication_eligible": False,
            }
        ),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    with pytest.raises(KeyError, match="profile"):
        fbref_pipeline_tasks.initialize_fbref_run(
            airflow_run_id="manual__bootstrap",
            dag_id="dag_ingest_fbref",
            run_type="current",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
            bootstrap_only=True,
            dag_run_type="manual",
        )

    pipeline.initialize_run.assert_not_called()


@pytest.mark.unit
def test_bootstrap_validation_proves_succeeded_non_publishing_control_run(
    monkeypatch,
):
    validate = MagicMock(return_value={"requests_used": 12, "bytes_used": 34})
    monkeypatch.setattr(fbref_pipeline_tasks, "validate_fbref_run", validate)
    control = MagicMock()
    metadata = {
        "execution_mode": "bootstrap_only",
        "bootstrap_only": True,
        "publication_eligible": False,
        "dag_run_type": "manual",
        "runtime_profile": "production",
        "shard_size": 25,
    }
    control.get_run.side_effect = [
        {
            "status": "running",
            "run_type": "current",
            "request_limit": 4096,
            "byte_limit": 2048 * 1024 * 1024,
            "metadata": metadata,
        },
        {
            "status": "succeeded",
            "run_type": "current",
            "request_limit": 4096,
            "byte_limit": 2048 * 1024 * 1024,
            "metadata": metadata,
        },
    ]
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    evidence = fbref_pipeline_tasks.validate_fbref_bootstrap_run(
        airflow_run_id="manual__bootstrap",
        dag_id="dag_ingest_fbref",
        bootstrap_only=True,
        dag_run_type="manual",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
    )

    assert evidence["control_status"] == "succeeded"
    assert evidence["publication_eligible"] is False
    assert evidence["runtime_profile"] == "production"
    validate.assert_called_once_with(
        airflow_run_id="manual__bootstrap",
        dag_id="dag_ingest_fbref",
        publication_eligible=False,
    )


@pytest.mark.unit
def test_bootstrap_validation_checks_control_mode_before_finishing(monkeypatch):
    validate = MagicMock()
    monkeypatch.setattr(fbref_pipeline_tasks, "validate_fbref_run", validate)
    control = MagicMock()
    control.get_run.return_value = {
        "status": "running",
        "run_type": "current",
        "request_limit": 4096,
        "byte_limit": 2048 * 1024 * 1024,
        "metadata": {
            "execution_mode": "publishing",
            "bootstrap_only": False,
            "publication_eligible": True,
            "dag_run_type": "manual",
            "runtime_profile": "production",
            "shard_size": 25,
        },
    }
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    with pytest.raises(RuntimeError, match="non-publishing running run"):
        fbref_pipeline_tasks.validate_fbref_bootstrap_run(
            airflow_run_id="manual__bootstrap",
            dag_id="dag_ingest_fbref",
            bootstrap_only=True,
            dag_run_type="manual",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
        )

    validate.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("run_field", "bad_value"),
    [
        ("run_type", "backfill"),
        ("request_limit", 199),
        ("byte_limit", 99 * 1024 * 1024),
        ("shard_size", 24),
    ],
)
def test_bootstrap_validation_proves_persisted_exact_profile_before_finish(
    monkeypatch, run_field, bad_value
):
    validate = MagicMock()
    monkeypatch.setattr(fbref_pipeline_tasks, "validate_fbref_run", validate)
    metadata = {
        "execution_mode": "bootstrap_only",
        "bootstrap_only": True,
        "publication_eligible": False,
        "dag_run_type": "manual",
        "runtime_profile": "production",
        "shard_size": 25,
    }
    control_run = {
        "status": "running",
        "run_type": "current",
        "request_limit": 4096,
        "byte_limit": 2048 * 1024 * 1024,
        "metadata": metadata,
    }
    if run_field == "shard_size":
        metadata[run_field] = bad_value
    else:
        control_run[run_field] = bad_value
    control = MagicMock()
    control.get_run.return_value = control_run
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    with pytest.raises(RuntimeError, match="non-publishing running run"):
        fbref_pipeline_tasks.validate_fbref_bootstrap_run(
            airflow_run_id="manual__bootstrap",
            dag_id="dag_ingest_fbref",
            bootstrap_only=True,
            dag_run_type="manual",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
        )

    validate.assert_not_called()


@pytest.mark.unit
def test_bootstrap_control_evidence_physically_blocks_publication(monkeypatch):
    control = MagicMock()
    control.get_run.return_value = {
        "status": "succeeded",
        "metadata": {
            "execution_mode": "bootstrap_only",
            "bootstrap_only": True,
            "publication_eligible": False,
        },
    }
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    with pytest.raises(RuntimeError, match="explicitly non-publishing"):
        fbref_pipeline_tasks.export_fbref_publication_scope(
            airflow_run_id="manual__bootstrap",
            dag_id="dag_ingest_fbref",
        )

    control.guard_publication_lock.assert_not_called()

@pytest.mark.unit
def test_production_readiness_combines_alert_env_and_runtime_limits(monkeypatch):
    monkeypatch.setenv("ALERT_ENV", "prod")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "123")
    monkeypatch.setenv("FBREF_RAW_STORE_URI", "s3://football/raw/fbref")
    monkeypatch.setenv(
        "FBREF_PROXY_CONTROL_URL", "http://fbref_proxy_filter:8899"
    )
    monkeypatch.setenv("FBREF_PROXY_CONTROL_TOKEN", "t" * 32)
    proxy_check = MagicMock(return_value={
        "configured": 1000,
        "minimum_configured": 4,
        "probe": "authenticated_control_only_zero_paid_bytes",
    })
    browser_check = MagicMock(return_value={
        "status": "passed",
        "camoufox_browser": "152.0.4-beta.26",
    })
    monkeypatch.setattr(
        "scrapers.fbref.readiness.validate_camoufox_runtime", browser_check
    )
    monkeypatch.setattr(
        "scrapers.fbref.readiness.validate_fbref_proxy_meter", proxy_check
    )
    control = MagicMock()
    control.validate_migrations.return_value = {
        "status": "passed",
        "versions": [1],
        "checksum_verified": True,
        "read_only": True,
    }
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )
    raw_store = object()
    raw_from_uri = MagicMock(return_value=raw_store)
    raw_health = MagicMock(return_value={"status": "passed"})
    iceberg_writer = SimpleNamespace(
        check_readiness=MagicMock(return_value={"status": "passed"})
    )
    trino_factory = MagicMock(
        side_effect=AssertionError("Trino must not be probed during readiness")
    )
    monkeypatch.setattr(
        "scrapers.fbref.raw_store.RawPageStore.from_uri", raw_from_uri
    )
    monkeypatch.setattr(
        "scrapers.fbref.readiness.check_raw_store_roundtrip", raw_health
    )
    monkeypatch.setattr(
        "scrapers.base.trino_manager.TrinoTableManager", trino_factory
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_pyiceberg_bronze_writer",
        MagicMock(return_value=iceberg_writer),
    )

    result = fbref_pipeline_tasks.validate_fbref_production_readiness(
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
    )

    assert result["status"] == "ready"
    assert result["alert_env"] == "prod"
    assert result["alert_delivery"] == "telegram"
    assert result["profile"] == "production"
    assert result["configured"] == 1000
    assert result["dependencies"]["control_migrations"]["read_only"] is True
    assert result["dependencies"]["raw_store"] == {"status": "passed"}
    assert result["dependencies"]["iceberg"] == {"status": "passed"}
    assert result["dependencies"]["trino"] == {"status": "passed"}
    assert result["dependencies"]["camoufox"] == {
        "status": "passed",
        "camoufox_browser": "152.0.4-beta.26",
    }
    control.validate_migrations.assert_called_once_with()
    raw_from_uri.assert_called_once_with("s3://football/raw/fbref")
    raw_health.assert_called_once_with(raw_store)
    iceberg_writer.check_readiness.assert_called_once_with()
    trino_factory.assert_not_called()
    browser_check.assert_called_once_with()
    proxy_check.assert_called_once_with(
        "http://fbref_proxy_filter:8899",
        control_token="t" * 32,
            required_bytes=2048 * fbref_pipeline_tasks.MIB,
        minimum_configured_exits=4,
    )

    replay = fbref_pipeline_tasks.validate_fbref_production_readiness(
        run_type="replay",
        request_limit=0,
        byte_limit_mb=0,
        shard_size=25,
    )

    assert replay["dependencies"]["camoufox"] == {
        "status": "not_required"
    }
    assert replay["dependencies"]["proxy_meter"] == {
        "status": "not_required"
    }
    browser_check.assert_called_once_with()
    proxy_check.assert_called_once()

    browser_check.side_effect = RuntimeError("broken browser")
    with pytest.raises(RuntimeError, match="broken browser"):
        fbref_pipeline_tasks.validate_fbref_production_readiness(
            run_type="current",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
        )
    # A broken local browser must stop the run before the paid proxy is probed.
    proxy_check.assert_called_once()


@pytest.mark.unit
def test_raw_baseline_is_persistent_idempotent_and_never_overwritten(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("FBREF_FULL_BUCKET_RAW_AUDIT", "1")
    monkeypatch.setenv(
        fbref_pipeline_tasks.FBREF_ACCEPTANCE_OUTPUT_ROOT_ENV,
        str(tmp_path / "acceptance"),
    )
    from scrapers.fbref.raw_store import RawPageStore

    raw_store = RawPageStore.from_uri((tmp_path / "raw").as_uri())
    raw_store._write_bytes("immutable/one.bin", b"one")
    monkeypatch.setattr(
        "scrapers.fbref.raw_store.RawPageStore.from_env",
        MagicMock(return_value=raw_store),
    )
    control = MagicMock()
    control.record_raw_baseline.side_effect = [
        {"idempotent": False},
        {"idempotent": True},
        {"idempotent": True},
    ]
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    kwargs = {
        "airflow_run_id": "scheduled__2026-07-15T06:00:00+00:00",
        "dag_id": "dag_ingest_fbref",
    }
    first = fbref_pipeline_tasks.capture_fbref_raw_baseline(**kwargs)
    second = fbref_pipeline_tasks.capture_fbref_raw_baseline(**kwargs)

    assert first["idempotent"] is False
    assert second["idempotent"] is True
    assert first["baseline_sha256"] == second["baseline_sha256"]
    baseline_path = (
        tmp_path
        / "acceptance"
        / first["control_run_id"]
        / fbref_pipeline_tasks.FBREF_RAW_BASELINE_FILENAME
    )
    assert json.loads(baseline_path.read_text())["object_count"] == 1
    assert baseline_path.with_name(
        f"{baseline_path.name}.sqlite3"
    ).is_file()

    # A retry after source progress returns the original anchored evidence;
    # it must not recapture the now-mutated raw store.
    raw_store._write_bytes("immutable/two.bin", b"two")
    retried = fbref_pipeline_tasks.capture_fbref_raw_baseline(**kwargs)
    assert retried["fingerprint_sha256"] == first["fingerprint_sha256"]
    assert retried["object_count"] == 1
    assert retried["idempotent"] is True
    assert control.record_raw_baseline.call_count == 3


@pytest.mark.unit
@pytest.mark.parametrize("run_type", ["current", "replay"])
def test_airflow_raw_audit_is_a_persisted_publication_gate(
    monkeypatch, tmp_path, run_type
):
    monkeypatch.setenv("FBREF_FULL_BUCKET_RAW_AUDIT", "1")
    monkeypatch.setenv(
        fbref_pipeline_tasks.FBREF_ACCEPTANCE_OUTPUT_ROOT_ENV,
        str(tmp_path / "acceptance"),
    )
    airflow_run_id = "manual__raw-audit"
    dag_id = (
        "dag_replay_fbref" if run_type == "replay" else "dag_ingest_fbref"
    )
    processing_run_id = fbref_pipeline_tasks._control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    baseline_path = fbref_pipeline_tasks._fbref_raw_baseline_path(
        processing_run_id
    )
    baseline_path.parent.mkdir(parents=True)
    from scrapers.fbref.raw_audit import (
        capture_and_write_raw_inventory,
        raw_baseline_anchor,
        successful_attempt_snapshot,
    )
    from scrapers.fbref.raw_store import RawPageStore

    baseline_store = RawPageStore.from_uri(
        (tmp_path / "baseline-raw").as_uri()
    )
    _, baseline, _ = capture_and_write_raw_inventory(
        baseline_store, baseline_path
    )
    source_run_id = "11111111-1111-4111-8111-111111111111"
    audited_run_id = source_run_id if run_type == "replay" else processing_run_id
    attempts = [
        {
            "attempt_id": str(uuid.uuid4()),
            "logical_refresh_id": str(uuid.uuid4()),
        }
    ]
    attempt_snapshot = successful_attempt_snapshot(attempts)
    load = MagicMock(return_value=attempts)
    monkeypatch.setattr(
        "scrapers.fbref.raw_audit.load_successful_run_attempts", load
    )
    audit = MagicMock(
        return_value={
            "control_run_id": audited_run_id,
            "status": "passed",
            "successful_attempt_count": 1,
            "audited_attempt_count": 1,
            "failures": [],
            "metadata": {
                "processing_control_run_id": processing_run_id,
                "raw_attempt_snapshot_sha256": attempt_snapshot[
                    "successful_attempt_ids_sha256"
                ],
            },
        }
    )
    monkeypatch.setattr("scrapers.fbref.raw_audit.audit_raw_fetches", audit)
    raw_store = object()
    monkeypatch.setattr(
        "scrapers.fbref.raw_store.RawPageStore.from_env",
        MagicMock(return_value=raw_store),
    )
    control = MagicMock()
    control.get_raw_baseline.return_value = raw_baseline_anchor(
        baseline.summary, baseline.baseline_sha256
    )
    installed_raw_audit = None

    def get_raw_audit(_run_id):
        return installed_raw_audit

    def record_raw_audit(_run_id, evidence):
        nonlocal installed_raw_audit
        installed_raw_audit = dict(evidence)
        return {**installed_raw_audit, "idempotent": False}

    control.get_raw_audit.side_effect = get_raw_audit
    control.seal_raw_fetch_attempts.return_value = attempt_snapshot
    control.record_raw_audit.side_effect = record_raw_audit
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    summary = fbref_pipeline_tasks.audit_fbref_raw_integrity(
        airflow_run_id=airflow_run_id,
        dag_id=dag_id,
        run_type=run_type,
        source_control_run_id=(
            source_run_id if run_type == "replay" else None
        ),
    )

    load.assert_called_once_with(control, audited_run_id)
    assert audit.call_args.args == (raw_store, attempts)
    assert audit.call_args.kwargs["baseline_inventory"].summary == (
        baseline.summary
    )
    assert audit.call_args.kwargs["require_baseline"] is True
    assert audit.call_args.kwargs["require_nonempty"] is True
    assert audit.call_args.kwargs["require_zero_delta"] is (
        run_type == "replay"
    )
    assert summary["status"] == "passed"
    assert summary["zero_delta_required"] is (run_type == "replay")
    assert summary["processing_control_run_id"] == processing_run_id
    assert summary["artifact_sha256"]
    assert summary["artifact"].startswith(str(tmp_path / "acceptance"))
    assert summary["attempt_snapshot_sha256"] == (
        attempt_snapshot["successful_attempt_ids_sha256"]
    )
    assert summary["control_anchored"] is True
    assert summary["idempotent"] is False
    assert control.seal_raw_fetch_attempts.call_count == 2
    assert control.record_raw_audit.call_count == 1
    anchored_run_id, anchored = control.record_raw_audit.call_args.args
    assert anchored_run_id == processing_run_id
    assert anchored["audited_control_run_id"] == audited_run_id
    assert anchored["artifact_sha256"] == summary["artifact_sha256"]

    # Simulate a worker crash after the database anchor committed but before
    # Airflow recorded task success. The retry verifies and reuses that exact
    # artifact instead of generating a timestamp-dependent conflicting one.
    retried = fbref_pipeline_tasks.audit_fbref_raw_integrity(
        airflow_run_id=airflow_run_id,
        dag_id=dag_id,
        run_type=run_type,
        source_control_run_id=(
            source_run_id if run_type == "replay" else None
        ),
    )

    assert retried["idempotent"] is True
    assert retried["artifact_sha256"] == summary["artifact_sha256"]
    assert audit.call_count == 1
    assert load.call_count == 1
    assert control.record_raw_audit.call_count == 1
    assert control.seal_raw_fetch_attempts.call_count == 3


@pytest.mark.unit
def test_airflow_raw_audit_rejects_a_replaced_baseline_file(
    monkeypatch, tmp_path
):
    monkeypatch.setenv(
        fbref_pipeline_tasks.FBREF_ACCEPTANCE_OUTPUT_ROOT_ENV,
        str(tmp_path / "acceptance"),
    )
    airflow_run_id = "manual__replaced-baseline"
    dag_id = "dag_ingest_fbref"
    run_id = fbref_pipeline_tasks._control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    path = fbref_pipeline_tasks._fbref_raw_baseline_path(run_id)
    path.parent.mkdir(parents=True)
    from scrapers.fbref.raw_audit import (
        DiskBackedRawInventory,
        capture_and_write_raw_inventory,
        raw_baseline_anchor,
    )
    from scrapers.fbref.raw_store import RawPageStore

    baseline_store = RawPageStore.from_uri(
        (tmp_path / "baseline-raw").as_uri()
    )
    _, installed, _ = capture_and_write_raw_inventory(baseline_store, path)
    anchor = raw_baseline_anchor(
        installed.summary, installed.baseline_sha256
    )
    replaced = DiskBackedRawInventory(
        summary={**installed.summary, "fingerprint_sha256": "c" * 64},
        baseline_sha256="d" * 64,
        index_path=installed.index_path,
    )
    control = MagicMock()
    control.get_raw_baseline.return_value = anchor
    control.get_raw_audit.return_value = None
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )
    monkeypatch.setattr(
        "scrapers.fbref.raw_audit.open_disk_backed_inventory",
        MagicMock(return_value=replaced),
    )

    with pytest.raises(RuntimeError, match="control-plane anchor"):
        fbref_pipeline_tasks.audit_fbref_raw_integrity(
            airflow_run_id=airflow_run_id,
            dag_id=dag_id,
            run_type="current",
        )

    control.seal_raw_fetch_attempts.assert_not_called()


@pytest.mark.unit
def test_publication_lock_task_uses_exact_control_generation(monkeypatch):
    control = MagicMock()
    control.acquire_publication_lock.return_value = {
        "acquired": True,
        "idempotent": False,
    }
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    result = fbref_pipeline_tasks.acquire_fbref_publication_lock(
        airflow_run_id="scheduled__2026-07-14T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
    )

    owner = control.acquire_publication_lock.call_args.args[0]
    assert str(uuid.UUID(owner)) == owner
    assert control.acquire_publication_lock.call_args.kwargs == {
        "dag_id": "dag_ingest_fbref",
        "ttl_seconds": (
            fbref_pipeline_tasks.FBREF_PUBLICATION_LOCK_TTL_SECONDS
        ),
    }
    assert result["acquired"] is True

    control.release_publication_lock.return_value = {
        "released": True,
        "idempotent": False,
    }
    released = fbref_pipeline_tasks.release_fbref_publication_lock(
        control_run_id=owner
    )
    control.release_publication_lock.assert_called_once_with(owner)
    assert released["released"] is True


@pytest.mark.unit
def test_publication_lock_finalizer_releases_after_publication_export(
    monkeypatch,
):
    release = MagicMock(return_value={"released": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    success_run = SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(
                task_id="acquire_publication_lock", state="success"
            ),
            SimpleNamespace(
                task_id="export_publication_scope", state="success"
            ),
        ]
    )
    result = fbref_pipeline_tasks.finalize_fbref_publication_lock(
        airflow_run_id="manual__backfill",
        dag_id="dag_backfill_fbref",
        dag_run=success_run,
    )
    assert result == {
        "released": True,
        "status": "released_after_publication_export",
    }
    release.assert_called_once()


@pytest.mark.unit
def test_publication_lock_finalizer_releases_and_fails_after_export_failure(
    monkeypatch,
):
    release = MagicMock(return_value={"released": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    failed_run = SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(
                task_id="acquire_publication_lock", state="success"
            ),
            SimpleNamespace(task_id="validate_canary_run", state="skipped"),
            SimpleNamespace(
                task_id="release_canary_publication_lock", state="skipped"
            ),
            SimpleNamespace(
                task_id="export_publication_scope", state="failed"
            ),
        ]
    )
    from airflow.exceptions import AirflowException

    with pytest.raises(
        AirflowException,
        match="export failed; lock released",
    ):
        fbref_pipeline_tasks.finalize_fbref_publication_lock(
            airflow_run_id="manual__backfill",
            dag_id="dag_backfill_fbref",
            dag_run=failed_run,
        )
    release.assert_called_once()


@pytest.mark.unit
def test_publication_finalizer_releases_on_successful_export(
    monkeypatch,
):
    release = MagicMock(return_value={"released": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    run = SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(
                task_id="acquire_publication_lock", state="success"
            ),
            SimpleNamespace(
                task_id="export_publication_scope", state="success"
            ),
        ]
    )
    result = fbref_pipeline_tasks.finalize_fbref_publication_lock(
        airflow_run_id="scheduled__2026-09-23T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
        dag_run=run,
        task=SimpleNamespace(
            upstream_task_ids={
                "export_publication_scope",
                "release_canary_publication_lock",
            }
        ),
    )
    assert result["status"] == "released_after_publication_export"
    release.assert_called_once()


@pytest.mark.unit
@pytest.mark.parametrize("export_state", ["upstream_failed", "skipped"])
def test_publication_lock_finalizer_releases_when_export_never_started(
    monkeypatch, export_state,
):
    from airflow.exceptions import AirflowException

    release = MagicMock(return_value={"released": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    never_started = SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(
                task_id="acquire_publication_lock", state="success"
            ),
            SimpleNamespace(task_id="validate_run", state="failed"),
            SimpleNamespace(
                task_id="export_publication_scope",
                state=export_state,
            ),
        ]
    )
    with pytest.raises(
        AirflowException,
        match="released because publication never started",
    ):
        fbref_pipeline_tasks.finalize_fbref_publication_lock(
            airflow_run_id="manual__backfill",
            dag_id="dag_backfill_fbref",
            dag_run=never_started,
        )
    release.assert_called_once()


@pytest.mark.unit
def test_publication_lock_finalizer_allows_dry_run(monkeypatch):
    release = MagicMock(return_value={"released": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    dry_run = SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(
                task_id="acquire_publication_lock", state="skipped"
            ),
            SimpleNamespace(task_id="plan_backfill", state="success"),
        ]
    )
    assert fbref_pipeline_tasks.finalize_fbref_publication_lock(
        airflow_run_id="manual__dry-run",
        dag_id="dag_backfill_fbref",
        dag_run=dry_run,
    ) == {
        "released": False,
        "dry_run": True,
        "status": "not_acquired",
    }
    release.assert_not_called()


@pytest.mark.unit
def test_publication_lock_finalizer_preserves_successful_canary(monkeypatch):
    release = MagicMock(return_value={"released": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    canary_run = SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(
                task_id="acquire_publication_lock", state="success"
            ),
            SimpleNamespace(task_id="validate_canary_run", state="success"),
            SimpleNamespace(
                task_id="release_canary_publication_lock", state="success"
            ),
        ]
    )
    assert fbref_pipeline_tasks.finalize_fbref_publication_lock(
        airflow_run_id="manual__canary",
        dag_id="dag_ingest_fbref",
        dag_run=canary_run,
    ) == {
        "released": True,
        "canary": True,
        "status": "released_by_canary_path",
    }
    release.assert_not_called()


@pytest.mark.unit
def test_publication_lock_finalizer_cleans_up_failed_canary(monkeypatch):
    from airflow.exceptions import AirflowException

    release = MagicMock(return_value={"released": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    canary_run = SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(
                task_id="acquire_publication_lock", state="success"
            ),
            SimpleNamespace(task_id="validate_canary_run", state="failed"),
            SimpleNamespace(
                task_id="release_canary_publication_lock",
                state="upstream_failed",
            ),
        ]
    )

    with pytest.raises(AirflowException, match="source verdict is red"):
        fbref_pipeline_tasks.finalize_fbref_publication_lock(
            airflow_run_id="manual__failed_canary",
            dag_id="dag_ingest_fbref",
            dag_run=canary_run,
        )
    release.assert_called_once_with(
        airflow_run_id="manual__failed_canary",
        dag_id="dag_ingest_fbref",
    )


@pytest.mark.unit
def test_publication_lock_finalizer_keeps_failed_canary_release_red(monkeypatch):
    from airflow.exceptions import AirflowException

    release = MagicMock(return_value={"released": True, "idempotent": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    canary_run = SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(
                task_id="acquire_publication_lock", state="success"
            ),
            SimpleNamespace(task_id="validate_canary_run", state="success"),
            SimpleNamespace(
                task_id="release_canary_publication_lock", state="failed"
            ),
        ]
    )

    with pytest.raises(AirflowException, match="source verdict is red"):
        fbref_pipeline_tasks.finalize_fbref_publication_lock(
            airflow_run_id="manual__failed-canary-release",
            dag_id="dag_ingest_fbref",
            dag_run=canary_run,
        )
    release.assert_called_once_with(
        airflow_run_id="manual__failed-canary-release",
        dag_id="dag_ingest_fbref",
    )


@pytest.mark.unit
def test_publication_lock_finalizer_preserves_successful_bootstrap(monkeypatch):
    release = MagicMock(return_value={"released": True, "idempotent": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    bootstrap_run = SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(task_id=task_id, state="success")
            for task_id in (
                fbref_pipeline_tasks.FBREF_BOOTSTRAP_REQUIRED_TASK_IDS
            )
        ]
    )

    assert fbref_pipeline_tasks.finalize_fbref_publication_lock(
        airflow_run_id="manual__bootstrap",
        dag_id="dag_bootstrap_fbref",
        bootstrap_only=True,
        dag_run=bootstrap_run,
    ) == {
        "released": True,
        "idempotent": True,
        "bootstrap_only": True,
        "status": "released_after_successful_bootstrap",
    }
    release.assert_called_once_with(
        airflow_run_id="manual__bootstrap",
        dag_id="dag_bootstrap_fbref",
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    ("failed_task_id", "failed_state"),
    [
        ("run_live_waves", "failed"),
        ("acquire_publication_lock", "failed"),
        ("release_bootstrap_publication_lock", "failed"),
    ],
)
def test_publication_lock_finalizer_releases_but_keeps_bootstrap_red(
    monkeypatch, failed_task_id, failed_state
):
    from airflow.exceptions import AirflowException

    release = MagicMock(return_value={"released": True, "idempotent": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    states = {
        task_id: "success"
        for task_id in fbref_pipeline_tasks.FBREF_BOOTSTRAP_REQUIRED_TASK_IDS
    }
    states[failed_task_id] = failed_state
    failed = SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(task_id=task_id, state=state)
            for task_id, state in states.items()
        ]
    )

    with pytest.raises(AirflowException, match="lock was released"):
        fbref_pipeline_tasks.finalize_fbref_publication_lock(
            airflow_run_id="manual__failed-bootstrap",
            dag_id="dag_bootstrap_fbref",
            bootstrap_only=True,
            dag_run=failed,
        )
    release.assert_called_once_with(
        airflow_run_id="manual__failed-bootstrap",
        dag_id="dag_bootstrap_fbref",
    )


@pytest.mark.unit
def test_bootstrap_finalizer_rejects_wrong_dag_id_before_release(monkeypatch):
    from airflow.exceptions import AirflowException

    release = MagicMock(return_value={"released": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )

    with pytest.raises(AirflowException, match="allowed only"):
        fbref_pipeline_tasks.finalize_fbref_publication_lock(
            airflow_run_id="manual__wrong-bootstrap",
            dag_id="dag_ingest_fbref",
            bootstrap_only=True,
            dag_run=SimpleNamespace(get_task_instances=lambda: []),
        )
    release.assert_not_called()


@pytest.mark.unit
def test_publication_scope_preflight_requires_succeeded_hashed_male_rows(
    monkeypatch,
):
    import pyarrow as pa

    control_run_id = "11111111-1111-4111-8111-111111111111"
    control = MagicMock()
    control.get_run.return_value = {"status": "succeeded"}
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )
    import scrapers.base.trino_manager as trino_manager

    monkeypatch.setattr(
        trino_manager,
        "TrinoTableManager",
        MagicMock(side_effect=AssertionError("Trino must not be queried")),
    )
    pywriter = MagicMock()
    pywriter.scan_keys.return_value = pa.Table.from_pydict(
        {
            "eligible_male": [True] * 15 + [False] * 5,
            "scope_hash": ["abc123"] * 20,
        }
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_pyiceberg_bronze_writer",
        MagicMock(return_value=pywriter),
    )

    result = fbref_pipeline_tasks.validate_fbref_publication_scope(
        control_run_id=control_run_id
    )
    assert result == {
        "control_run_id": control_run_id,
        "rows": 20,
        "eligible_male_rows": 15,
        "scope_hash": "abc123",
        "status": "ready",
    }
    pywriter.scan_keys.assert_called_once_with(
        "bronze",
        "fbref_target_scope",
        ("eligible_male", "scope_hash"),
        scope_filter={"source": "fbref", "control_run_id": control_run_id},
    )

    pywriter.scan_keys.return_value = pa.Table.from_pydict(
        {
            "eligible_male": [True] * 15 + [False] * 5,
            "scope_hash": [None] * 20,
        }
    )
    with pytest.raises(RuntimeError, match="not immutable"):
        fbref_pipeline_tasks.validate_fbref_publication_scope(
            control_run_id=control_run_id
        )


@pytest.mark.unit
def test_backfill_dry_run_is_read_only_and_returns_exact_next_cohort(
    monkeypatch,
):
    control = MagicMock()
    control.list_backfill_seasons.return_value = [
        {
            "competition_id": "9",
            "season_id": "2024-2025",
            "canonical_url": "https://fbref.com/en/comps/9/2024-2025/source",
            "competition_name": "Premier League",
            "metadata": {"not": "published"},
        }
    ]
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )
    pipeline_factory = MagicMock(side_effect=AssertionError("no pipeline"))
    monkeypatch.setattr(fbref_pipeline_tasks, "_pipeline", pipeline_factory)

    result = fbref_pipeline_tasks.plan_fbref_backfill(
        request_limit=100,
        byte_limit_mb=50,
        shard_size=25,
    )

    assert result["dry_run"] is True
    assert result["profile"] == "canary"
    assert result["network_requests"] == 0
    assert result["state_mutations"] == 0
    assert result["effective_cohort_limit"] == 7
    assert result["next_cohort_count"] == 1
    assert result["next_cohort"][0]["season_id"] == "2024-2025"
    control.list_backfill_seasons.assert_called_once_with(limit=7)
    pipeline_factory.assert_not_called()


@pytest.mark.unit
def test_publication_scope_export_is_atomic_and_keeps_quarantine_evidence(
    monkeypatch,
):
    control = MagicMock()
    control.list_publication_scope.return_value = [
        {
            "source_competition_id": "9",
            "source_season_id": "2025-2026",
            "canonical_season_id": "2025-2026",
            "scope_kind": "canonical",
            "competition_name": "Premier League",
            "gender": "male",
            "competition_crawl_state": "active",
            "competition_lifecycle_state": "present",
            "competition_present": True,
            "season_label": "2025-2026",
            "season_is_current": True,
            "season_lifecycle_state": "present",
            "season_present": True,
            "direct_match_only": False,
            "eligible_male": True,
        },
        {
            "source_competition_id": "189",
            "source_season_id": "2025-2026",
            "canonical_season_id": "2025-2026",
            "scope_kind": "canonical",
            "competition_name": "Women's Super League",
            "gender": "female",
            "competition_crawl_state": "skipped",
            "competition_lifecycle_state": "present",
            "competition_present": True,
            "season_label": "2025-2026",
            "season_is_current": True,
            "season_lifecycle_state": "present",
            "season_present": True,
            "direct_match_only": False,
            "eligible_male": False,
        },
    ]
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )
    from tests.unit.scrapers.test_fbref_generic_bronze import (
        InMemoryPyIcebergWriter,
    )
    import scrapers.base.trino_manager as trino_manager

    monkeypatch.setattr(
        trino_manager,
        "TrinoTableManager",
        MagicMock(side_effect=AssertionError("Trino must not be queried")),
    )
    pywriter = InMemoryPyIcebergWriter()
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_pyiceberg_bronze_writer",
        MagicMock(return_value=pywriter),
    )

    result = fbref_pipeline_tasks.export_fbref_publication_scope(
        airflow_run_id="scheduled__2026-07-14T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
    )

    assert result["eligible_male_rows"] == 1
    assert result["quarantined_rows"] == 1
    control.guard_publication_lock.assert_called_once_with(
        result["control_run_id"], source="fbref"
    )
    control.list_publication_scope.assert_called_once_with(source="fbref")
    assert len(pywriter.commits) == 1
    spec, _tbl, _res = pywriter.commits[0]
    control_run_id = result["control_run_id"]
    assert (spec.database, spec.table) == ("bronze", "fbref_target_scope")
    assert spec.mode == "replace_scope"
    assert spec.scope_filter == {
        "source": "fbref",
        "control_run_id": control_run_id,
    }
    assert spec.batch_id == control_run_id
    rows = pywriter.tables[("bronze", "fbref_target_scope")].to_pylist()
    assert {r["gender"] for r in rows} == {"male", "female"}
    male = next(r for r in rows if r["gender"] == "male")
    female = next(r for r in rows if r["gender"] == "female")
    assert male["legacy_league"] == "ENG-Premier League"
    assert male["legacy_season"] == 2025
    assert female["legacy_league"] is None
    assert female["legacy_season"] is None
    assert {r["scope_hash"] for r in rows} == {result["scope_hash"]}
    assert result["idempotent"] is False

    replayed = fbref_pipeline_tasks.export_fbref_publication_scope(
        airflow_run_id="scheduled__2026-07-14T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
    )
    assert replayed["idempotent"] is True
    assert control.guard_publication_lock.call_count == 2
    assert len(pywriter.commits) == 1

    # Mutate stored scope_hash to prove immutability check fails closed.
    mutated = [dict(r, scope_hash="different-scope-hash") for r in rows]
    import pyarrow as pa

    pywriter.tables[("bronze", "fbref_target_scope")] = pa.Table.from_pylist(
        mutated,
        schema=pywriter.schemas[("bronze", "fbref_target_scope")],
    )
    with pytest.raises(RuntimeError, match="generation is immutable"):
        fbref_pipeline_tasks.export_fbref_publication_scope(
            airflow_run_id="scheduled__2026-07-14T06:00:00+00:00",
            dag_id="dag_ingest_fbref",
        )


@pytest.mark.unit
@pytest.mark.parametrize(
    ("value", "expected"),
    [(True, "plan_backfill"), ("true", "plan_backfill"),
     (False, "validate_production_readiness"),
     ("false", "validate_production_readiness")],
)
def test_backfill_mode_branch_parses_native_and_string_booleans(value, expected):
    assert fbref_pipeline_tasks.choose_fbref_backfill_mode(
        dry_run=value
    ) == expected


@pytest.mark.unit
def test_recovery_wave_reuses_raw_before_live_fetch(monkeypatch):
    first = MagicMock()
    first.as_dict.return_value = {
        "cohort_size": 2,
        "claimed": 2,
        "parsed": 2,
    }
    drained = MagicMock()
    drained.as_dict.return_value = {"cohort_size": 0, "parsed": 0}
    pipeline = MagicMock()
    pipeline.recover_unprocessed_wave.side_effect = [first, drained]
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    recovered = fbref_pipeline_tasks.run_recovery_wave(
        airflow_run_id="manual__raw-recovery",
        dag_id="dag_backfill_fbref",
        page_kinds=["schedule", "match"],
        run_type="backfill",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
    )

    assert recovered["batches"] == 1
    assert recovered["claimed"] == 2
    assert recovered["parsed"] == 2
    assert pipeline.recover_unprocessed_wave.call_count == 2
    call = pipeline.recover_unprocessed_wave.call_args_list[0]
    assert call.kwargs["page_kinds"] == ["schedule", "match"]
    assert call.kwargs["settings"].request_limit == 4096
    pipeline.fetch_wave.assert_not_called()


@pytest.mark.unit
def test_recovery_drain_reports_stall_instead_of_killing_the_run(
    monkeypatch,
):
    """Застрявшая когорта сырья не должна отменять живые волны (#1145 Э1)."""

    stalled = MagicMock()
    stalled.as_dict.return_value = {
        "cohort_size": 1,
        "claimed": 0,
        "parsed": 0,
    }
    pipeline = MagicMock()
    pipeline.recover_unprocessed_wave.return_value = stalled
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    recovered = fbref_pipeline_tasks.run_recovery_wave(
        airflow_run_id="manual__stalled-recovery",
        dag_id="dag_backfill_fbref",
        page_kinds=["match"],
        run_type="backfill",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
    )

    assert recovered["recovery_stalled"] is True
    assert recovered["recovery_stalled_cohort_size"] == 1
    # Цикл обязан оборваться, а не крутить одну и ту же когорту.
    assert pipeline.recover_unprocessed_wave.call_count == 1
    # Сама эта таска транспорт не открывает — волны идут отдельным шагом.
    pipeline.fetch_wave.assert_not_called()


@pytest.mark.unit
def test_recovery_drain_counts_a_retired_target_as_progress(monkeypatch):
    retired = MagicMock()
    retired.as_dict.return_value = {
        "cohort_size": 3,
        "claimed": 3,
        "parsed": 0,
        "contract_quarantined": 3,
    }
    drained = MagicMock()
    drained.as_dict.return_value = {"cohort_size": 0, "parsed": 0}
    pipeline = MagicMock()
    pipeline.recover_unprocessed_wave.side_effect = [retired, drained]
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    # Retiring a page the parser can never accept shrinks the cohort for good,
    # so the drain must not read it as a stalled processing fence.
    recovered = fbref_pipeline_tasks.run_recovery_wave(
        airflow_run_id="manual__retired-recovery",
        dag_id="dag_ingest_fbref",
        page_kinds=["season"],
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
    )

    assert recovered["contract_quarantined"] == 3
    assert recovered["parsed"] == 0
    assert pipeline.recover_unprocessed_wave.call_count == 2
    pipeline.fetch_wave.assert_not_called()


@pytest.mark.unit
def test_recovery_drain_counts_settled_match_shells_as_progress(monkeypatch):
    settled = MagicMock()
    settled.as_dict.return_value = {
        "cohort_size": 2, "claimed": 2, "parsed": 0,
        "incomplete_match_settled": 2,
    }
    drained = MagicMock()
    drained.as_dict.return_value = {"cohort_size": 0, "parsed": 0}
    pipeline = MagicMock()
    pipeline.recover_unprocessed_wave.side_effect = [settled, drained]
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    # Shells owned by a newer fetch leave the cohort without a new request.
    recovered = fbref_pipeline_tasks.run_recovery_wave(
        airflow_run_id="manual__settled-shell-recovery",
        dag_id="dag_ingest_fbref",
        page_kinds=["match"],
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
    )

    assert recovered["recovery_stalled"] is False
    assert pipeline.recover_unprocessed_wave.call_count == 2


@pytest.mark.unit
def test_recovery_drain_counts_exhausted_match_shells_as_progress(monkeypatch):
    exhausted = MagicMock()
    exhausted.as_dict.return_value = {
        "cohort_size": 2, "claimed": 2, "parsed": 0,
        "incomplete_match_exhausted": 2,
    }
    drained = MagicMock()
    drained.as_dict.return_value = {"cohort_size": 0, "parsed": 0}
    pipeline = MagicMock()
    pipeline.recover_unprocessed_wave.side_effect = [exhausted, drained]
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    # A shell retired after its last refetch leaves the cohort for good (#2051).
    recovered = fbref_pipeline_tasks.run_recovery_wave(
        airflow_run_id="manual__exhausted-shell-recovery",
        dag_id="dag_ingest_fbref",
        page_kinds=["match"],
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
    )

    assert recovered["incomplete_match_exhausted"] == 2
    assert recovered["recovery_stalled"] is False
    assert pipeline.recover_unprocessed_wave.call_count == 2


@pytest.mark.unit
def test_run_recovery_wave_forwards_include_version_lag(monkeypatch):
    drained = MagicMock()
    drained.as_dict.return_value = {"cohort_size": 0, "parsed": 0}
    pipeline = MagicMock()
    pipeline.recover_unprocessed_wave.return_value = drained
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    fbref_pipeline_tasks.run_recovery_wave(
        airflow_run_id="manual__skip-lag-recovery",
        dag_id="dag_ingest_fbref",
        page_kinds=["match"],
        run_type="current",
        include_version_lag=False,
    )

    assert (
        pipeline.recover_unprocessed_wave.call_args.kwargs["include_version_lag"]
        is False
    )


@pytest.mark.unit
def test_recovery_drain_counts_dead_lettered_as_progress(monkeypatch):
    dead_lettered = MagicMock()
    dead_lettered.as_dict.return_value = {
        "cohort_size": 3,
        "claimed": 3,
        "parsed": 0,
        "contract_quarantined": 0,
        "dead_lettered": 3,
    }
    drained = MagicMock()
    drained.as_dict.return_value = {"cohort_size": 0, "parsed": 0}
    pipeline = MagicMock()
    pipeline.recover_unprocessed_wave.side_effect = [dead_lettered, drained]
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    # A dead letter retires the target exactly like a contract quarantine, so
    # a cohort that only dead-letters must not look stalled (#1317).
    recovered = fbref_pipeline_tasks.run_recovery_wave(
        airflow_run_id="manual__dead-letter-recovery",
        dag_id="dag_ingest_fbref",
        page_kinds=["season_stats"],
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
    )

    assert recovered["dead_lettered"] == 3
    assert recovered["recovery_stalled"] is False
    assert pipeline.recover_unprocessed_wave.call_count == 2
    pipeline.fetch_wave.assert_not_called()


def _progressing_recovery_batch():
    batch = MagicMock()
    batch.as_dict.return_value = {
        "cohort_size": 25,
        "claimed": 25,
        "parsed": 25,
    }
    return batch


def _fake_monotonic(monkeypatch, start, step):
    ticks = {"now": start - step}

    def monotonic():
        ticks["now"] += step
        return ticks["now"]

    monkeypatch.setattr(fbref_pipeline_tasks.time, "monotonic", monotonic)


@pytest.mark.unit
def test_recovery_drain_stops_at_time_budget_and_leaves_cohort_to_next_run(
    monkeypatch,
):
    """Бамп версии парсера делает когортой весь архив — живые волны не ждут его (#2001)."""

    pipeline = MagicMock()
    # Finite on purpose: an unbounded drain must fail here, not hang.
    pipeline.recover_unprocessed_wave.side_effect = [
        _progressing_recovery_batch() for _ in range(6)
    ]
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )
    _fake_monotonic(monkeypatch, start=0.0, step=1000.0)

    recovered = fbref_pipeline_tasks.run_recovery_wave(
        airflow_run_id="manual__budgeted-recovery",
        dag_id="dag_ingest_fbref",
        page_kinds=["match"],
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
        deadline_seconds=1500,
    )

    assert pipeline.recover_unprocessed_wave.call_count == 2
    assert recovered["recovery_budget_exhausted"] is True
    assert recovered["recovery_budget_seconds"] == 1500
    assert recovered["batches"] == 2
    assert recovered["parsed"] == 50
    assert recovered["recovery_stalled"] is False
    pipeline.fetch_wave.assert_not_called()


@pytest.mark.unit
def test_recovery_drain_runs_first_batch_before_checking_budget(monkeypatch):
    pipeline = MagicMock()
    pipeline.recover_unprocessed_wave.side_effect = [
        _progressing_recovery_batch(),
        _progressing_recovery_batch(),
    ]
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )
    # Every clock read is already past the budget.
    _fake_monotonic(monkeypatch, start=0.0, step=10_000.0)

    recovered = fbref_pipeline_tasks.run_recovery_wave(
        airflow_run_id="manual__late-recovery",
        dag_id="dag_ingest_fbref",
        page_kinds=["match"],
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
        deadline_seconds=60,
    )

    # One batch always runs; the budget only gates the next one.
    assert pipeline.recover_unprocessed_wave.call_count == 1
    assert recovered["batches"] == 1
    assert recovered["parsed"] == 25
    assert recovered["recovery_budget_exhausted"] is True
    pipeline.fetch_wave.assert_not_called()


@pytest.mark.unit
def test_recovery_drain_passes_its_deadline_into_the_batch(monkeypatch):
    """#2071: the budget binds inside a batch; pages it returned are not a stall."""

    cut = MagicMock()
    cut.as_dict.return_value = {
        "cohort_size": 25,
        "claimed": 1,
        "parsed": 0,
        "budget_returned": 24,
    }
    pipeline = MagicMock()
    # Finite on purpose: a drain that ignores the cut asks for a second batch.
    pipeline.recover_unprocessed_wave.side_effect = [cut]
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )
    monkeypatch.setattr(fbref_pipeline_tasks.time, "monotonic", lambda: 100.0)

    recovered = fbref_pipeline_tasks.run_recovery_wave(
        airflow_run_id="manual__cut-recovery",
        dag_id="dag_ingest_fbref",
        page_kinds=["season"],
        run_type="current",
        shard_size=25,
        deadline_seconds=1800,
    )

    call = pipeline.recover_unprocessed_wave.call_args
    assert call.kwargs["deadline"] == 1900.0
    assert recovered["budget_returned"] == 24
    assert recovered["recovery_budget_exhausted"] is True
    assert recovered["recovery_stalled"] is False
    assert recovered["batches"] == 1
    pipeline.fetch_wave.assert_not_called()


@pytest.mark.unit
def test_recovery_drain_rejects_non_positive_budget(monkeypatch):
    pipeline = MagicMock()
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    with pytest.raises(ValueError, match="recovery deadline must be positive"):
        fbref_pipeline_tasks.run_recovery_wave(
            airflow_run_id="manual__zero-budget-recovery",
            dag_id="dag_ingest_fbref",
            page_kinds=["match"],
            run_type="current",
            deadline_seconds=0,
        )
    pipeline.recover_unprocessed_wave.assert_not_called()


@pytest.mark.unit
def test_current_scope_freshness_accepts_complete_per_kind_evidence(monkeypatch):
    control = MagicMock()
    control.get_run_summary.return_value = _freshness_summary()
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    result = fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        airflow_run_id="scheduled__2026-07-14T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
        run_type="current",
    )

    assert result["status"] == "passed"
    assert set(result["freshness_by_page_kind"]) == (
        fbref_pipeline_tasks.FBREF_REQUIRED_CURRENT_PAGE_KINDS
    )


@pytest.mark.unit
def test_backfill_freshness_preflight_blocks_pending_current_matches(monkeypatch):
    from airflow.exceptions import AirflowFailException

    control = MagicMock()
    summary = _freshness_summary()
    summary["promotion_pending_match_count"] = 4
    control.get_run_summary.return_value = summary
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    with pytest.raises(
        AirflowFailException, match="promotion_pending_match_count=4"
    ):
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
            airflow_run_id="manual__backfill",
            dag_id="dag_backfill_fbref",
            run_type="backfill",
        )


@pytest.mark.unit
def test_current_scope_freshness_allows_new_final_match_inside_24h_sla(
    monkeypatch,
):
    summary = _freshness_summary()
    summary["freshness_by_page_kind"]["match"]["never_fetched_targets"] = 1
    summary["current_scope_freshness"]["never_fetched_targets"] = 1
    control = MagicMock()
    control.get_run_summary.return_value = summary
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    result = fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        airflow_run_id="scheduled__2026-07-14T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
        run_type="current",
    )

    assert result["status"] == "passed"
    assert result["freshness_by_page_kind"]["match"][
        "never_fetched_targets"
    ] == 1


@pytest.mark.unit
def test_current_scope_freshness_fails_closed_for_stale_or_missing_evidence(
    monkeypatch,
):
    from airflow.exceptions import AirflowFailException

    control = MagicMock()
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )
    control.get_run_summary.return_value = _freshness_summary(
        stale_kind="schedule"
    )
    with pytest.raises(AirflowFailException, match="schedule:stale=1"):
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
            airflow_run_id="manual__stale",
            dag_id="dag_backfill_fbref",
            run_type="backfill",
        )

    from airflow.exceptions import AirflowException

    with pytest.raises(AirflowException) as retryable:
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
            airflow_run_id="manual__stale",
            dag_id="dag_backfill_fbref",
            run_type="backfill",
            fail_fast=False,
        )
    assert not isinstance(retryable.value, AirflowFailException)

    control.get_run_summary.return_value = {"target_counts": {}}
    with pytest.raises(RuntimeError, match="no current-scope freshness"):
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
            airflow_run_id="manual__missing",
            dag_id="dag_backfill_fbref",
            run_type="backfill",
        )


@pytest.mark.unit
@pytest.mark.parametrize("aggregate_only", [False, True])
@pytest.mark.parametrize("exact_split", [False, True])
@pytest.mark.parametrize(
    ("run_type", "dag_id"),
    [("current", "dag_ingest_fbref"), ("backfill", "dag_backfill_fbref")],
)
def test_fresh_never_fetched_target_cannot_hide_aged_fetched_target(
    monkeypatch, aggregate_only, exact_split, run_type, dag_id
):
    from airflow.exceptions import AirflowFailException

    summary = _freshness_summary(stale_kind="schedule")
    metrics = summary["freshness_by_page_kind"]["schedule"]
    metrics.update(total_targets=2, fresh_targets=1, never_fetched_targets=1)
    aggregate = summary["current_scope_freshness"]
    aggregate["total_targets"] += 1
    aggregate["fresh_targets"] += 1
    aggregate["never_fetched_targets"] = 1
    if exact_split:
        for value in (metrics, aggregate):
            value.update(aged_targets=1, stale_never_fetched_targets=0)
    if aggregate_only:
        summary.pop("freshness_by_page_kind")
        summary["publication_scope_freshness"] = aggregate
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store",
        lambda: SimpleNamespace(get_run_summary=lambda _run: summary),
    )

    if run_type == "backfill":
        with pytest.raises(AirflowFailException, match="aged=1"):
            fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
                airflow_run_id="manual__mixed_freshness",
                dag_id=dag_id, run_type=run_type,
            )
        return

    # #1324: on the current run the aged copy is scope debt -- still
    # visible, never hidden by the fresh never-fetched sibling.
    result = fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        airflow_run_id="manual__mixed_freshness",
        dag_id=dag_id, run_type=run_type,
    )
    assert result["status"] == "passed_with_debt"
    assert result["scope_debt"]["current_scope"]["aged"] == 1
    assert any(
        w.startswith("scope_debt:current_scope:") and "aged=1" in w
        for w in result["warnings"]
    )
    if not aggregate_only:
        assert result["scope_debt"]["schedule"]["aged"] == 1


@pytest.mark.unit
def test_legacy_freshness_split_stays_advisory_for_nonpublishing_history(
    monkeypatch,
):
    summary = _nonpublishing_summary(stale_kind="schedule")
    summary["freshness_by_page_kind"]["schedule"]["never_fetched_targets"] = 1
    summary["current_scope_freshness"]["never_fetched_targets"] = 1
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store",
        lambda: SimpleNamespace(get_run_summary=lambda _run: summary),
    )
    result = fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        airflow_run_id="manual__legacy_history",
        dag_id="dag_backfill_fbref", run_type="backfill", enforce=False,
    )
    assert result["status"] == "advisory"
    assert "current_scope:legacy_freshness_split=conservative" in result["warnings"]
    assert result["publication_scope_freshness"]["aged_targets"] == 1
    assert result["publication_scope_freshness"]["aged_targets_exact"] is False
    assert result["publication_scope_freshness"]["stale_never_fetched_targets"] is None


@pytest.mark.unit
@pytest.mark.parametrize("split", [
    {"aged_targets": 0},
    {"stale_never_fetched_targets": 1},
    {"aged_targets": None, "stale_never_fetched_targets": 1},
    {"aged_targets": 0, "stale_never_fetched_targets": 0},
    {"aged_targets": 0, "stale_never_fetched_targets": 1},
])
def test_freshness_gate_rejects_incomplete_or_inconsistent_exact_split(
    monkeypatch, split
):
    summary = _freshness_summary(stale_kind="schedule")
    summary.pop("freshness_by_page_kind")
    # stale=1, never=0 means only aged=1 + stale_never=0 is possible.
    summary["current_scope_freshness"].update(split)
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store",
        lambda: SimpleNamespace(get_run_summary=lambda _run: summary),
    )
    with pytest.raises(ValueError, match="FBref freshness stale split"):
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
            airflow_run_id="manual__invalid_split",
            dag_id="dag_ingest_fbref", run_type="current",
        )


@pytest.mark.unit
def test_current_scope_freshness_treats_never_fetched_backlog_as_warning(
    monkeypatch,
):
    """Ширящийся реестр (#1145 Э5) не должен красить суточный ран."""

    summary = _freshness_summary(stale_kind="schedule")
    summary["freshness_by_page_kind"]["schedule"]["stale_targets"] = 7
    summary["freshness_by_page_kind"]["schedule"]["never_fetched_targets"] = 7
    summary["current_scope_freshness"]["stale_targets"] = 7
    summary["current_scope_freshness"]["never_fetched_targets"] = 7
    for value in (
        summary["freshness_by_page_kind"]["schedule"],
        summary["current_scope_freshness"],
    ):
        value.update(aged_targets=0, stale_never_fetched_targets=7)
        value["total_targets"] += 6
    control = MagicMock()
    control.get_run_summary.return_value = summary
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    result = fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        airflow_run_id="scheduled__2026-08-11T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
        run_type="current",
    )

    # #1324: backlog of the growing registry is reported as scope debt.
    assert result["status"] == "passed_with_debt"
    assert result["scope_debt"]["schedule"] == {
        "stale": 7,
        "never_fetched": 7,
        "aged": 0,
    }
    assert (
        "scope_debt:schedule:stale=7,never_fetched=7,aged=0"
        in result["warnings"]
    )
    assert result["freshness_by_page_kind"]["schedule"]["aged_targets"] == 0
    assert result["publication_scope_freshness"]["aged_targets"] == 0
    assert result["publication_scope_freshness"]["aged_targets_exact"] is True
    assert result["publication_scope_freshness"]["stale_never_fetched_targets"] == 7


@pytest.mark.unit
def test_current_scope_freshness_still_fails_on_genuinely_aged_pages(
    monkeypatch,
):
    """Протухло собранное — это по-прежнему провал, бэклог его не прячет."""

    from airflow.exceptions import AirflowFailException

    summary = _freshness_summary(stale_kind="schedule")
    summary["freshness_by_page_kind"]["schedule"]["stale_targets"] = 9
    summary["freshness_by_page_kind"]["schedule"]["never_fetched_targets"] = 4
    summary["current_scope_freshness"]["stale_targets"] = 9
    summary["current_scope_freshness"]["never_fetched_targets"] = 4
    for value in (
        summary["freshness_by_page_kind"]["schedule"],
        summary["current_scope_freshness"],
    ):
        value.update(aged_targets=5, stale_never_fetched_targets=4)
        value["total_targets"] += 8
    control = MagicMock()
    control.get_run_summary.return_value = summary
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    with pytest.raises(AirflowFailException, match="aged=5"):
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
            airflow_run_id="manual__aged",
            dag_id="dag_backfill_fbref",
            run_type="backfill",
        )


def _aged_current_summary(aged: int) -> dict:
    summary = _freshness_summary(stale_kind="match")
    for value in (
        summary["freshness_by_page_kind"]["match"],
        summary["current_scope_freshness"],
    ):
        value.update(
            stale_targets=aged,
            never_fetched_targets=0,
            aged_targets=aged,
            stale_never_fetched_targets=0,
        )
        value["total_targets"] += aged - 1
    return summary


@pytest.mark.unit
def test_current_scope_freshness_reports_aged_pages_as_scope_debt(
    monkeypatch,
):
    """#1324: протухшее в скоупе — долг скоупа, не провал рана."""

    summary = _aged_current_summary(5)
    summary["target_counts"] = {"succeeded": 300, "skipped": 1}
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store",
        lambda: SimpleNamespace(get_run_summary=lambda _run: summary),
    )

    result = fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        airflow_run_id="scheduled__2026-09-23T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
        run_type="current",
    )

    assert result["status"] == "passed_with_debt"
    assert result["scope_debt"]["match"] == {
        "stale": 5,
        "never_fetched": 0,
        "aged": 5,
    }
    assert "scope_debt:match:stale=5,never_fetched=0,aged=5" in result["warnings"]


@pytest.mark.unit
def test_freshness_gate_fails_only_when_the_run_did_no_work(monkeypatch):
    from airflow.exceptions import AirflowFailException

    summary = _aged_current_summary(5)
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store",
        lambda: SimpleNamespace(get_run_summary=lambda _run: summary),
    )

    summary["target_counts"] = {"failed": 3}
    with pytest.raises(
        AirflowFailException,
        match="fbref current run did no work: succeeded=0 claimed=3",
    ):
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
            airflow_run_id="manual__no_work",
            dag_id="dag_ingest_fbref",
            run_type="current",
        )

    summary["target_counts"] = {"succeeded": 1, "failed": 3}
    result = fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        airflow_run_id="manual__some_work",
        dag_id="dag_ingest_fbref",
        run_type="current",
    )
    assert result["status"] == "passed_with_debt"


@pytest.mark.unit
def test_current_freshness_gate_still_fails_on_broken_evidence(monkeypatch):
    from airflow.exceptions import AirflowFailException

    summary = _aged_current_summary(5)
    summary["target_counts"] = {"succeeded": 10}
    summary["freshness_by_page_kind"].pop("schedule")
    summary["freshness_by_page_kind"]["match"]["sla_seconds"] = 10**9
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store",
        lambda: SimpleNamespace(get_run_summary=lambda _run: summary),
    )

    with pytest.raises(AirflowFailException) as failure:
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
            airflow_run_id="manual__broken",
            dag_id="dag_ingest_fbref",
            run_type="current",
        )
    assert "missing_page_kinds=schedule" in str(failure.value)
    assert "match:sla_seconds=" in str(failure.value)


@pytest.mark.unit
def test_replay_freshness_is_not_applicable_without_control_query(monkeypatch):
    control_factory = MagicMock(side_effect=AssertionError("must not query"))
    monkeypatch.setattr(fbref_pipeline_tasks, "_control_store", control_factory)

    result = fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        airflow_run_id="manual__replay",
        dag_id="dag_replay_fbref",
        run_type="replay",
    )

    assert result == {"status": "not_applicable", "run_type": "replay"}
    control_factory.assert_not_called()


@pytest.mark.unit
def test_validate_records_control_budget_in_proxy_traffic_rollup(monkeypatch):
    summary = {
        "requests_used": 7,
        "bytes_used": 3 * 1024 * 1024,
        "target_counts": {"succeeded": 4},
        "dataset_validation_counts": {"succeeded": 12},
    }
    pipeline = MagicMock()
    pipeline.validate_and_finish.return_value = summary
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )
    telemetry = SimpleNamespace(
        log_traffic_summary=MagicMock(),
        record_traffic_run=MagicMock(return_value=True),
    )
    monkeypatch.setitem(sys.modules, "utils.proxy_traffic", telemetry)

    result = fbref_pipeline_tasks.validate_fbref_run(
        airflow_run_id="scheduled__2026-07-11T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
    )

    assert result is summary
    traffic = telemetry.record_traffic_run.call_args.args[0]
    assert traffic["source"] == "fbref"
    assert traffic["total_mb"] == pytest.approx(3.0)
    assert traffic["provider_metered_bytes"] == 3 * 1024 * 1024
    assert telemetry.record_traffic_run.call_args.kwargs["dag_run_id"] == (
        "scheduled__2026-07-11T06:00:00+00:00"
    )
    assert telemetry.record_traffic_run.call_args.kwargs["replace_existing"] is True


@pytest.mark.unit
def test_control_traffic_bridge_is_non_fatal(monkeypatch):
    telemetry = SimpleNamespace(
        log_traffic_summary=MagicMock(side_effect=RuntimeError("trino unavailable")),
        record_traffic_run=MagicMock(),
    )
    monkeypatch.setitem(sys.modules, "utils.proxy_traffic", telemetry)

    fbref_pipeline_tasks._record_control_traffic(
        {"bytes_used": 1024}, airflow_run_id="manual__canary"
    )

    telemetry.record_traffic_run.assert_not_called()


@pytest.mark.unit
def test_replay_parse_rejects_import_safe_none_source_param(monkeypatch):
    pipeline = MagicMock(side_effect=AssertionError("must fail before pipeline"))
    monkeypatch.setattr(fbref_pipeline_tasks, "_pipeline", pipeline)

    with pytest.raises(ValueError, match="requires source_control_run_id"):
        fbref_pipeline_tasks.parse_fbref_wave(
            airflow_run_id="manual__missing-source",
            dag_id="dag_replay_fbref",
            page_kinds=["match"],
            run_type="replay",
            source_control_run_id=None,
            request_limit=0,
            byte_limit_mb=0,
            shard_size=1,
        )

    pipeline.assert_not_called()


@pytest.mark.unit
def test_replay_parse_propagates_source_run_preflight_failure(monkeypatch):
    pipeline = MagicMock()
    pipeline.parse_wave.side_effect = RuntimeError(
        "replay_source_run_not_found"
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )
    source_run_id = "00000000-0000-4000-8000-000000000099"

    with pytest.raises(RuntimeError, match="replay_source_run_not_found"):
        fbref_pipeline_tasks.parse_fbref_wave(
            airflow_run_id="manual__missing-source",
            dag_id="dag_replay_fbref",
            page_kinds=["match"],
            run_type="replay",
            source_control_run_id=source_run_id,
            request_limit=0,
            byte_limit_mb=0,
            shard_size=1,
        )

    assert pipeline.parse_wave.call_args.kwargs["source_run_id"] == source_run_id


def _replay_wave_result(cohort_size: int, *, claimed: int | None = None):
    claimed_count = cohort_size if claimed is None else claimed
    return SimpleNamespace(
        as_dict=lambda: {
            "cohort_size": cohort_size,
            "claimed": claimed_count,
            "parsed": claimed_count,
            "typed_promoted": 0,
            "seeded": 0,
            "skipped_ineligible": 0,
            "contract_quarantined": 0,
        }
    )


@pytest.mark.unit
@pytest.mark.parametrize("page_count", [201, 2001])
def test_replay_drain_processes_every_page_beyond_old_200_page_ceiling(
    monkeypatch, page_count
):
    shard_size = 25
    full_waves, partial = divmod(page_count, shard_size)
    results = [_replay_wave_result(shard_size) for _ in range(full_waves)]
    if partial:
        results.append(_replay_wave_result(partial))
    results.append(_replay_wave_result(0))
    pipeline = MagicMock()
    pipeline.parse_wave.side_effect = results
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    result = fbref_pipeline_tasks.drain_fbref_replay(
        airflow_run_id="manual__large-replay",
        dag_id="dag_replay_fbref",
        page_kinds=["match"],
        run_type="replay",
        source_control_run_id="00000000-0000-4000-8000-000000000099",
        request_limit=0,
        byte_limit_mb=0,
        shard_size=shard_size,
        max_waves=len(results),
    )

    assert result["status"] == "drained"
    assert result["claimed"] == page_count
    assert result["waves"] == full_waves + int(bool(partial))
    assert pipeline.parse_wave.call_count == len(results)


@pytest.mark.unit
def test_replay_drain_fails_fast_when_a_wave_cannot_claim_any_page(monkeypatch):
    pipeline = MagicMock()
    pipeline.parse_wave.return_value = _replay_wave_result(25, claimed=0)
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    with pytest.raises(RuntimeError, match="made no progress"):
        fbref_pipeline_tasks.drain_fbref_replay(
            airflow_run_id="manual__stalled-replay",
            dag_id="dag_replay_fbref",
            page_kinds=["match"],
            run_type="replay",
            source_control_run_id="00000000-0000-4000-8000-000000000099",
            request_limit=0,
            byte_limit_mb=0,
            shard_size=25,
            max_waves=10,
        )

    assert pipeline.parse_wave.call_count == 1


@pytest.mark.unit
def test_replay_drain_fails_loudly_at_its_finite_wave_bound(monkeypatch):
    pipeline = MagicMock()
    pipeline.parse_wave.return_value = _replay_wave_result(25)
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    with pytest.raises(RuntimeError, match="within 3 waves"):
        fbref_pipeline_tasks.drain_fbref_replay(
            airflow_run_id="manual__bounded-replay",
            dag_id="dag_replay_fbref",
            page_kinds=["match"],
            run_type="replay",
            source_control_run_id="00000000-0000-4000-8000-000000000099",
            request_limit=0,
            byte_limit_mb=0,
            shard_size=25,
            max_waves=3,
        )

    assert pipeline.parse_wave.call_count == 3


@pytest.mark.unit
def test_replay_validation_propagates_source_run_preflight_failure(monkeypatch):
    pipeline = MagicMock()
    pipeline.validate_and_finish.side_effect = RuntimeError(
        "replay_source_run_not_terminal=running"
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )
    source_run_id = "00000000-0000-4000-8000-000000000099"

    with pytest.raises(RuntimeError, match="replay_source_run_not_terminal"):
        fbref_pipeline_tasks.validate_fbref_run(
            airflow_run_id="manual__live-source",
            dag_id="dag_replay_fbref",
            source_control_run_id=source_run_id,
        )

    assert (
        pipeline.validate_and_finish.call_args.kwargs["replay_source_run_id"]
        == source_run_id
    )


@pytest.mark.unit
def test_abort_callable_uses_control_store_without_constructing_pipeline(
    monkeypatch,
):
    control = MagicMock()
    control.abort_run.return_value = {
        "status": "failed",
        "targets_released": 2,
        "reservations_settled": 1,
    }
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_control_store",
        MagicMock(return_value=control),
    )
    pipeline_factory = MagicMock(side_effect=AssertionError("must not construct"))
    monkeypatch.setattr(fbref_pipeline_tasks, "_pipeline", pipeline_factory)

    result = fbref_pipeline_tasks.abort_fbref_run(
        airflow_run_id="scheduled__2026-07-11T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
    )

    assert result["status"] == "failed"
    control.abort_run.assert_called_once_with(
        fbref_pipeline_tasks._control_run_id(
            airflow_run_id="scheduled__2026-07-11T06:00:00+00:00",
            dag_id="dag_ingest_fbref",
        ),
        error_class="AirflowDagFailure",
        error_message="Airflow DAG reached a terminal failure",
    )
    pipeline_factory.assert_not_called()


@pytest.mark.unit
def test_dag_failure_callback_aborts_without_telegram(monkeypatch):
    abort = MagicMock()
    monkeypatch.setattr(fbref_pipeline_tasks, "abort_fbref_run", abort)
    context = {
        "dag_run": SimpleNamespace(
            run_id="manual__failed", dag_id="dag_backfill_fbref"
        ),
        "task_instance": SimpleNamespace(task_id="fetch_wave_02"),
    }

    fbref_pipeline_tasks.fbref_dag_failure_callback(context)

    abort.assert_called_once_with(
        airflow_run_id="manual__failed",
        dag_id="dag_backfill_fbref",
        error_class="AirflowDagFailure",
        error_message="Airflow DAG failed after task fetch_wave_02",
    )
    callback_source = inspect.getsource(
        fbref_pipeline_tasks.fbref_dag_failure_callback
    ).casefold()
    assert "telegram" not in callback_source


@pytest.mark.unit
def test_dag_failure_callback_is_best_effort(monkeypatch):
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "abort_fbref_run",
        MagicMock(side_effect=RuntimeError("postgres unavailable")),
    )

    fbref_pipeline_tasks.fbref_dag_failure_callback({
        "dag_run": SimpleNamespace(
            run_id="manual__failed", dag_id="dag_replay_fbref"
        )
    })


@pytest.mark.unit
def test_live_waves_use_one_process_group_for_all_batches(monkeypatch):
    captured = {}
    hostile_pythonpath = "/tmp/untrusted-fbref-pythonpath"
    monkeypatch.setenv("PYTHONPATH", hostile_pythonpath)
    monkeypatch.setenv("PYTHONSAFEPATH", "1")

    class Process:
        pid = 1234
        returncode = 0

        def communicate(self, *, timeout=None):
            assert timeout == fbref_pipeline_tasks.LIVE_WAVES_TIMEOUT_SECONDS
            return (
                'FBREF_LIVE_WAVES_RESULT:{"batches": 3, "frontier_closed": true}\n',
                "",
            )

    def popen(command, **kwargs):
        captured["command"] = command
        captured["kwargs"] = kwargs
        return Process()

    monkeypatch.setattr(fbref_pipeline_tasks.subprocess, "Popen", popen)
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_process_group_exists",
        lambda _process_group_id: False,
    )

    result = fbref_pipeline_tasks.run_fbref_live_waves(
        airflow_run_id="scheduled__2026-07-12T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
        worker_id="current-live",
        page_kinds=["competition", "season"],
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
    )

    assert result == {"batches": 3, "frontier_closed": True}
    assert captured["kwargs"]["start_new_session"] is True
    child_environment = captured["kwargs"]["env"]
    assert child_environment["PYTHONPATH"] == "/opt/airflow"
    assert child_environment["PYTHONSAFEPATH"] == "1"
    assert os.environ["PYTHONPATH"] == hostile_pythonpath
    command = captured["command"]
    assert command[0] == sys.executable
    assert command[1] == fbref_pipeline_tasks.LIVE_WAVES_RUNNER
    assert "--page-kinds" in command
    assert command[command.index("--page-kinds") + 1] == "competition,season"
    assert command[command.index("--request-limit") + 1] == "4096"
    assert command[command.index("--byte-limit-mb") + 1] == "2048"
    assert command[command.index("--parent-pid") + 1] == str(
        fbref_pipeline_tasks.os.getpid()
    )
    assert command[command.index("--max-batches") + 1] == "80"
    assert command[command.index("--reservation-mb") + 1] == str(
        fbref_pipeline_tasks.DEFAULT_REQUEST_RESERVATION_BYTES
        // fbref_pipeline_tasks.MIB
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    "value, expected",
    [
        (None, ""),
        ("", ""),
        ("  ", ""),
        ("webrtc", "webrtc"),
        (" webrtc,webrtc ", "webrtc,webrtc"),
        ("w" * 64, "w" * 64),
    ],
)
def test_camoufox_profile_accepts_a_list_of_lowercase_names(value, expected):
    assert fbref_pipeline_tasks._normalize_camoufox_profile(value) == expected


@pytest.mark.unit
@pytest.mark.parametrize(
    "value",
    [
        "webrtc;rm -rf /",
        "stealth mode",
        "WebRTC",
        "webrtc,",
        ",webrtc",
        "webrtc,,x",
        "webrtc, webrtc",
        "w" * 65,
        7,
        0,
        False,
        ["webrtc"],
        {},
        True,
    ],
)
def test_camoufox_profile_rejects_anything_else(value):
    with pytest.raises(ValueError, match="camoufox_profile"):
        fbref_pipeline_tasks._normalize_camoufox_profile(value)


@pytest.mark.unit
def test_live_runner_launch_profile_is_never_inherited(monkeypatch):
    """The child always gets the conf value, empty included: a value left in
    the container environment can never switch the production launch."""

    monkeypatch.setenv(
        fbref_pipeline_tasks.FBREF_CAMOUFOX_PROFILE_ENV, "webrtc"
    )

    environment = fbref_pipeline_tasks._live_runner_environment()
    assert environment[fbref_pipeline_tasks.FBREF_CAMOUFOX_PROFILE_ENV] == ""

    environment = fbref_pipeline_tasks._live_runner_environment("webrtc,webrtc")
    assert (
        environment[fbref_pipeline_tasks.FBREF_CAMOUFOX_PROFILE_ENV]
        == "webrtc,webrtc"
    )
    with pytest.raises(ValueError, match="camoufox_profile"):
        fbref_pipeline_tasks._live_runner_environment("webrtc;rm")


@pytest.mark.unit
def test_live_wave_wrapper_hands_the_launch_profile_to_the_runner(monkeypatch):
    captured = {}

    class Process:
        pid = 1234
        returncode = 0

        def communicate(self, *, timeout=None):
            return (
                'FBREF_LIVE_WAVES_RESULT:{"batches": 0, "frontier_closed": true}\n',
                "",
            )

    def popen(command, **kwargs):
        captured["env"] = kwargs["env"]
        return Process()

    spawn = MagicMock(side_effect=popen)
    monkeypatch.setattr(fbref_pipeline_tasks.subprocess, "Popen", spawn)
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_process_group_exists", lambda _pgid: False
    )
    common = dict(
        airflow_run_id="manual__launch_profile",
        dag_id="dag_ingest_fbref",
        worker_id="current-live",
        page_kinds=["match"],
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
        max_batches=1,
    )
    name = fbref_pipeline_tasks.FBREF_CAMOUFOX_PROFILE_ENV

    fbref_pipeline_tasks.run_fbref_live_waves(**common)
    fbref_pipeline_tasks.run_fbref_live_waves(camoufox_profile="webrtc", **common)
    assert [call.kwargs["env"][name] for call in spawn.call_args_list] == [
        "", "webrtc",
    ]
    assert all(
        call.kwargs["env"]["PYTHONPATH"]
        == fbref_pipeline_tasks.LIVE_WAVES_PYTHONPATH
        for call in spawn.call_args_list
    )

    # A malformed conf value fails the task before any runner is spawned.
    spawn.reset_mock()
    with pytest.raises(ValueError, match="camoufox_profile"):
        fbref_pipeline_tasks.run_fbref_live_waves(
            camoufox_profile="stealth; mode", **common
        )
    spawn.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize(
    "parent_pythonpath",
    (None, "/tmp/untrusted-fbref-pythonpath"),
    ids=("empty", "hostile"),
)
def test_live_runner_environment_fixes_pythonpath_for_safe_interpreter(
    monkeypatch,
    parent_pythonpath,
):
    repository_root = Path(fbref_pipeline_tasks.__file__).resolve().parents[2]
    assert fbref_pipeline_tasks.LIVE_WAVES_PYTHONPATH == "/opt/airflow"
    if parent_pythonpath is None:
        monkeypatch.delenv("PYTHONPATH", raising=False)
    else:
        monkeypatch.setenv("PYTHONPATH", parent_pythonpath)
    monkeypatch.setenv("PYTHONSAFEPATH", "1")
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "LIVE_WAVES_PYTHONPATH",
        str(repository_root),
    )

    child_environment = fbref_pipeline_tasks._live_runner_environment()
    completed = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import json, pathlib, scrapers, sys; "
                "print(json.dumps({'origin': "
                "str(pathlib.Path(scrapers.__file__).resolve()), "
                "'paths': sys.path}))"
            ),
        ],
        env=child_environment,
        check=True,
        capture_output=True,
        text=True,
    )

    child = json.loads(completed.stdout)
    assert child["paths"][0] == str(repository_root)
    assert parent_pythonpath not in child["paths"]
    assert child["origin"] == str(repository_root / "scrapers/__init__.py")
    assert child_environment["PYTHONSAFEPATH"] == "1"
    assert os.environ.get("PYTHONPATH") == parent_pythonpath


@pytest.mark.unit
def test_live_waves_reject_success_with_a_surviving_descendant(monkeypatch):
    calls = 0

    class Process:
        pid = 3210
        returncode = 0

        def communicate(self, *, timeout=None):
            nonlocal calls
            calls += 1
            if calls == 1:
                return 'FBREF_LIVE_WAVES_RESULT:{"batches": 1}\n', ""
            return "cleanup stdout", "cleanup stderr"

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_process_group_exists",
        lambda process_group_id: True,
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: True,
    )
    killed = []
    monkeypatch.setattr(
        fbref_pipeline_tasks.os,
        "killpg",
        lambda pid, sig: killed.append((pid, sig)),
    )

    with pytest.raises(RuntimeError, match="descendants remained"):
        fbref_pipeline_tasks.run_fbref_live_waves(
            airflow_run_id="manual__surviving-descendant",
            dag_id="dag_ingest_fbref",
            worker_id="current-live",
            page_kinds=["competition"],
            run_type="current",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
        )

    assert calls == 2
    assert killed == [(3210, fbref_pipeline_tasks.signal.SIGTERM)]


@pytest.mark.unit
def test_progress_survives_more_than_eight_thousand_characters_of_noise(
    monkeypatch, caplog
):
    """The diagnostic dump truncates; the protocol must not be read from it."""

    class Process:
        pid = 4321
        returncode = -9

        def communicate(self, *, timeout=None):
            noise = "InsecureRequestWarning: unverified HTTPS request\n" * 400
            assert len(noise) > 8000
            return (
                'FBREF_LIVE_WAVES_PROGRESS:{"batches": 7}\n' + noise,
                "",
            )

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_process_group_exists",
        lambda _process_group_id: False,
    )
    monkeypatch.setattr(fbref_pipeline_tasks, "abort_fbref_run", MagicMock())

    with caplog.at_level(logging.WARNING):
        with pytest.raises(RuntimeError, match="exit code -9"):
            fbref_pipeline_tasks.run_fbref_live_waves(
                airflow_run_id="scheduled__2026-09-22T06:00:00+00:00",
                dag_id="dag_ingest_fbref",
                worker_id="current-live",
                page_kinds=["match"],
                run_type="current",
                request_limit=4096,
                byte_limit_mb=2048,
                shard_size=25,
                max_batches=14,
                deadline_seconds=19800,
            )

    assert 'partial result: {"batches": 7}' in caplog.text


@pytest.mark.unit
def test_an_outright_killed_runner_still_reports_its_progress(
    monkeypatch, caplog
):
    """SIGKILL from outside: a non-zero exit code, stdout, and no exception."""

    class Process:
        pid = 4321
        returncode = -9

        def communicate(self, *, timeout=None):
            return (
                'FBREF_LIVE_WAVES_PROGRESS:{"batches": 3}\n',
                "",
            )

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_process_group_exists",
        lambda _process_group_id: False,
    )
    monkeypatch.setattr(fbref_pipeline_tasks, "abort_fbref_run", MagicMock())

    with caplog.at_level(logging.WARNING):
        with pytest.raises(RuntimeError, match="exit code -9"):
            fbref_pipeline_tasks.run_fbref_live_waves(
                airflow_run_id="scheduled__2026-09-22T06:00:00+00:00",
                dag_id="dag_ingest_fbref",
                worker_id="current-live",
                page_kinds=["match"],
                run_type="current",
                request_limit=4096,
                byte_limit_mb=2048,
                shard_size=25,
                max_batches=14,
                deadline_seconds=19800,
            )

    assert 'partial result: {"batches": 3}' in caplog.text


@pytest.mark.unit
def test_a_missing_result_line_still_reports_the_progress_seen(
    monkeypatch, caplog
):
    class Process:
        pid = 4321
        returncode = 0

        def communicate(self, *, timeout=None):
            return ('FBREF_LIVE_WAVES_PROGRESS:{"batches": 4}\n', "")

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_process_group_exists",
        lambda _process_group_id: False,
    )
    monkeypatch.setattr(fbref_pipeline_tasks, "abort_fbref_run", MagicMock())

    with caplog.at_level(logging.WARNING):
        with pytest.raises(RuntimeError, match="no result document"):
            fbref_pipeline_tasks.run_fbref_live_waves(
                airflow_run_id="scheduled__2026-09-22T06:00:00+00:00",
                dag_id="dag_ingest_fbref",
                worker_id="current-live",
                page_kinds=["match"],
                run_type="current",
                request_limit=4096,
                byte_limit_mb=2048,
                shard_size=25,
            )

    assert 'partial result: {"batches": 4}' in caplog.text


@pytest.mark.unit
def test_timeout_logs_the_last_progress_document_and_still_fails(
    monkeypatch, caplog
):
    """A killed runner loses its final result line; the progress lines survive."""

    calls = 0

    class Process:
        pid = 4321
        returncode = None

        def communicate(self, *, timeout=None):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise fbref_pipeline_tasks.subprocess.TimeoutExpired(
                    cmd=["runner"], timeout=timeout
                )
            # Exactly what the pipe holds when the six-hour wait expires: the
            # batches that finished, and no FBREF_LIVE_WAVES_RESULT: line.
            return (
                'FBREF_LIVE_WAVES_PROGRESS:{"batches": 1}\n'
                'FBREF_LIVE_WAVES_PROGRESS:{"batches": 2}\n',
                "",
            )

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks.os, "killpg", lambda _pid, _sig: None
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: True,
    )
    monkeypatch.setattr(fbref_pipeline_tasks, "abort_fbref_run", MagicMock())

    with caplog.at_level(logging.WARNING):
        with pytest.raises(RuntimeError, match="process group was killed"):
            fbref_pipeline_tasks.run_fbref_live_waves(
                airflow_run_id="scheduled__2026-09-22T06:00:00+00:00",
                dag_id="dag_ingest_fbref",
                worker_id="current-live",
                page_kinds=["match"],
                run_type="current",
                request_limit=4096,
                byte_limit_mb=2048,
                shard_size=25,
                max_batches=14,
                deadline_seconds=19800,
            )

    assert 'partial result: {"batches": 2}' in caplog.text


@pytest.mark.unit
def test_a_runner_without_progress_lines_says_so_and_still_fails(
    monkeypatch, caplog
):
    calls = 0

    class Process:
        pid = 4321
        returncode = None

        def communicate(self, *, timeout=None):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise fbref_pipeline_tasks.subprocess.TimeoutExpired(
                    cmd=["runner"], timeout=timeout
                )
            return "InsecureRequestWarning: noise\n", ""

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks.os, "killpg", lambda _pid, _sig: None
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: True,
    )
    monkeypatch.setattr(fbref_pipeline_tasks, "abort_fbref_run", MagicMock())

    with caplog.at_level(logging.WARNING):
        with pytest.raises(RuntimeError, match="process group was killed"):
            fbref_pipeline_tasks.run_fbref_live_waves(
                airflow_run_id="scheduled__2026-09-22T06:00:00+00:00",
                dag_id="dag_ingest_fbref",
                worker_id="current-live",
                page_kinds=["match"],
                run_type="current",
                request_limit=4096,
                byte_limit_mb=2048,
                shard_size=25,
            )

    assert "left no partial result document" in caplog.text


@pytest.mark.unit
def test_live_waves_timeout_terminates_the_complete_process_group(monkeypatch):
    calls = 0

    class Process:
        pid = 4321
        returncode = None

        def communicate(self, *, timeout=None):
            nonlocal calls
            calls += 1
            if calls == 1:
                assert timeout == fbref_pipeline_tasks.LIVE_WAVES_TIMEOUT_SECONDS
                raise fbref_pipeline_tasks.subprocess.TimeoutExpired(
                    cmd=["runner"], timeout=timeout
                )
            assert timeout == (
                fbref_pipeline_tasks.LIVE_WAVES_TERMINATION_GRACE_SECONDS
            )
            return "partial stdout", "partial stderr"

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    killed = []
    monkeypatch.setattr(
        fbref_pipeline_tasks.os,
        "killpg",
        lambda pid, sig: killed.append((pid, sig)),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: True,
    )
    abort = MagicMock()
    monkeypatch.setattr(fbref_pipeline_tasks, "abort_fbref_run", abort)

    with pytest.raises(RuntimeError, match="process group was killed"):
        fbref_pipeline_tasks.run_fbref_live_waves(
            airflow_run_id="scheduled__2026-07-12T06:00:00+00:00",
            dag_id="dag_ingest_fbref",
            worker_id="current-live",
            page_kinds=["competition"],
            run_type="current",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
        )

    assert killed == [(4321, fbref_pipeline_tasks.signal.SIGTERM)]
    abort.assert_called_once_with(
        airflow_run_id="scheduled__2026-07-12T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
        error_class="LiveWavesSubprocessTimeout",
        error_message="FBref live runner exceeded 21600s",
    )


@pytest.mark.unit
def test_live_waves_external_interruption_terminates_process_group(monkeypatch):
    calls = 0

    class Process:
        pid = 5432
        returncode = None

        def communicate(self, *, timeout=None):
            nonlocal calls
            calls += 1
            if calls == 1:
                assert timeout == fbref_pipeline_tasks.LIVE_WAVES_TIMEOUT_SECONDS
                raise KeyboardInterrupt
            assert timeout == (
                fbref_pipeline_tasks.LIVE_WAVES_TERMINATION_GRACE_SECONDS
            )
            return "interrupted stdout", "interrupted stderr"

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    killed = []
    monkeypatch.setattr(
        fbref_pipeline_tasks.os,
        "killpg",
        lambda pid, sig: killed.append((pid, sig)),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: True,
    )
    abort = MagicMock()
    monkeypatch.setattr(fbref_pipeline_tasks, "abort_fbref_run", abort)

    with pytest.raises(KeyboardInterrupt):
        fbref_pipeline_tasks.run_fbref_live_waves(
            airflow_run_id="scheduled__2026-07-12T06:00:00+00:00",
            dag_id="dag_ingest_fbref",
            worker_id="current-live",
            page_kinds=["competition"],
            run_type="current",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
        )

    assert calls == 2
    assert killed == [(5432, fbref_pipeline_tasks.signal.SIGTERM)]
    abort.assert_called_once_with(
        airflow_run_id="scheduled__2026-07-12T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
        error_class="LiveWavesExternalInterruption",
        error_message="FBref live runner was interrupted by KeyboardInterrupt",
    )


@pytest.mark.unit
def test_live_waves_sigterm_reaps_child_and_restores_signal_handlers(
    monkeypatch,
):
    calls = 0
    previous_sigterm = fbref_pipeline_tasks.signal.getsignal(
        fbref_pipeline_tasks.signal.SIGTERM
    )
    previous_sigalrm = fbref_pipeline_tasks.signal.getsignal(
        fbref_pipeline_tasks.signal.SIGALRM
    )

    class Process:
        pid = 7654
        returncode = None

        def communicate(self, *, timeout=None):
            nonlocal calls
            calls += 1
            if calls == 1:
                assert timeout == fbref_pipeline_tasks.LIVE_WAVES_TIMEOUT_SECONDS
                fbref_pipeline_tasks.os.kill(
                    fbref_pipeline_tasks.os.getpid(),
                    fbref_pipeline_tasks.signal.SIGTERM,
                )
                raise AssertionError("SIGTERM handler did not interrupt wait")
            assert timeout == (
                fbref_pipeline_tasks.LIVE_WAVES_TERMINATION_GRACE_SECONDS
            )
            return "terminated stdout", "terminated stderr"

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    killed = []
    monkeypatch.setattr(
        fbref_pipeline_tasks.os,
        "killpg",
        lambda pid, sig: killed.append((pid, sig)),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: True,
    )

    with pytest.raises(
        fbref_pipeline_tasks._LiveRunnerTermination
    ) as terminated:
        fbref_pipeline_tasks.run_fbref_live_waves(
            airflow_run_id="scheduled__2026-07-12T06:00:00+00:00",
            dag_id="dag_ingest_fbref",
            worker_id="current-live",
            page_kinds=["competition"],
            run_type="current",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
        )

    assert terminated.value.code == 128 + fbref_pipeline_tasks.signal.SIGTERM
    assert calls == 2
    assert killed == [(7654, fbref_pipeline_tasks.signal.SIGTERM)]
    assert (
        fbref_pipeline_tasks.signal.getsignal(
            fbref_pipeline_tasks.signal.SIGTERM
        )
        is previous_sigterm
    )
    assert (
        fbref_pipeline_tasks.signal.getsignal(
            fbref_pipeline_tasks.signal.SIGALRM
        )
        is previous_sigalrm
    )


@pytest.mark.unit
def test_live_waves_repeated_sigterm_cannot_interrupt_group_cleanup(
    monkeypatch,
):
    calls = 0
    previous_sigterm = fbref_pipeline_tasks.signal.getsignal(
        fbref_pipeline_tasks.signal.SIGTERM
    )

    class Process:
        pid = 7755
        returncode = None

        def communicate(self, *, timeout=None):
            nonlocal calls
            calls += 1
            if calls == 1:
                fbref_pipeline_tasks.os.kill(
                    fbref_pipeline_tasks.os.getpid(),
                    fbref_pipeline_tasks.signal.SIGTERM,
                )
                raise AssertionError("first SIGTERM did not interrupt wait")
            return "terminated stdout", "terminated stderr"

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    killed = []

    def killpg(pid, sig):
        killed.append((pid, sig))
        if sig == fbref_pipeline_tasks.signal.SIGTERM:
            fbref_pipeline_tasks.os.kill(
                fbref_pipeline_tasks.os.getpid(),
                fbref_pipeline_tasks.signal.SIGTERM,
            )

    monkeypatch.setattr(fbref_pipeline_tasks.os, "killpg", killpg)
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: True,
    )

    with pytest.raises(
        fbref_pipeline_tasks._LiveRunnerTermination
    ) as terminated:
        fbref_pipeline_tasks.run_fbref_live_waves(
            airflow_run_id="scheduled__repeated-sigterm",
            dag_id="dag_ingest_fbref",
            worker_id="current-live",
            page_kinds=["competition"],
            run_type="current",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
        )

    assert terminated.value.code == 128 + fbref_pipeline_tasks.signal.SIGTERM
    assert calls == 2
    assert killed == [(7755, fbref_pipeline_tasks.signal.SIGTERM)]
    assert (
        fbref_pipeline_tasks.signal.getsignal(
            fbref_pipeline_tasks.signal.SIGTERM
        )
        is previous_sigterm
    )


@pytest.mark.unit
def test_live_waves_sigterm_on_timeout_handler_boundary_still_reaps_group(
    monkeypatch,
):
    calls = 0

    class Process:
        pid = 7766
        returncode = None

        def communicate(self, *, timeout=None):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise fbref_pipeline_tasks.subprocess.TimeoutExpired(
                    cmd=["runner"], timeout=timeout
                )
            return "terminated stdout", "terminated stderr"

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    killed = []
    monkeypatch.setattr(
        fbref_pipeline_tasks.os,
        "killpg",
        lambda pid, sig: killed.append((pid, sig)),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: True,
    )

    function = fbref_pipeline_tasks.run_fbref_live_waves
    source, first_line = inspect.getsourcelines(function)
    timeout_index = next(
        index
        for index, line in enumerate(source)
        if "except subprocess.TimeoutExpired as exc:" in line
    )
    boundary_line = first_line + timeout_index + 1
    fired = False

    def trace_timeout_boundary(frame, event, _arg):
        nonlocal fired
        if (
            frame.f_code is function.__code__
            and event == "line"
            and frame.f_lineno == boundary_line
            and not fired
        ):
            fired = True
            fbref_pipeline_tasks.os.kill(
                fbref_pipeline_tasks.os.getpid(),
                fbref_pipeline_tasks.signal.SIGTERM,
            )
        return trace_timeout_boundary

    previous_trace = sys.gettrace()
    sys.settrace(trace_timeout_boundary)
    try:
        with pytest.raises(
            fbref_pipeline_tasks._LiveRunnerTermination
        ) as terminated:
            function(
                airflow_run_id="scheduled__timeout-boundary",
                dag_id="dag_ingest_fbref",
                worker_id="current-live",
                page_kinds=["competition"],
                run_type="current",
                request_limit=4096,
                byte_limit_mb=2048,
                shard_size=25,
            )
    finally:
        sys.settrace(previous_trace)

    assert fired is True
    assert terminated.value.code == 128 + fbref_pipeline_tasks.signal.SIGTERM
    assert calls == 2
    assert killed == [(7766, fbref_pipeline_tasks.signal.SIGTERM)]


@pytest.mark.unit
def test_live_waves_sigterm_during_handler_restore_is_not_lost(monkeypatch):
    previous_sigterm = fbref_pipeline_tasks.signal.getsignal(
        fbref_pipeline_tasks.signal.SIGTERM
    )

    class Process:
        pid = 7777
        returncode = 0

        def communicate(self, *, timeout=None):
            return 'FBREF_LIVE_WAVES_RESULT:{"batches": 1}\n', ""

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_process_group_exists",
        lambda _process_group_id: False,
    )
    real_signal = fbref_pipeline_tasks.signal.signal
    restore_hook_fired = False

    def signal_with_restore_hook(signum, handler):
        nonlocal restore_hook_fired
        if (
            signum == fbref_pipeline_tasks.signal.SIGTERM
            and handler is previous_sigterm
            and not restore_hook_fired
        ):
            restore_hook_fired = True
            installed = fbref_pipeline_tasks.signal.getsignal(signum)
            installed(signum, None)
        return real_signal(signum, handler)

    monkeypatch.setattr(
        fbref_pipeline_tasks.signal, "signal", signal_with_restore_hook
    )

    with pytest.raises(
        fbref_pipeline_tasks._LiveRunnerTermination
    ) as terminated:
        fbref_pipeline_tasks.run_fbref_live_waves(
            airflow_run_id="scheduled__restore-boundary",
            dag_id="dag_ingest_fbref",
            worker_id="current-live",
            page_kinds=["competition"],
            run_type="current",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
        )

    assert restore_hook_fired is True
    assert terminated.value.code == 128 + fbref_pipeline_tasks.signal.SIGTERM
    assert (
        fbref_pipeline_tasks.signal.getsignal(
            fbref_pipeline_tasks.signal.SIGTERM
        )
        is previous_sigterm
    )


@pytest.mark.unit
def test_live_waves_sigterm_during_spawn_reaps_the_returned_group(monkeypatch):
    previous_sigterm = fbref_pipeline_tasks.signal.getsignal(
        fbref_pipeline_tasks.signal.SIGTERM
    )

    class Process:
        pid = 8765
        returncode = None

        def communicate(self, *, timeout=None):
            assert timeout == (
                fbref_pipeline_tasks.LIVE_WAVES_TERMINATION_GRACE_SECONDS
            )
            return "spawn stdout", "spawn stderr"

    def popen(*args, **kwargs):
        fbref_pipeline_tasks.os.kill(
            fbref_pipeline_tasks.os.getpid(),
            fbref_pipeline_tasks.signal.SIGTERM,
        )
        return Process()

    monkeypatch.setattr(fbref_pipeline_tasks.subprocess, "Popen", popen)
    killed = []
    monkeypatch.setattr(
        fbref_pipeline_tasks.os,
        "killpg",
        lambda pid, sig: killed.append((pid, sig)),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: True,
    )

    with pytest.raises(
        fbref_pipeline_tasks._LiveRunnerTermination
    ) as terminated:
        fbref_pipeline_tasks.run_fbref_live_waves(
            airflow_run_id="scheduled__2026-07-12T06:00:00+00:00",
            dag_id="dag_ingest_fbref",
            worker_id="current-live",
            page_kinds=["competition"],
            run_type="current",
            request_limit=4096,
            byte_limit_mb=2048,
            shard_size=25,
        )

    assert terminated.value.code == 128 + fbref_pipeline_tasks.signal.SIGTERM
    assert killed == [(8765, fbref_pipeline_tasks.signal.SIGTERM)]
    assert (
        fbref_pipeline_tasks.signal.getsignal(
            fbref_pipeline_tasks.signal.SIGTERM
        )
        is previous_sigterm
    )


@pytest.mark.unit
def test_live_waves_sigterm_on_spawn_return_bytecode_reaps_group(monkeypatch):
    previous_sigterm = fbref_pipeline_tasks.signal.getsignal(
        fbref_pipeline_tasks.signal.SIGTERM
    )

    class Process:
        pid = 8790
        returncode = None

        def communicate(self, *, timeout=None):
            assert timeout == (
                fbref_pipeline_tasks.LIVE_WAVES_TERMINATION_GRACE_SECONDS
            )
            return "boundary stdout", "boundary stderr"

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda *args, **kwargs: Process(),
    )
    killed = []
    monkeypatch.setattr(
        fbref_pipeline_tasks.os,
        "killpg",
        lambda pid, sig: killed.append((pid, sig)),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: True,
    )

    function = fbref_pipeline_tasks.run_fbref_live_waves
    instructions = list(dis.get_instructions(function))
    spawn_load_index = next(
        index
        for index, instruction in enumerate(instructions)
        if instruction.argval == "_spawn_live_runner"
    )
    boundary_instruction = next(
        instruction
        for instruction in instructions[spawn_load_index + 1 :]
        if instruction.starts_line is not None
    )
    boundary_offset = boundary_instruction.offset
    boundary_line = boundary_instruction.starts_line
    assert any(
        entry.start <= boundary_offset < entry.end
        for entry in dis.Bytecode(function).exception_entries
    )

    fired = False

    def trace_boundary(frame, event, _arg):
        nonlocal fired
        if frame.f_code is function.__code__:
            if (
                event == "line"
                and frame.f_lineno == boundary_line
                and not fired
            ):
                fired = True
                fbref_pipeline_tasks.os.kill(
                    fbref_pipeline_tasks.os.getpid(),
                    fbref_pipeline_tasks.signal.SIGTERM,
                )
            return trace_boundary
        return None

    previous_trace = sys.gettrace()
    sys.settrace(trace_boundary)
    try:
        with pytest.raises(
            fbref_pipeline_tasks._LiveRunnerTermination
        ) as terminated:
            function(
                airflow_run_id="scheduled__2026-07-12T06:00:00+00:00",
                dag_id="dag_ingest_fbref",
                worker_id="current-live",
                page_kinds=["competition"],
                run_type="current",
                request_limit=4096,
                byte_limit_mb=2048,
                shard_size=25,
            )
    finally:
        sys.settrace(previous_trace)

    assert fired is True
    assert terminated.value.code == 128 + fbref_pipeline_tasks.signal.SIGTERM
    assert killed == [(8790, fbref_pipeline_tasks.signal.SIGTERM)]
    assert (
        fbref_pipeline_tasks.signal.getsignal(
            fbref_pipeline_tasks.signal.SIGTERM
        )
        is previous_sigterm
    )


@pytest.mark.unit
def test_process_group_cleanup_kills_descendants_after_leader_exit(monkeypatch):
    class Process:
        pid = 8876
        returncode = 0

        def poll(self):
            return 0

        def communicate(self, *, timeout=None):
            return "leader exited", ""

    killed = []
    monkeypatch.setattr(
        fbref_pipeline_tasks.os,
        "killpg",
        lambda pid, sig: killed.append((pid, sig)),
    )
    group_waits = iter((False, True))
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: next(group_waits),
    )

    output = fbref_pipeline_tasks._terminate_process_group(Process(), 8876)

    assert output == ("leader exited", "")
    assert killed == [
        (8876, fbref_pipeline_tasks.signal.SIGTERM),
        (8876, fbref_pipeline_tasks.signal.SIGKILL),
    ]


@pytest.mark.unit
def test_process_group_cleanup_fails_if_group_survives_sigkill(monkeypatch):
    class Process:
        pid = 8987
        returncode = 0

        def communicate(self, *, timeout=None):
            return "", ""

    monkeypatch.setattr(fbref_pipeline_tasks.os, "killpg", lambda *args: None)
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: False,
    )

    with pytest.raises(RuntimeError, match="survived SIGKILL grace"):
        fbref_pipeline_tasks._terminate_process_group(Process())


@pytest.mark.unit
def test_process_group_cleanup_does_not_hide_signal_permission_failure(
    monkeypatch,
):
    process = MagicMock(pid=9098)
    monkeypatch.setattr(
        fbref_pipeline_tasks.os,
        "killpg",
        MagicMock(side_effect=PermissionError("denied")),
    )

    with pytest.raises(RuntimeError, match="could not signal"):
        fbref_pipeline_tasks._terminate_process_group(process)

    process.communicate.assert_not_called()


@pytest.mark.unit
def test_process_group_cleanup_bounds_term_and_kill_waits(monkeypatch):
    timeouts = []

    class Process:
        pid = 6543
        returncode = None

        def communicate(self, *, timeout=None):
            timeouts.append(timeout)
            raise fbref_pipeline_tasks.subprocess.TimeoutExpired(
                cmd=["runner"],
                timeout=timeout,
                output=f"stdout-{timeout}",
                stderr=f"stderr-{timeout}",
            )

    killed = []
    monkeypatch.setattr(
        fbref_pipeline_tasks.os,
        "killpg",
        lambda pid, sig: killed.append((pid, sig)),
    )
    group_waits = iter((False, True))
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_wait_for_process_group_exit",
        lambda *args, **kwargs: next(group_waits),
    )

    stdout, stderr = fbref_pipeline_tasks._terminate_process_group(Process())

    assert timeouts == [
        fbref_pipeline_tasks.LIVE_WAVES_TERMINATION_GRACE_SECONDS,
        fbref_pipeline_tasks.LIVE_WAVES_KILL_GRACE_SECONDS,
    ]
    assert killed == [
        (6543, fbref_pipeline_tasks.signal.SIGTERM),
        (6543, fbref_pipeline_tasks.signal.SIGKILL),
    ]
    assert stdout == "stdout-10"
    assert stderr == "stderr-10"


def _nonpublishing_summary(*, stale_kind: str | None = None) -> dict:
    summary = _freshness_summary(stale_kind=stale_kind)
    summary["metadata"] = {
        "execution_mode": "history_nonpublishing",
        "publication_eligible": False,
    }
    return summary


@pytest.mark.unit
def test_initialize_backfill_records_nonpublishing_evidence(monkeypatch):
    """T1: непубликующая история оставляет доказательство в метаданных рана."""

    from scrapers.fbref.history import HistoryCampaign

    monkeypatch.setenv("FBREF_HISTORY_CONTROLLER_ENABLED", "1")
    store = MagicMock()
    store.get_run.return_value = None
    monkeypatch.setattr(fbref_pipeline_tasks, "_control_store", lambda: store)
    monkeypatch.setattr(HistoryCampaign, "has_timing", lambda self: True)
    pipeline = MagicMock()
    pipeline.initialize_run.return_value = (
        "22222222-2222-4222-8222-222222222222"
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    fbref_pipeline_tasks.initialize_fbref_run(
        airflow_run_id="manual__history",
        dag_id="dag_fbref_history_controller",
        run_type="backfill",
        publishing=False,
        shard_size=1,
    )

    evidence = pipeline.initialize_run.call_args.kwargs["execution_metadata"]
    assert evidence["execution_mode"] == "history_nonpublishing"
    assert evidence["publication_eligible"] is False
    assert evidence["bootstrap_only"] is False
    assert evidence["runtime_profile"] == "backfill"


@pytest.mark.unit
def test_initialize_backfill_default_publishing_is_rejected(monkeypatch):
    monkeypatch.setenv("FBREF_HISTORY_CONTROLLER_ENABLED", "1")
    with pytest.raises(ValueError, match="cannot publish"):
        fbref_pipeline_tasks.initialize_fbref_run(airflow_run_id="manual__history",
            dag_id="dag_fbref_history_controller",run_type="backfill",shard_size=1)


@pytest.mark.unit
@pytest.mark.parametrize("run_type", ["current", "replay"])
def test_nonpublishing_mode_is_refused_outside_backfill(monkeypatch, run_type):
    """T2: суточный ран и реплей не могут объявить себя непубликующими."""

    pipeline = MagicMock()
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    with pytest.raises(ValueError, match="only for backfill runs"):
        fbref_pipeline_tasks.initialize_fbref_run(
            airflow_run_id="scheduled__2026-08-13T06:00:00+00:00",
            dag_id="dag_ingest_fbref",
            run_type=run_type,
            publishing=False,
        )

    pipeline.initialize_run.assert_not_called()


@pytest.mark.unit
def test_freshness_gate_without_enforce_keeps_todays_hard_verdict(monkeypatch):
    """T3: enforce=None — поведение публикующего рана не изменилось."""

    from airflow.exceptions import AirflowFailException

    summary = _freshness_summary()
    summary["promotion_pending_match_count"] = 4
    control = MagicMock()
    control.get_run_summary.return_value = summary
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    with pytest.raises(
        AirflowFailException, match="promotion_pending_match_count=4"
    ):
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
            airflow_run_id="manual__backfill",
            dag_id="dag_backfill_fbref",
            run_type="backfill",
        )


@pytest.mark.unit
def test_freshness_gate_is_advisory_for_a_nonpublishing_run(monkeypatch):
    """T4: непубликующая история получает предупреждения вместо провала."""

    summary = _nonpublishing_summary(stale_kind="schedule")
    summary["promotion_pending_match_count"] = 4
    control = MagicMock()
    control.get_run_summary.return_value = summary
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    result = fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        airflow_run_id="manual__history",
        dag_id="dag_backfill_fbref",
        run_type="backfill",
        enforce=False,
    )

    assert result["status"] == "advisory"
    assert "promotion_pending_match_count=4" in result["warnings"]
    assert any(
        w.startswith("advisory:schedule:stale=1") for w in result["warnings"]
    )


@pytest.mark.unit
def test_advisory_freshness_is_refused_for_a_publishing_run(monkeypatch):
    """T5: обратная пломба — enforce=False не спасает публикующий ран."""

    summary = _freshness_summary(stale_kind="schedule")
    summary["metadata"] = {
        "execution_mode": "backfill",
        "publication_eligible": True,
    }
    control = MagicMock()
    control.get_run_summary.return_value = summary
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    with pytest.raises(RuntimeError, match="refused for a publishing run"):
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
            airflow_run_id="manual__history",
            dag_id="dag_backfill_fbref",
            run_type="backfill",
            enforce=False,
        )


@pytest.mark.unit
def test_advisory_freshness_requires_execution_mode_evidence(monkeypatch):
    """T6: ран без метаданных режима удерживает жёсткий гейт."""

    control = MagicMock()
    control.get_run_summary.return_value = _freshness_summary(
        stale_kind="schedule"
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    with pytest.raises(RuntimeError, match="execution-mode evidence"):
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
            airflow_run_id="manual__history",
            dag_id="dag_backfill_fbref",
            run_type="backfill",
            enforce=False,
        )


@pytest.mark.unit
def test_historical_pending_matches_are_never_a_gate(monkeypatch):
    """T7: исторический долг — метрика кампании, а не провал суточного рана."""

    summary = _freshness_summary()
    summary["promotion_pending_match_count"] = 0
    summary["historical_pending_match_count"] = 400
    control = MagicMock()
    control.get_run_summary.return_value = summary
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    result = fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        airflow_run_id="manual__backfill",
        dag_id="dag_backfill_fbref",
        run_type="backfill",
    )

    assert result["status"] == "passed"
    assert "historical_pending_match_count=400" in result["warnings"]


@pytest.mark.unit
def test_history_window_guard_refuses_a_run_that_would_reach_0600z():
    """T8: проекция рана не имеет права дожить до суточного окна."""

    from airflow.exceptions import AirflowFailException

    with pytest.raises(AirflowFailException, match="next ingest window"):
        fbref_pipeline_tasks.guard_fbref_history_window(
            max_batches=8,
            shard_size=1,
            now=datetime(2026, 8, 13, 5, 30, tzinfo=timezone.utc),
        )


@pytest.mark.unit
def test_history_window_guard_passes_a_small_evening_run():
    """T8: маленький вечерний ран проходит и объясняет свою проекцию."""

    verdict = fbref_pipeline_tasks.guard_fbref_history_window(
        max_batches=4,
        shard_size=1,
        now=datetime(2026, 8, 12, 22, 30, tzinfo=timezone.utc),
    )

    assert verdict["pages"] == 4
    # Fetch + parse: 30 минут накладных + 4 × 180 секунд.
    assert verdict["projected_minutes"] == 42
    # Next current window after 22:30 UTC is 06:00 UTC next day (-15m -> 05:45 UTC).
    assert verdict["deadline"] == "2026-08-13T05:45:00+00:00"


@pytest.mark.unit
def test_history_window_guard_margin_is_the_decisive_minute():
    """T8: граница margin_minutes считается ровно, без люфта."""

    from airflow.exceptions import AirflowFailException

    kwargs = {
        "max_batches": 1,
        "shard_size": 1,
        "domain_interval_seconds": 6.1,
        "overhead_minutes": 0,
        "margin_minutes": 45,
    }
    passing = fbref_pipeline_tasks.guard_fbref_history_window(
        now=datetime(2026, 8, 13, 5, 12, tzinfo=timezone.utc), **kwargs
    )
    assert passing["projected_minutes"] == 3

    with pytest.raises(AirflowFailException):
        fbref_pipeline_tasks.guard_fbref_history_window(
            now=datetime(2026, 8, 13, 5, 12, 1, tzinfo=timezone.utc), **kwargs
        )


@pytest.mark.unit
@pytest.mark.parametrize(
    ("publish", "expected"),
    [
        (True, "export_publication_scope"),
        (False, "release_publication_lock"),
        ("false", "release_publication_lock"),
    ],
)
def test_backfill_publication_branch_routes_by_publish_flag(publish, expected):
    """T10: ветка публикации читает publish как булево, включая шаблон."""

    assert (
        fbref_pipeline_tasks.choose_fbref_backfill_publication_path(
            publish=publish
        )
        == expected
    )


def _nonpublishing_finalizer_dag_run(*, validate_state="success"):
    return SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(task_id="acquire_publication_lock", state="success"),
            SimpleNamespace(task_id="validate_run", state=validate_state),
            SimpleNamespace(task_id="choose_publication_path", state="success"),
            SimpleNamespace(task_id="export_publication_scope", state="skipped"),
        ]
    )


@pytest.mark.unit
def test_finalizer_releases_a_nonpublishing_run_without_painting_it_red(
    monkeypatch,
):
    """Непубликующая история освобождает lock без downstream export."""

    release = MagicMock(return_value={"released": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    control = MagicMock()
    control.get_run.return_value = {
        "metadata": {
            "execution_mode": "history_nonpublishing",
            "publication_eligible": False,
        }
    }
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    result = fbref_pipeline_tasks.finalize_fbref_publication_lock(
        airflow_run_id="manual__history",
        dag_id="dag_backfill_fbref",
        dag_run=_nonpublishing_finalizer_dag_run(),
    )

    assert result["status"] == "released_after_nonpublishing_run"
    assert result["publishing"] is False
    release.assert_called_once()


@pytest.mark.unit
def test_finalizer_refuses_the_nonpublishing_path_for_a_publishing_run(
    monkeypatch,
):
    """Ветку выбирает шаблон, а доказательство — метаданные: fail-closed."""

    release = MagicMock(return_value={"released": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    control = MagicMock()
    control.get_run.return_value = {
        "metadata": {
            "execution_mode": "backfill",
            "publication_eligible": True,
        }
    }
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    with pytest.raises(RuntimeError, match="refused for a publishing run"):
        fbref_pipeline_tasks.finalize_fbref_publication_lock(
            airflow_run_id="manual__history",
            dag_id="dag_backfill_fbref",
            dag_run=_nonpublishing_finalizer_dag_run(),
        )

    release.assert_not_called()


@pytest.mark.unit
def test_finalizer_keeps_a_nonpublishing_run_red_when_validation_failed(
    monkeypatch,
):
    """Замок отпущен, но провал validate_run остаётся провалом."""

    from airflow.exceptions import AirflowException

    release = MagicMock(return_value={"released": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    control = MagicMock()
    control.get_run.return_value = {
        "metadata": {
            "execution_mode": "history_nonpublishing",
            "publication_eligible": False,
        }
    }
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    with pytest.raises(AirflowException, match="validate_run=failed"):
        fbref_pipeline_tasks.finalize_fbref_publication_lock(
            airflow_run_id="manual__history",
            dag_id="dag_backfill_fbref",
            dag_run=_nonpublishing_finalizer_dag_run(validate_state="failed"),
        )

    release.assert_called_once()


@pytest.mark.unit
@pytest.mark.parametrize("hour", [6, 18])
@pytest.mark.parametrize("offset_seconds", [0, 60, 10800, 16199])
def test_history_guard_blocks_active_reserved_windows(hour, offset_seconds):
    from datetime import timedelta
    from airflow.exceptions import AirflowFailException

    start = datetime(2026, 10, 1, hour, tzinfo=timezone.utc)
    with pytest.raises(AirflowFailException, match="reserved ingest window"):
        fbref_pipeline_tasks.guard_fbref_history_window(
            max_batches=1, shard_size=1, overhead_minutes=0,
            now=start + timedelta(seconds=offset_seconds),
        )


@pytest.mark.unit
@pytest.mark.parametrize("hour", [6, 18])
def test_history_guard_opens_at_small_reservation_end(hour):
    from datetime import timedelta

    start = datetime(2026, 10, 1, hour, tzinfo=timezone.utc)
    verdict = fbref_pipeline_tasks.guard_fbref_history_window(
        max_batches=1, shard_size=1, overhead_minutes=0,
        now=start + timedelta(hours=4, minutes=30),
    )
    assert verdict["ingest_window_start"] == (start + timedelta(hours=12)).isoformat()
    assert verdict["deadline"] == (start + timedelta(hours=11, minutes=45)).isoformat()


@pytest.mark.unit
@pytest.mark.parametrize("at", ["2026-10-01T18:00:00+00:00", "2026-10-01T22:29:59+00:00"])
def test_history_guard_blocks_evening_window_boundaries(at):
    from airflow.exceptions import AirflowFailException

    with pytest.raises(AirflowFailException, match="reserved ingest window"):
        fbref_pipeline_tasks.guard_fbref_history_window(
            max_batches=1, shard_size=1, overhead_minutes=0,
            now=datetime.fromisoformat(at),
        )


@pytest.mark.unit
@pytest.mark.parametrize("hour", [6, 18])
def test_history_guard_next_window_deadline_exact_boundary(hour):
    from datetime import timedelta
    from airflow.exceptions import AirflowFailException

    start = datetime(2026, 10, 1, hour, tzinfo=timezone.utc)
    last_start = start + timedelta(hours=11, minutes=42)
    kwargs = dict(max_batches=1, shard_size=1, overhead_minutes=0)
    verdict = fbref_pipeline_tasks.guard_fbref_history_window(now=last_start, **kwargs)
    assert verdict["projected_end"] == verdict["deadline"]
    with pytest.raises(AirflowFailException, match="next ingest window"):
        fbref_pipeline_tasks.guard_fbref_history_window(
            now=last_start + timedelta(seconds=1), **kwargs
        )


@pytest.mark.unit
def test_history_guard_normalizes_utc_and_rolls_day():
    verdict = fbref_pipeline_tasks.guard_fbref_history_window(
        max_batches=1, shard_size=1, overhead_minutes=0,
        now=datetime.fromisoformat("2026-10-02T00:30:00+02:00"),
    )
    assert verdict["ingest_window_start"] == "2026-10-02T06:00:00+00:00"
    assert verdict["deadline"] == "2026-10-02T05:45:00+00:00"


@pytest.mark.unit
def test_1325_squad_freshness_is_optional_but_enforced_when_present(monkeypatch):
    from airflow.exceptions import AirflowFailException
    summary = _freshness_summary()
    squad = {"sla_seconds": 28*86400, "total_targets": 0, "fresh_targets": 0,
             "stale_targets": 0, "never_fetched_targets": 0,
             "aged_targets": 0, "stale_never_fetched_targets": 0}
    summary["freshness_by_page_kind"]["squad"] = squad
    control = MagicMock()
    control.get_run_summary.return_value = summary
    monkeypatch.setattr(fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control))
    assert "squad" in fbref_pipeline_tasks.FBREF_PUBLICATION_CURRENT_PAGE_KINDS
    assert fbref_pipeline_tasks.FBREF_CURRENT_SCOPE_FRESHNESS_HOURS["squad"] == 28*24
    assert fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        run_type="backfill", airflow_run_id="test1325", dag_id="dag_backfill_fbref"
    )["status"] == "passed"
    # The strict historical gate rejects real aged squad evidence.
    squad.update(total_targets=1, stale_targets=1, aged_targets=1)
    with pytest.raises(AirflowFailException, match="squad"):
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(run_type="backfill", airflow_run_id="test1325", dag_id="dag_backfill_fbref")


@pytest.mark.parametrize('campaign', [False, True])
def test_backfill_seed_runs_schedule_recovery_outside_exact_campaign(monkeypatch, campaign):
    metadata = {'history_campaign': 'saved', 'history_seasons': []} if campaign else {}
    control = MagicMock()
    control.get_run.return_value = {'metadata': metadata}
    pipeline = MagicMock()
    pipeline.recover_all_schedule_discovery.return_value = {'results': [{'reason': 'schedule_queued'}]}
    pipeline.seed_historical_seasons.return_value = {'seeded': 1}
    monkeypatch.setattr(fbref_pipeline_tasks, '_control_store', lambda: control)
    monkeypatch.setattr(fbref_pipeline_tasks, '_pipeline', lambda: pipeline)
    result = fbref_pipeline_tasks.seed_fbref_historical_seasons(
        airflow_run_id='manual__recovery', dag_id='dag_backfill_fbref',
    )
    if campaign:
        pipeline.recover_all_schedule_discovery.assert_not_called()
        assert pipeline.seed_historical_seasons.call_args.kwargs['seasons'] == []
    else:
        assert [call[0] for call in pipeline.mock_calls] == [
            'recover_all_schedule_discovery', 'seed_historical_seasons', 'close',
        ]
        assert result['schedule_recovery']['results'][0]['reason'] == 'schedule_queued'


def test_history_campaign_repairs_schedules_before_completion_and_cohort_selection(monkeypatch):
    from scrapers.fbref.history import HistoryCampaign

    control = MagicMock()
    pipeline = MagicMock()
    events = []
    selected = [{'competition_id': '9', 'season_id': '2024-2025'}]
    pipeline.recover_all_schedule_discovery.side_effect = lambda: events.append('repair') or {'results': []}

    def reconcile(self):
        # A completed root must gain its missing schedule before closure is derived.
        assert events == ['repair']
        events.append('reconcile')

    def select(self, run_id):
        assert events == ['repair', 'reconcile']
        events.append('select')
        return selected

    monkeypatch.setattr(fbref_pipeline_tasks, '_control_store', lambda: control)
    monkeypatch.setattr(fbref_pipeline_tasks, '_pipeline', lambda: pipeline)
    monkeypatch.setattr(HistoryCampaign, 'reconcile', reconcile)
    monkeypatch.setattr(HistoryCampaign, 'select', select)
    monkeypatch.setattr(HistoryCampaign, 'summary', lambda self: {'campaign_id': 'saved'})
    result = fbref_pipeline_tasks.prepare_fbref_history_campaign(
        airflow_run_id='manual__history', dag_id='dag_fbref_history_controller',
    )
    assert result['selected'] == selected
    assert result['schedule_recovery'] == {'results': []}
    pipeline.seed_historical_seasons.assert_not_called()


def _reparse_pipeline(monkeypatch, *waves, window_seconds=3 * 3600):
    results = []
    for wave in waves:
        result = MagicMock()
        result.as_dict.return_value = wave
        results.append(result)
    pipeline = MagicMock()
    pipeline.reparse_version_lag_wave.side_effect = results
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "fbref_reparse_stop_at",
        lambda now, **_: now + timedelta(seconds=window_seconds),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "fbref_reparse_night_slot_enabled", lambda: False
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_fbref_reparse_must_yield", lambda night: False
    )
    return pipeline


def _drain_reparse():
    return fbref_pipeline_tasks.drain_fbref_reparse(
        airflow_run_id="scheduled__reparse",
        dag_id="dag_reparse_fbref",
        page_kinds=["match"],
        shard_size=25,
    )


@pytest.mark.unit
def test_reparse_drain_runs_groups_until_drained_without_transport(
    monkeypatch,
):
    pipeline = _reparse_pipeline(
        monkeypatch,
        {"cohort_size": 100, "claimed": 100, "parsed": 100},
        {"cohort_size": 40, "claimed": 40, "parsed": 39, "dead_lettered": 1},
        {"cohort_size": 0, "claimed": 0, "parsed": 0},
    )

    result = _drain_reparse()

    assert result["status"] == "drained"
    assert result["waves"] == 2
    assert result["parsed"] == 139
    settings = pipeline.reparse_version_lag_wave.call_args.kwargs["settings"]
    assert (settings.run_type, settings.request_limit, settings.byte_limit) == (
        "replay", 0, 0
    )
    pipeline.fetch_wave.assert_not_called()
    pipeline.run_live_waves.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("wave", "status"),
    [
        ({"cohort_size": 5, "claimed": 0, "parsed": 0}, "stalled"),
        ({"cohort_size": 5, "claimed": 1, "parsed": 1, "budget_returned": 4},
         "window_closed"),
    ],
)
def test_reparse_drain_stops_on_stall_or_deadline(monkeypatch, wave, status):
    pipeline = _reparse_pipeline(monkeypatch, wave)

    assert _drain_reparse()["status"] == status
    assert pipeline.reparse_version_lag_wave.call_count == 1


@pytest.mark.unit
def test_reparse_drain_does_nothing_when_no_window_remains(monkeypatch):
    pipeline = _reparse_pipeline(monkeypatch, window_seconds=0)

    result = _drain_reparse()

    assert result["status"] == "window_closed"
    assert result["waves"] == 0
    pipeline.reparse_version_lag_wave.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("now", "stop"),
    [
        # Current at 06:00 queues first: no work in its first 30 minutes.
        ("06:10", "06:10"),
        # Night gap (01:00): capped at 2 h before 06:00 current.
        ("01:00", "03:00"),
        # Stops 45 min before the 14:30 history slice.
        ("12:30", "13:45"),
        # Inside the 14:30 history admission window.
        ("14:40", "14:40"),
        # Stops 45 min before the 06:00 current window.
        ("05:00", "05:15"),
        ("05:30", "05:30"),
        # Evening before 22:30 history slice: 45 min margin -> 21:45.
        ("21:00", "21:45"),
    ],
)
def test_reparse_stop_yields_to_current_and_history_windows(now, stop):
    day = datetime(2026, 11, 3, tzinfo=timezone.utc)

    def at(clock):
        hours, minutes = map(int, clock.split(":"))
        return day + timedelta(hours=hours, minutes=minutes)

    assert fbref_pipeline_tasks.fbref_reparse_stop_at(at(now)) == at(stop)


@pytest.mark.unit
def test_initialize_version_reparse_records_its_own_execution_mode(
    monkeypatch,
):
    pipeline = MagicMock()
    pipeline.initialize_run.return_value = (
        "22222222-2222-4222-8222-222222222222"
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )

    fbref_pipeline_tasks.initialize_fbref_run(
        airflow_run_id="scheduled__reparse",
        dag_id="dag_reparse_fbref",
        run_type="replay",
        request_limit=0,
        byte_limit_mb=0,
        shard_size=25,
        version_reparse=True,
    )

    evidence = pipeline.initialize_run.call_args.kwargs["execution_metadata"]
    assert evidence["execution_mode"] == "version_reparse"
    assert pipeline.initialize_run.call_args.kwargs["settings"].run_type == (
        "replay"
    )
    with pytest.raises(ValueError, match="requires run_type=replay"):
        fbref_pipeline_tasks.initialize_fbref_run(
            airflow_run_id="scheduled__reparse",
            dag_id="dag_ingest_fbref",
            run_type="current",
            version_reparse=True,
        )


def _states(**states):
    return SimpleNamespace(
        get_task_instances=lambda: [
            SimpleNamespace(task_id=task_id, state=state)
            for task_id, state in states.items()
        ]
    )


@pytest.mark.unit
def test_reparse_finalizer_aborts_a_run_that_yielded_the_lock(monkeypatch):
    abort = MagicMock(return_value={"status": "failed"})
    release = MagicMock()
    monkeypatch.setattr(fbref_pipeline_tasks, "abort_fbref_run", abort)
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )

    result = fbref_pipeline_tasks.finalize_fbref_reparse_lock(
        airflow_run_id="scheduled__reparse",
        dag_id="dag_reparse_fbref",
        dag_run=_states(acquire_publication_lock="skipped"),
    )

    assert result == {"released": False, "status": "not_acquired"}
    abort.assert_called_once()
    release.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize(("validate", "fails"), [("success", False),
                                                  ("failed", True)])
def test_reparse_finalizer_releases_and_reports_validation(
    monkeypatch, validate, fails
):
    from airflow.exceptions import AirflowException

    release = MagicMock(return_value={"released": True})
    monkeypatch.setattr(
        fbref_pipeline_tasks, "release_fbref_publication_lock", release
    )
    run = _states(acquire_publication_lock="success", validate_run=validate)

    if fails:
        with pytest.raises(AirflowException, match="validate_run=failed"):
            fbref_pipeline_tasks.finalize_fbref_reparse_lock(
                airflow_run_id="scheduled__reparse",
                dag_id="dag_reparse_fbref",
                dag_run=run,
            )
    else:
        assert fbref_pipeline_tasks.finalize_fbref_reparse_lock(
            airflow_run_id="scheduled__reparse",
            dag_id="dag_reparse_fbref",
            dag_run=run,
        )["status"] == "released_after_version_reparse"
    release.assert_called_once()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("window_minutes", "groups"),
    [
        # Below the 70-minute first-group estimate: nothing is claimed.
        (50, 0),
        # Groups take 30 min, but the estimate never drops below 70 min
        # (R2-2): 70 min left after the first group -> no second one.
        (100, 1),
        # 100 min left after the first group -> a second one; then 70 -> no.
        (130, 2),
    ],
)
def test_reparse_drain_starts_a_group_only_if_it_fits_before_stop(
    monkeypatch, window_minutes, groups
):
    clock = {"now": 1000.0}
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "time",
        SimpleNamespace(monotonic=lambda: clock["now"]),
    )

    def group(*_args, **_kwargs):
        clock["now"] += 30 * 60
        result = MagicMock()
        result.as_dict.return_value = {
            "cohort_size": 100, "claimed": 100, "parsed": 100,
        }
        return result

    pipeline = _reparse_pipeline(monkeypatch, window_seconds=window_minutes * 60)
    pipeline.reparse_version_lag_wave.side_effect = group

    result = _drain_reparse()

    assert pipeline.reparse_version_lag_wave.call_count == groups
    assert result["status"] == "window_closed"


def _night_slot(
    monkeypatch, *, variable="1", lagging=1, error=None, paused=False
):
    import airflow.models
    from airflow.models import Variable

    dag_model = SimpleNamespace(
        get_dagmodel=lambda dag_id: (
            SimpleNamespace(is_paused=paused)
            if dag_id == "dag_reparse_fbref" else None
        )
    )
    monkeypatch.setattr(airflow.models, "DagModel", dag_model, raising=False)

    store = MagicMock()
    if error is not None:
        store.list_version_lagging_fetches.side_effect = error
    else:
        store.list_version_lagging_fetches.return_value = [{}] * lagging
    monkeypatch.setattr(fbref_pipeline_tasks, "_control_store", lambda: store)
    monkeypatch.setattr(
        Variable, "get", staticmethod(lambda name, default_var=None: variable)
    )
    return store


def _slot(hour, run_type="scheduled"):
    return {
        "dag_run": SimpleNamespace(run_type=run_type),
        "data_interval_end": datetime(2026, 11, 6, hour, tzinfo=timezone.utc),
    }


@pytest.mark.unit
def test_night_slot_is_handed_to_reparse_while_lag_remains(monkeypatch):
    store = _night_slot(monkeypatch)

    assert fbref_pipeline_tasks.collect_fbref_current_slot(**_slot(0)) is False
    call = store.list_version_lagging_fetches.call_args.kwargs
    assert call["limit"] == 1
    assert call["page_kinds"] == fbref_pipeline_tasks.FBREF_REPARSE_PAGE_KINDS


@pytest.mark.unit
@pytest.mark.parametrize(
    ("kwargs", "slot"),
    [
        ({"variable": "0"}, _slot(0)),
        ({}, _slot(6)),
        ({}, _slot(0, run_type="manual")),
        ({"lagging": 0}, _slot(0)),
        ({"error": RuntimeError("control down")}, _slot(0)),
        ({"paused": True}, _slot(0)),
    ],
    ids=["variable_off", "other_slot", "manual_run", "no_lag", "check_error",
         "reparse_paused"],
)
def test_current_slot_collects_unless_every_condition_holds(
    monkeypatch, kwargs, slot
):
    _night_slot(monkeypatch, **kwargs)

    assert fbref_pipeline_tasks.collect_fbref_current_slot(**slot) is True


@pytest.mark.unit
def test_reparse_stop_respects_night_slot_and_current_boundaries():
    day = datetime(2026, 11, 3, tzinfo=timezone.utc)
    stop = fbref_pipeline_tasks.fbref_reparse_stop_at

    # 06:10 is a current start grace, even with night_slot=True.
    assert stop(day + timedelta(hours=6, minutes=10)) == day + timedelta(hours=6, minutes=10)
    # 00:10 with night_slot=True gets the full 2h cap (or night_max_seconds when provided).
    assert stop(day + timedelta(minutes=10), night_slot=True) == (
        day + timedelta(hours=2, minutes=10)
    )
    assert stop(day + timedelta(minutes=10), night_slot=True, night_max_seconds=9900) == (
        day + timedelta(minutes=10, seconds=9900)
    )
    # 23:00: next boundary is 06:00 current (-45m -> 05:15), capped at 2 h.
    assert stop(day + timedelta(hours=23), night_slot=True) == (
        day + timedelta(days=1, hours=1)
    )
    # The 06:00 current window stays a boundary too.
    assert stop(day + timedelta(hours=5), night_slot=True) == (
        day + timedelta(hours=5, minutes=15)
    )


@pytest.mark.unit
def test_reparse_drain_passes_the_night_slot_into_stop_at(monkeypatch):
    seen = {}
    _reparse_pipeline(monkeypatch)
    monkeypatch.setattr(
        fbref_pipeline_tasks, "fbref_reparse_night_slot_enabled", lambda: True
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "fbref_reparse_stop_at",
        lambda now, *, night_slot, **_: (
            seen.setdefault("night", night_slot) and now
        ),
    )

    _drain_reparse()

    assert seen == {"night": True}


@pytest.mark.unit
def test_handed_over_night_is_used_whole_by_chained_reparse_runs(monkeypatch):
    """Lock free from 22:55 UTC: no group ends past 03:45, night is used.

    30-min groups under the 70-min floor (R2-2): 23:00-01:00 and
    01:08-02:38, 3 h 30 min.  Each run end leaves up to 70 min unclaimed.
    """

    from dags import dag_reparse_fbref  # noqa: F401 - TTL comes from the DAG
    import dag_reparse_fbref as reparse_dag

    start = datetime(2026, 11, 5, 22, 55, tzinfo=timezone.utc)
    stop = datetime(2026, 11, 6, 5, 15, tzinfo=timezone.utc)
    clock = {"now": start}

    class FakeDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock["now"]

    def advance(minutes):
        clock["now"] += timedelta(minutes=minutes)

    monkeypatch.setattr(fbref_pipeline_tasks, "datetime", FakeDatetime)
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "time",
        SimpleNamespace(monotonic=lambda: clock["now"].timestamp()),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "fbref_reparse_night_slot_enabled", lambda: True
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "wait_fbref_publication_lock", lambda **_: True
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_fbref_reparse_must_yield", lambda night: False
    )
    groups = []

    def group(*_args, **_kwargs):
        began = clock["now"]
        advance(30)
        groups.append((began, clock["now"]))
        result = MagicMock()
        result.as_dict.return_value = {
            "cohort_size": 100, "claimed": 100, "parsed": 100,
        }
        return result

    pipeline = MagicMock()
    pipeline.reparse_version_lag_wave.side_effect = group
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_pipeline", MagicMock(return_value=pipeline)
    )
    ttl = reparse_dag.REPARSE_LOCK_TTL_SECONDS
    run_started = clock["now"]
    while clock["now"] < stop:
        advance(3)  # readiness + initialize
        waited = 0
        while not fbref_pipeline_tasks.wait_fbref_reparse_lock(
            airflow_run_id="r", dag_id="dag_reparse_fbref", ttl_seconds=ttl
        ) and waited < reparse_dag.REPARSE_LOCK_WAIT_SECONDS // 60:
            advance(1)
            waited += 1
        if waited < reparse_dag.REPARSE_LOCK_WAIT_SECONDS // 60:
            fbref_pipeline_tasks.drain_fbref_reparse(
                airflow_run_id="r",
                dag_id="dag_reparse_fbref",
                page_kinds=["match"],
                shard_size=25,
                lock_ttl_seconds=ttl,
            )
        # else: the soft-failing sensor gives the run up.
        advance(5)  # validate + release
        # max_active_runs=1: a :40 tick missed while running starts at once.
        next_tick = run_started.replace(minute=40, second=0)
        while next_tick <= run_started:
            next_tick += timedelta(hours=1)
        if clock["now"] < next_tick:
            clock["now"] = next_tick
        run_started = clock["now"]

    worked = sum((end - began for began, end in groups), timedelta())
    assert worked >= timedelta(hours=3, minutes=30)
    assert all(end <= stop for _began, end in groups)
    # Each run (groups back to back) stays within the lock TTL less 15 min.
    runs = [[groups[0]]]
    for previous, current in zip(groups, groups[1:]):
        if current[0] == previous[1]:
            runs[-1].append(current)
        else:
            runs.append([current])
    assert len(runs) == 3
    assert all(
        run[-1][1] - run[0][0] <= timedelta(seconds=ttl - 15 * 60)
        for run in runs
    )


@pytest.mark.unit
def test_reparse_lock_wait_is_unchanged_without_the_night_slot(monkeypatch):
    monkeypatch.setattr(
        fbref_pipeline_tasks, "fbref_reparse_night_slot_enabled", lambda: False
    )
    wait = MagicMock(return_value=True)
    monkeypatch.setattr(fbref_pipeline_tasks, "wait_fbref_publication_lock", wait)

    assert fbref_pipeline_tasks.wait_fbref_reparse_lock(
        airflow_run_id="r", dag_id="dag_reparse_fbref", ttl_seconds=10800
    ) is True
    wait.assert_called_once()
    day = datetime(2026, 11, 3, tzinfo=timezone.utc)
    # Off the night slot the 2 h cap stays even with a TTL given.
    assert fbref_pipeline_tasks.fbref_reparse_stop_at(
        day + timedelta(hours=23), night_max_seconds=9900
    ) == day + timedelta(days=1, hours=1)
    assert fbref_pipeline_tasks.fbref_reparse_stop_at(
        day + timedelta(hours=1), night_max_seconds=9900
    ) == day + timedelta(hours=3)


def _timed_groups(monkeypatch, durations, *, window_minutes=300):
    clock = {"now": 1000.0}
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "time",
        SimpleNamespace(monotonic=lambda: clock["now"]),
    )
    pending = list(durations)

    def group(*_args, **_kwargs):
        clock["now"] += pending.pop(0) * 60
        result = MagicMock()
        result.as_dict.return_value = {
            "cohort_size": 100, "claimed": 100, "parsed": 100,
        }
        return result

    pipeline = _reparse_pipeline(monkeypatch, window_seconds=window_minutes * 60)
    pipeline.reparse_version_lag_wave.side_effect = group
    return pipeline


@pytest.mark.unit
def test_reparse_estimate_keeps_the_slowest_group_not_the_last(monkeypatch):
    """R2-2: a fast generic group must not license a 70-min match group."""

    # 80-min group, then a 5-min one with 80 min left: the last (5) or the
    # floor (70) would start a third group; the slowest (80) does not.
    pipeline = _timed_groups(monkeypatch, [80, 5, 5], window_minutes=165)

    _drain_reparse()

    assert pipeline.reparse_version_lag_wave.call_count == 2


@pytest.mark.unit
@pytest.mark.parametrize(
    ("waiter", "night_at_start", "night_now", "groups"),
    [
        (True, False, False, 1),
        (False, True, False, 1),
        (False, True, True, 4),
        (False, False, False, 4),
    ],
    ids=["current_queued", "slot_switched_off", "slot_still_on", "day"],
)
def test_reparse_yields_between_groups_to_current_or_a_withdrawn_slot(
    monkeypatch, waiter, night_at_start, night_now, groups
):
    """R2-1: the 'slot is ours' decision is re-checked before each group."""

    must_yield = fbref_pipeline_tasks._fbref_reparse_must_yield
    pipeline = _timed_groups(monkeypatch, [10] * 5, window_minutes=110)
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_fbref_reparse_must_yield", must_yield
    )
    store = MagicMock()
    store.current_publication_waiter_pending.return_value = waiter
    monkeypatch.setattr(fbref_pipeline_tasks, "_control_store", lambda: store)
    dag_run = MagicMock()
    dag_run.find.return_value = []
    monkeypatch.setattr(
        sys.modules["airflow.models"], "DagRun", dag_run, raising=False
    )
    answers = iter([night_at_start] + [night_now] * 10)
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "fbref_reparse_night_slot_enabled",
        lambda: next(answers),
    )

    result = _drain_reparse()

    assert pipeline.reparse_version_lag_wave.call_count == groups
    if groups == 1:
        assert result["status"] == "yielded"


@pytest.mark.unit
def test_reparse_yields_to_running_current_waiting_for_pool(monkeypatch):
    """A running current can wait for the pool before it queues for the lock."""

    must_yield = fbref_pipeline_tasks._fbref_reparse_must_yield
    pipeline = _timed_groups(monkeypatch, [10] * 5, window_minutes=110)
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_fbref_reparse_must_yield", must_yield
    )
    store = MagicMock()
    store.current_publication_waiter_pending.return_value = False
    monkeypatch.setattr(fbref_pipeline_tasks, "_control_store", lambda: store)
    dag_run = MagicMock()
    dag_run.find.return_value = [MagicMock()]
    monkeypatch.setattr(
        sys.modules["airflow.models"], "DagRun", dag_run, raising=False
    )

    result = _drain_reparse()

    assert result["status"] == "yielded"
    assert pipeline.reparse_version_lag_wave.call_count == 1
    dag_run.find.assert_called_once_with(
        dag_id="dag_ingest_fbref", state="running"
    )
    store.current_publication_waiter_pending.assert_not_called()


@pytest.mark.unit
def test_current_waiter_query_reads_only_running_current_runs():
    from tests.unit.scrapers.test_fbref_control_store_v8 import make_store

    captured = {}

    def handler(sql, params):
        captured["sql"], captured["params"] = sql, params
        return [{"?column?": 1}], 1

    store, _ = make_store(handler)

    assert store.current_publication_waiter_pending() is True
    assert "queued_run.status = 'running'" in captured["sql"]
    assert "queued_run.run_type = 'current'" in captured["sql"]
    assert captured["params"] == ("fbref",)


@pytest.mark.unit
def test_fbref_pipeline_close_and_task_wrappers_close_trino_managers(monkeypatch):
    from types import SimpleNamespace
    from scrapers.fbref.pipeline import FBrefPipeline

    shared_mgr = SimpleNamespace(close=MagicMock())
    other_mgr = SimpleNamespace(close=MagicMock())
    pipe = FBrefPipeline(
        control=MagicMock(),
        raw_store=MagicMock(),
        generic_writer=SimpleNamespace(manager=shared_mgr),
        typed_adapter=SimpleNamespace(writer=SimpleNamespace(manager=shared_mgr)),
    )
    fbref_pipeline_tasks.close_fbref_pipeline(pipe)
    shared_mgr.close.assert_called_once()

    pipe2 = FBrefPipeline(
        control=MagicMock(),
        raw_store=MagicMock(),
        generic_writer=SimpleNamespace(manager=shared_mgr),
        typed_adapter=SimpleNamespace(writer=SimpleNamespace(manager=other_mgr)),
    )
    with fbref_pipeline_tasks.managed_fbref_pipeline(pipe2):
        pass
    assert shared_mgr.close.call_count == 2
    other_mgr.close.assert_called_once()

    closed = {"count": 0}
    fake_pipe = SimpleNamespace(
        parse_wave=MagicMock(side_effect=RuntimeError("boom")),
        close=lambda: closed.__setitem__("count", closed["count"] + 1),
    )
    monkeypatch.setattr(fbref_pipeline_tasks, "_pipeline", lambda: fake_pipe)
    with pytest.raises(RuntimeError, match="boom"):
        fbref_pipeline_tasks.parse_fbref_wave(
            airflow_run_id="manual__1",
            dag_id="dag_ingest_fbref",
            page_kinds=["match"],
            run_type="current",
        )
    assert closed["count"] == 1


@pytest.mark.unit
def test_history_controller_advisory_freshness_skips_heavy_get_run_summary(monkeypatch):
    control = MagicMock()
    control.get_run.return_value = {
        "metadata": {
            "execution_mode": "history_nonpublishing",
            "publication_eligible": False,
        }
    }
    control.get_run_summary.side_effect = AssertionError(
        "advisory history check must not call get_run_summary"
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )
    res = fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        airflow_run_id="scheduled__2026-12-30T14:30:00+00:00",
        dag_id="dag_fbref_history_controller",
        run_type="backfill",
        enforce=False,
    )
    assert res["status"] == "advisory"
    control.get_run_summary.assert_not_called()

    control.get_run.return_value = {
        "metadata": {"execution_mode": "backfill", "publication_eligible": True}
    }
    with pytest.raises(RuntimeError, match="refused for a publishing run"):
        fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
            airflow_run_id="scheduled__2026-12-30T14:30:00+00:00",
            dag_id="dag_fbref_history_controller",
            run_type="backfill",
            enforce=False,
        )


@pytest.mark.unit
def test_current_live_waves_pass_parse_group_pages_matching_shard_size(monkeypatch):
    captured = {}

    class Process:
        pid = 1234
        returncode = 0

        def communicate(self, *, timeout=None):
            return (
                'FBREF_LIVE_WAVES_RESULT:{"batches": 1, "frontier_closed": true}\n',
                "",
            )

    monkeypatch.setattr(
        fbref_pipeline_tasks.subprocess,
        "Popen",
        lambda command, **_kwargs: captured.update(command=command) or Process(),
    )
    monkeypatch.setattr(
        fbref_pipeline_tasks,
        "_process_group_exists",
        lambda _pgid: False,
    )
    fbref_pipeline_tasks.run_fbref_live_waves(
        airflow_run_id="manual__current_group",
        dag_id="dag_ingest_fbref",
        worker_id="current-live",
        page_kinds=["match"],
        run_type="current",
        request_limit=4096,
        byte_limit_mb=2048,
        shard_size=25,
        max_batches=4,
    )
    cmd = captured["command"]
    assert cmd[cmd.index("--parse-group-pages") + 1] == "25"
    assert "--parse-every-n-batches" not in cmd


@pytest.mark.unit
def test_freshness_summary_cache_reused_by_validate_fbref_run(monkeypatch, tmp_path):
    monkeypatch.setenv(
        fbref_pipeline_tasks.FBREF_ACCEPTANCE_OUTPUT_ROOT_ENV,
        str(tmp_path / "acceptance"),
    )
    summary = _freshness_summary()
    summary["updated_at"] = "2026-12-31T10:00:00+00:00"
    summary["target_counts"] = {"succeeded": 5}
    control = MagicMock()
    control.get_run_summary.return_value = summary
    control.get_run.return_value = {
        "status": "running",
        "updated_at": "2026-12-31T10:00:00+00:00",
    }
    monkeypatch.setattr(
        fbref_pipeline_tasks, "_control_store", MagicMock(return_value=control)
    )

    fbref_pipeline_tasks.validate_fbref_current_scope_freshness(
        airflow_run_id="manual__cache_reuse",
        dag_id="dag_ingest_fbref",
        run_type="current",
    )
    fake_pipeline = MagicMock()
    fake_pipeline.validate_and_finish.return_value = {"status": "succeeded"}
    monkeypatch.setattr(fbref_pipeline_tasks, "_pipeline", lambda: fake_pipeline)
    fbref_pipeline_tasks.validate_fbref_run(
        airflow_run_id="manual__cache_reuse",
        dag_id="dag_ingest_fbref",
    )
    assert control.get_run_summary.call_count == 1
    assert fake_pipeline.validate_and_finish.call_args.kwargs["_preloaded_summary"] == summary
    assert control.get_run_summary.call_args.kwargs["parser_version"]
    assert control.get_run_summary.call_args.kwargs["typed_parser_version"]
    assert control.get_run_summary.call_args.kwargs["stateful_parser_version"]

    # Cache with mismatched parser versions must be rejected (fail-closed).
    cache_path = fbref_pipeline_tasks._freshness_summary_cache_path(
        fbref_pipeline_tasks._control_run_id(
            airflow_run_id="manual__cache_reuse",
            dag_id="dag_ingest_fbref",
        )
    )
    payload = json.loads(cache_path.read_text(encoding="utf-8"))
    payload["typed_parser_version"] = "stale-version"
    cache_path.write_text(json.dumps(payload), encoding="utf-8")
    fake_pipeline.validate_and_finish.reset_mock()
    fbref_pipeline_tasks.validate_fbref_run(
        airflow_run_id="manual__cache_reuse",
        dag_id="dag_ingest_fbref",
    )
    assert "_preloaded_summary" not in fake_pipeline.validate_and_finish.call_args.kwargs


@pytest.mark.unit
def test_prepare_history_campaign_skips_schedule_recovery_during_cooldown(
    monkeypatch, tmp_path
):
    from scrapers.fbref.history import HistoryCampaign

    monkeypatch.setenv(
        fbref_pipeline_tasks.FBREF_ACCEPTANCE_OUTPUT_ROOT_ENV,
        str(tmp_path / "acceptance"),
    )
    control = MagicMock()
    pipeline = MagicMock()
    pipeline.recover_all_schedule_discovery.return_value = {"results": []}
    monkeypatch.setattr(fbref_pipeline_tasks, "_control_store", lambda: control)
    monkeypatch.setattr(fbref_pipeline_tasks, "_pipeline", lambda: pipeline)
    monkeypatch.setattr(HistoryCampaign, "reconcile", lambda self: {})
    monkeypatch.setattr(HistoryCampaign, "select", lambda self, _run_id: [])
    monkeypatch.setattr(HistoryCampaign, "summary", lambda self: {"campaign_id": "saved"})

    first = fbref_pipeline_tasks.prepare_fbref_history_campaign(
        airflow_run_id="manual__h1", dag_id="dag_fbref_history_controller"
    )
    second = fbref_pipeline_tasks.prepare_fbref_history_campaign(
        airflow_run_id="manual__h2", dag_id="dag_fbref_history_controller"
    )
    assert pipeline.recover_all_schedule_discovery.call_count == 1
    assert first["schedule_recovery"] == {"results": []}
    assert second["schedule_recovery"] == {"skipped": True, "reason": "cooldown"}
