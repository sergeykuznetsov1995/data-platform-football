"""Airflow callables for the durable FBref pipeline.

The functions keep DAG files declarative and recompute the deterministic
control run UUID instead of passing scheduler-local files or mutable XCom
payloads between workers.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import signal
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator, Mapping, Optional, Sequence

from scrapers.fbref.policy import (
    PUBLICATION_FRESHNESS_PAGE_KINDS,
    PUBLICATION_REQUIRED_PAGE_KINDS,
)
from scrapers.fbref.settings import (
    DEFAULT_BYTE_LIMIT,
    DEFAULT_DOMAIN_INTERVAL_SECONDS,
    DEFAULT_REQUEST_LIMIT,
    DEFAULT_REQUEST_RESERVATION_BYTES,
    DEFAULT_SHARD_SIZE,
    FBREF_PRODUCTION_SAFETY_BYTE_LIMIT_MIB,
    FBREF_PRODUCTION_SAFETY_REQUEST_LIMIT,
    MIB,
    strict_binary_flag,
)

from utils.fbref_current_windows import (
    CURRENT_RESERVATION_HEADROOM_SECONDS,
    HISTORY_MAX_BATCHES,
    HISTORY_MAX_SHARD_SIZE,
    HISTORY_PARSE_EVERY_N_BATCHES,
    HISTORY_PARSE_GROUP_PAGES,
    HISTORY_RECOVERY_DEADLINE_SECONDS,
    HISTORY_SLICE_ADMISSION_MINUTES,
    HISTORY_SLICE_DURATION_MINUTES,
    HISTORY_SLICE_HOURS_UTC,
    HISTORY_SLICE_START_MINUTE,
    HISTORY_SLICE_WAVE_ADMISSION_MINUTES,
    HISTORY_WAVE_DEADLINE_SECONDS,
    RECOVERY_WAVE_DEADLINE_SECONDS,
    SMALL_WAVE_DEADLINE_SECONDS,
    current_window_reservations,
    history_slice_window,
)


logger = logging.getLogger(__name__)


def close_fbref_pipeline(pipeline: Any) -> None:
    """Close Trino managers held by FBrefPipeline writers without mutating pipeline.py."""
    p_dict = getattr(pipeline, "__dict__", None)
    if isinstance(p_dict, dict) and (
        "generic_writer" in p_dict or "typed_adapter" in p_dict
    ):
        seen: set[int] = set()
        generic_writer = p_dict.get("generic_writer")
        typed_adapter = p_dict.get("typed_adapter")
        typed_writer = getattr(typed_adapter, "writer", None)
        for owner in (generic_writer, typed_writer):
            manager = getattr(owner, "manager", None)
            if manager is None or id(manager) in seen:
                continue
            seen.add(id(manager))
            mgr_close = getattr(manager, "close", None)
            if callable(mgr_close):
                mgr_close()
        return
    closer = getattr(pipeline, "close", None)
    if callable(closer):
        closer()


@contextmanager
def managed_fbref_pipeline(pipeline: Any) -> Iterator[Any]:
    """Yield *pipeline* and close its Trino managers on exit without masking errors."""
    body_failed = False
    try:
        yield pipeline
    except BaseException:
        body_failed = True
        raise
    finally:
        try:
            close_fbref_pipeline(pipeline)
        except Exception:
            if not body_failed:
                raise

LEGACY_SCRAPER_PYTHON_ENV = "LEGACY_SCRAPER_PYTHON"
DEFAULT_LEGACY_SCRAPER_PYTHON = "/opt/legacy-scraper-venv/bin/python"
LIVE_WAVES_RUNNER = "/opt/airflow/dags/scripts/run_fbref_live_waves.py"
LIVE_WAVES_PYTHONPATH = "/opt/airflow"
LIVE_WAVES_RESULT_PREFIX = "FBREF_LIVE_WAVES_RESULT:"
LIVE_WAVES_PROGRESS_PREFIX = "FBREF_LIVE_WAVES_PROGRESS:"
LIVE_WAVES_TIMEOUT_SECONDS = 6 * 60 * 60
LIVE_WAVES_TERMINATION_GRACE_SECONDS = 30
LIVE_WAVES_KILL_GRACE_SECONDS = 10
FBREF_MAX_LIVE_BATCHES = 80
FBREF_SCRAPER_POOL = "fbref_scraper_pool"
FBREF_ACCEPTANCE_OUTPUT_ROOT_ENV = "FBREF_ACCEPTANCE_OUTPUT_ROOT"
DEFAULT_FBREF_ACCEPTANCE_OUTPUT_ROOT = (
    "/opt/airflow/logs/fbref_acceptance"
)
FBREF_RAW_BASELINE_FILENAME = "raw_inventory_before.json"
# Opt-in Camoufox warm-up launch profile for a manual experiment (#2823),
# passed to the live runner and read by scrapers.fbref.camoufox_fetch.
FBREF_CAMOUFOX_PROFILE_ENV = "FBREF_CAMOUFOX_WARMUP_PROFILE"
FBREF_MAX_CAMOUFOX_PROFILE_LENGTH = 64
_CAMOUFOX_PROFILE_RE = re.compile(r"[a-z0-9_]+(?:,[a-z0-9_]+)*")


class _LiveRunnerTermination(SystemExit):
    """Interrupt ``communicate`` so the detached child can be reaped first."""

    def __init__(self, signum: int) -> None:
        self.signum = int(signum)
        super().__init__(128 + self.signum)


class _LiveRunnerLifecycle:
    """Mutable ownership record shared across the protected spawn boundary."""

    def __init__(self) -> None:
        self.process = None
        self.process_group_id: Optional[int] = None
        self.handler_state: Optional[dict] = None
        self.previous_sigterm_handler = None
        self.handler_installed = False


def _install_live_runner_sigterm_handler() -> tuple[dict, object]:
    """Install a handler that defers cancellation until the PGID is saved."""

    previous = signal.getsignal(signal.SIGTERM)
    state = {"armed": False, "pending_signum": None}

    def handle(signum, _frame) -> None:
        if state["armed"]:
            # Raise only once.  Every later SIGTERM is latched while the
            # process group is being reaped, so cancellation cannot interrupt
            # the cleanup path and strand the paid browser tree.
            state["armed"] = False
            raise _LiveRunnerTermination(signum)
        state["pending_signum"] = int(signum)

    try:
        signal.signal(signal.SIGTERM, handle)
    except ValueError as exc:  # a non-main-thread task runner
        raise RuntimeError(
            "FBref live runner must be spawned from the main thread"
        ) from exc
    return state, previous

# Runtime limits are repeated here intentionally: the Airflow boundary must
# reject an unsafe dag_run.conf even when Param validation is bypassed.  The
# only supported live profiles are the production emergency circuit and the
# separately bounded, non-publishing canary.
FBREF_PRODUCTION_REQUEST_LIMIT = FBREF_PRODUCTION_SAFETY_REQUEST_LIMIT
FBREF_PRODUCTION_BYTE_LIMIT_MB = FBREF_PRODUCTION_SAFETY_BYTE_LIMIT_MIB
FBREF_CANARY_REQUEST_LIMIT = 100
FBREF_CANARY_BYTE_LIMIT_MB = 50
# First-run history canary stays strictly bounded (1 page / <= 80 MiB), while
# funding >= 160 requests so bootstrap_reservation_for() allocates the same
# 4-solve / 16 MiB browser lease as production instead of an under-sized 4 MiB
# single-solve lease that overflows on Cloudflare challenge WebSockets.
FBREF_HISTORY_CANARY_REQUEST_LIMIT = 160
FBREF_HISTORY_CANARY_BYTE_LIMIT_MB = 80
FBREF_MAX_WARM_SESSION_TARGETS = 25
FBREF_BOOTSTRAP_DAG_ID = "dag_bootstrap_fbref"
FBREF_BOOTSTRAP_REQUIRED_TASK_IDS = (
    "validate_production_readiness",
    "initialize_run",
    "acquire_publication_lock",
    "seed_competition_index",
    "capture_raw_baseline",
    "recover_raw_before_fetch",
    "run_live_waves",
    "audit_raw_integrity",
    "validate_bootstrap_run",
    "release_bootstrap_publication_lock",
)
FBREF_PUBLICATION_SCOPE_TABLE = "fbref_target_scope"
FBREF_PUBLICATION_LOCK_TTL_SECONDS = 18 * 60 * 60
FBREF_LIVE_BUDGET_PROFILES = {
    (FBREF_PRODUCTION_REQUEST_LIMIT, FBREF_PRODUCTION_BYTE_LIMIT_MB): (
        "production"
    ),
    (FBREF_CANARY_REQUEST_LIMIT, FBREF_CANARY_BYTE_LIMIT_MB): "canary",
}


def _history_run_limits(
    request_limit, byte_limit_mb, *, run_id
) -> tuple[int, int, bool]:
    """The first history run is a canary by rule, whatever conf/params say.

    Until a history run has recorded measured pages, admission relies on the
    current lane's timings, so that run is capped at the canary profile (#1958).
    Limits are pinned at creation: an existing control run (retry/clear) keeps
    its stored limits even after its own finalizer recorded timing.
    """
    from scrapers.fbref.history import HistoryCampaign

    canary_profiles = {
        (FBREF_CANARY_REQUEST_LIMIT, FBREF_CANARY_BYTE_LIMIT_MB),
        (
            FBREF_HISTORY_CANARY_REQUEST_LIMIT,
            FBREF_HISTORY_CANARY_BYTE_LIMIT_MB,
        ),
    }
    control = _control_store()
    run = control.get_run(run_id)
    if run is not None:
        limits = (int(run["request_limit"]), int(run["byte_limit"]) // MIB)
        return limits[0], limits[1], limits in canary_profiles
    requested = (int(request_limit), int(byte_limit_mb))
    if HistoryCampaign(control).has_timing():
        return requested[0], requested[1], requested in canary_profiles
    return (
        min(requested[0], FBREF_HISTORY_CANARY_REQUEST_LIMIT),
        min(requested[1], FBREF_HISTORY_CANARY_BYTE_LIMIT_MB),
        True,
    )


def _normalize_live_batch_count(value: object) -> int:
    """Accept only an integer or a templated decimal integer string."""

    if type(value) is int:
        normalized = value
    elif isinstance(value, str) and value.strip().isdecimal():
        normalized = int(value.strip())
    else:
        raise ValueError("max_batches must be an integer")
    if not 1 <= normalized <= FBREF_MAX_LIVE_BATCHES:
        raise ValueError(
            f"max_batches must be between 1 and {FBREF_MAX_LIVE_BATCHES}"
        )
    return normalized


def _legacy_scraper_python() -> str:
    """Return the explicit isolated browser runner or fail before claiming work."""

    raw = os.environ.get(
        LEGACY_SCRAPER_PYTHON_ENV,
        DEFAULT_LEGACY_SCRAPER_PYTHON,
    )
    path = Path(str(raw))
    if not path.is_absolute():
        raise RuntimeError(f"{LEGACY_SCRAPER_PYTHON_ENV} must be an absolute path")
    try:
        metadata = path.stat()
    except OSError as exc:
        raise RuntimeError("isolated FBref browser interpreter is unavailable") from exc
    if not path.is_file() or not os.access(path, os.X_OK):
        raise RuntimeError("isolated FBref browser interpreter is not executable")
    if metadata.st_size <= 0:
        raise RuntimeError("isolated FBref browser interpreter is empty")
    # A venv's bin/python is normally a symlink. Resolving it would bypass the
    # venv and execute the system interpreter, so preserve the configured path.
    return str(path)


def _normalize_camoufox_profile(value: object) -> str:
    """Accept a comma-separated list of profile names, or nothing at all.

    Only the shape is checked here; the transport keeps the allowlist of
    names and refuses an unknown one before any browser starts.
    """

    if value is None:
        return ""
    # Only a string can carry the conf value; nothing else counts as empty.
    text = value.strip() if isinstance(value, str) else None
    if text == "":
        return ""
    if (
        text is None
        or len(text) > FBREF_MAX_CAMOUFOX_PROFILE_LENGTH
        or not _CAMOUFOX_PROFILE_RE.fullmatch(text)
    ):
        raise ValueError(
            "camoufox_profile must be a comma-separated list of "
            f"lowercase names of at most {FBREF_MAX_CAMOUFOX_PROFILE_LENGTH} "
            "characters"
        )
    return text


def _live_runner_environment(camoufox_profile: str = "") -> dict[str, str]:
    """Return inherited runtime settings with one fixed child import root.

    The warm-up launch profile is always written, empty included: an
    inherited container value can never switch the production launch on its
    own. Only the DAG conf decides.
    """

    environment = dict(os.environ)
    # The isolated legacy venv does not inherit the scheduler interpreter's
    # attested sys.path. Give only this child the read-only application root;
    # never trust a host/container PYTHONPATH or weaken safe-path handling.
    environment["PYTHONPATH"] = LIVE_WAVES_PYTHONPATH
    environment["PYTHONSAFEPATH"] = "1"
    environment[FBREF_CAMOUFOX_PROFILE_ENV] = _normalize_camoufox_profile(
        camoufox_profile
    )
    return environment

# Current-scope source SLAs.  ControlStore.get_run_summary owns the target
# selection and reports the measured state; this Airflow layer owns the policy
# and the fail-closed verdict.
FBREF_REGISTRY_SCHEDULE_FINAL_FRESHNESS_HOURS = 24
FBREF_SEASON_STATS_SQUAD_FRESHNESS_HOURS = 7 * 24
FBREF_PLAYER_MATCHLOG_FRESHNESS_HOURS = 30 * 24
FBREF_CURRENT_SCOPE_FRESHNESS_HOURS = {
    "competition_index": FBREF_REGISTRY_SCHEDULE_FINAL_FRESHNESS_HOURS,
    "registry": FBREF_REGISTRY_SCHEDULE_FINAL_FRESHNESS_HOURS,
    "schedule": FBREF_REGISTRY_SCHEDULE_FINAL_FRESHNESS_HOURS,
    "match": FBREF_REGISTRY_SCHEDULE_FINAL_FRESHNESS_HOURS,
    "final_match": FBREF_REGISTRY_SCHEDULE_FINAL_FRESHNESS_HOURS,
    "competition": FBREF_SEASON_STATS_SQUAD_FRESHNESS_HOURS,
    "season": FBREF_SEASON_STATS_SQUAD_FRESHNESS_HOURS,
    "season_stats": FBREF_SEASON_STATS_SQUAD_FRESHNESS_HOURS,
    "standings": FBREF_SEASON_STATS_SQUAD_FRESHNESS_HOURS,
    "squad": 28 * 24,
    "player": FBREF_PLAYER_MATCHLOG_FRESHNESS_HOURS,
    "matchlog": FBREF_PLAYER_MATCHLOG_FRESHNESS_HOURS,
}
FBREF_REQUIRED_CURRENT_PAGE_KINDS = frozenset(
    PUBLICATION_REQUIRED_PAGE_KINDS
)
FBREF_PUBLICATION_CURRENT_PAGE_KINDS = PUBLICATION_FRESHNESS_PAGE_KINDS


def _pyiceberg_bronze_writer():
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter

    return PyIcebergBronzeWriter(catalog_name="fbref_pyiceberg_writer")


def _check_iceberg_catalog_readiness(pywriter) -> dict:
    """Verify zero-Trino Iceberg catalog and S3 configuration preflight."""

    hook = getattr(pywriter, "check_readiness", None)
    if callable(hook):
        return hook()

    from scrapers.base.iceberg_writer import _pyiceberg_s3_properties
    from scrapers.fbref.readiness import ReadinessError

    try:
        if getattr(pywriter, "_catalog_factory", None) is None:
            _pyiceberg_s3_properties(os.environ)
        catalog = pywriter._open_catalog()
        catalog.create_namespace_if_not_exists("bronze")
        catalog.list_tables("bronze")
    except ReadinessError:
        raise
    except Exception as exc:  # noqa: BLE001 - storage/catalog boundary
        raise ReadinessError(
            f"FBref Iceberg catalog is unavailable: {type(exc).__name__}"
        ) from exc
    return {
        "status": "passed",
        "catalog": "pyiceberg",
        "namespace": "bronze",
    }


def _fbref_full_bucket_raw_audit() -> bool:
    return os.environ.get("FBREF_FULL_BUCKET_RAW_AUDIT", "0") == "1"


def _fbref_schedule_recovery_interval_seconds() -> int:
    raw = os.environ.get("FBREF_SCHEDULE_RECOVERY_INTERVAL_SECONDS", "43200")
    try:
        return max(0, int(raw))
    except ValueError:
        return 43200


def _persistent_task_cache_enabled() -> bool:
    return bool(
        os.environ.get(FBREF_ACCEPTANCE_OUTPUT_ROOT_ENV)
        or os.environ.get("FBREF_SCHEDULE_RECOVERY_INTERVAL_SECONDS")
        or not os.environ.get("PYTEST_CURRENT_TEST")
    )


def _freshness_summary_cache_path(control_run_id: str) -> Path:
    return (
        _fbref_acceptance_output_root()
        / str(control_run_id)
        / "freshness-summary-cache.json"
    )


def _schedule_recovery_stamp_path() -> Path:
    return _fbref_acceptance_output_root() / "history-schedule-recovery-stamp.json"


def _pipeline():
    from scrapers.fbref.bronze import FBrefGenericBronzeWriter
    from scrapers.fbref.control import ControlStore
    from scrapers.fbref.pipeline import (
        FBREF_PERSIST_GENERIC_BRONZE,
        FBrefPipeline,
    )
    from scrapers.fbref.raw_store import RawPageStore
    from scrapers.fbref.typed_bronze import (
        FBrefTypedBronzeAdapter,
        FBrefTypedBronzeWriter,
    )

    pywriter = _pyiceberg_bronze_writer()
    return FBrefPipeline(
        ControlStore.from_env(),
        RawPageStore.from_env(optional=False),
        generic_writer=FBrefGenericBronzeWriter(
            pyiceberg_writer=pywriter,
            enabled=FBREF_PERSIST_GENERIC_BRONZE,
        ),
        typed_adapter=FBrefTypedBronzeAdapter(
            FBrefTypedBronzeWriter(pyiceberg_writer=pywriter)
        ),
    )


def _control_store():
    from scrapers.fbref.control import ControlStore

    return ControlStore.from_env()


def _close_trino_manager(manager: object) -> None:
    close = getattr(manager, "close", None)
    if callable(close):
        try:
            close()
        except Exception:  # noqa: BLE001 - preserve primary query/readiness error
            pass


def _record_control_traffic(summary: dict, *, airflow_run_id: str) -> None:
    """Bridge durable control metrics into the existing daily cost rollup.

    This is deliberately passive.  The control-plane budget and validation
    gates have already run; an unavailable telemetry table must not turn a
    successful, fully validated ingest into a producer failure.
    """

    try:
        from utils.proxy_traffic import log_traffic_summary, record_traffic_run

        bytes_used = max(0, int(summary.get("bytes_used") or 0))
        total_mb = bytes_used / MIB
        traffic_summary = {
            "source": "fbref",
            "total_mb": round(total_mb, 6),
            "provider_metered_bytes": bytes_used,
            # Control stores browser-vs-HTTP and page-kind breakdowns, not a
            # host attribution. Do not mislabel Turnstile asset bytes as
            # fbref.com traffic.
            "top_domains": [],
            "files_read": 0,
        }
        log_traffic_summary(traffic_summary)
        record_traffic_run(
            traffic_summary,
            dag_run_id=str(airflow_run_id),
            replace_existing=True,
        )
    except Exception as exc:  # noqa: BLE001 - telemetry is non-fatal
        logger.warning("FBref proxy-traffic telemetry skipped: %s", exc)


def _settings(
    *,
    run_type: str,
    request_limit=DEFAULT_REQUEST_LIMIT,
    byte_limit_mb=DEFAULT_BYTE_LIMIT // MIB,
    shard_size=DEFAULT_SHARD_SIZE,
    reservation_mb=DEFAULT_REQUEST_RESERVATION_BYTES // MIB,
    domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
) -> object:
    from scrapers.fbref.pipeline import PipelineSettings

    validate_fbref_runtime_limits(
        run_type=run_type,
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=shard_size,
    )

    return PipelineSettings(
        run_type=str(run_type),
        request_limit=int(request_limit),
        byte_limit=int(byte_limit_mb) * MIB,
        shard_size=int(shard_size),
        request_reservation_bytes=int(reservation_mb) * MIB,
        domain_interval_seconds=float(domain_interval_seconds),
        persistent_http_session=(
            False
            if str(run_type).strip().casefold() == "replay"
            else strict_binary_flag("FBREF_PERSISTENT_HTTP_SESSION")
        ),
    )


def validate_fbref_runtime_limits(
    *,
    run_type: str,
    request_limit,
    byte_limit_mb,
    shard_size,
) -> dict:
    """Validate settings rendered from Params or arbitrary DagRun conf."""

    normalized_run_type = str(run_type).strip().casefold()
    normalized_requests = int(request_limit)
    normalized_bytes = int(byte_limit_mb)
    normalized_shard = int(shard_size)
    if normalized_run_type not in {"current", "backfill", "replay"}:
        raise ValueError(f"Unknown FBref run_type: {run_type!r}")
    if not 1 <= normalized_shard <= FBREF_MAX_WARM_SESSION_TARGETS:
        raise ValueError(
            "FBref shard_size must be between 1 and "
            f"{FBREF_MAX_WARM_SESSION_TARGETS} targets"
        )
    if normalized_run_type == "replay":
        if normalized_requests != 0 or normalized_bytes != 0:
            raise ValueError("FBref replay requires zero request/byte budgets")
        profile = "replay"
    else:
        profiles = dict(FBREF_LIVE_BUDGET_PROFILES)
        if normalized_run_type == "backfill":
            profiles[
                (
                    FBREF_HISTORY_CANARY_REQUEST_LIMIT,
                    FBREF_HISTORY_CANARY_BYTE_LIMIT_MB,
                )
            ] = "history_canary"
        profile = profiles.get((normalized_requests, normalized_bytes))
        if profile is None:
            allowed = ", ".join(
                f"{requests} requests/{bytes_mb} MiB"
                for requests, bytes_mb in profiles
            )
            raise ValueError(
                "Unsupported FBref live safety profile; use one exact profile: "
                f"{allowed}"
            )
    return {
        "run_type": normalized_run_type,
        "profile": profile,
        "request_limit": normalized_requests,
        "byte_limit_mb": normalized_bytes,
        "shard_size": normalized_shard,
    }


def validate_fbref_production_readiness(
    *,
    run_type: str,
    request_limit,
    byte_limit_mb,
    shard_size,
    bootstrap_only=False,
    dag_run_type=None,
) -> dict:
    """Fail closed on every production dependency before creating a run."""

    from utils.alerts import validate_alert_environment

    from scrapers.fbref.raw_store import RawPageStore
    from scrapers.fbref.readiness import (
        check_raw_store_roundtrip,
        validate_camoufox_runtime,
        validate_fbref_proxy_meter,
        validate_raw_store_uri,
    )

    limits = validate_fbref_runtime_limits(
        run_type=run_type,
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=shard_size,
    )
    if limits["run_type"] == "current":
        execution = validate_fbref_current_execution_mode(
            bootstrap_only=bootstrap_only,
            dag_run_type=dag_run_type,
            request_limit=request_limit,
            byte_limit_mb=byte_limit_mb,
            shard_size=shard_size,
        )
    else:
        if _boolean_parameter(bootstrap_only, name="bootstrap_only"):
            raise ValueError(
                "FBref bootstrap_only is supported only for current runs"
            )
        execution = {
            "bootstrap_only": False,
            "execution_mode": limits["run_type"],
            "publication_eligible": True,
        }
    alert = validate_alert_environment("prod")
    raw_uri = validate_raw_store_uri(os.environ.get("FBREF_RAW_STORE_URI"))
    migrations = _control_store().validate_migrations()
    raw_store = RawPageStore.from_uri(raw_uri)
    raw_health = check_raw_store_roundtrip(raw_store)
    iceberg_health = _check_iceberg_catalog_readiness(
        _pyiceberg_bronze_writer()
    )
    proxy = {}
    browser = {}
    if limits["run_type"] != "replay":
        browser = validate_camoufox_runtime()
        proxy = validate_fbref_proxy_meter(
            os.environ.get("FBREF_PROXY_CONTROL_URL"),
            control_token=os.environ.get("FBREF_PROXY_CONTROL_TOKEN"),
            required_bytes=int(limits["byte_limit_mb"]) * MIB,
            minimum_configured_exits=(
                4 if limits["profile"] == "production" else 1
            ),
        )
    return {
        **alert,
        **limits,
        **execution,
        **proxy,
        "dependencies": {
            "control_migrations": migrations,
            "raw_store": raw_health,
            "iceberg": iceberg_health,
            "trino": iceberg_health,
            "camoufox": browser or {"status": "not_required"},
            "proxy_meter": proxy or {"status": "not_required"},
        },
    }


def _boolean_parameter(value, *, name: str) -> bool:
    if isinstance(value, bool):
        return value
    normalized = str(value).strip().casefold()
    if normalized in {"true", "1", "yes"}:
        return True
    if normalized in {"false", "0", "no"}:
        return False
    raise ValueError(f"{name} must be a boolean")


def validate_fbref_current_execution_mode(
    *,
    bootstrap_only=False,
    dag_run_type=None,
    request_limit=FBREF_PRODUCTION_REQUEST_LIMIT,
    byte_limit_mb=FBREF_PRODUCTION_BYTE_LIMIT_MB,
    shard_size=FBREF_MAX_WARM_SESSION_TARGETS,
) -> dict:
    """Resolve publishing, canary, or explicit manual bootstrap mode.

    ``bootstrap_only`` is deliberately stricter than the existing canary: it
    may run only from a manual DagRun and only with the exact measured
    production profile.  This check is repeated at every Airflow branch that
    could otherwise select a publishing task.
    """

    limits = validate_fbref_runtime_limits(
        run_type="current",
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=shard_size,
    )
    enabled = _boolean_parameter(bootstrap_only, name="bootstrap_only")
    normalized_dag_run_type = (
        None
        if dag_run_type is None
        else str(dag_run_type).strip().casefold()
    )
    if enabled:
        if normalized_dag_run_type != "manual":
            raise ValueError(
                "FBref bootstrap_only requires a manual DagRun"
            )
        if (
            limits["profile"] != "production"
            or limits["shard_size"] != FBREF_MAX_WARM_SESSION_TARGETS
        ):
            raise ValueError(
                "FBref bootstrap_only requires exactly 4096 requests, "
                "2048 MiB, and shard_size 25"
            )
        execution_mode = "bootstrap_only"
        publication_eligible = False
    elif limits["profile"] == "canary":
        execution_mode = "canary_nonpublishing"
        publication_eligible = False
    else:
        execution_mode = "publishing"
        publication_eligible = True
    return {
        **limits,
        "bootstrap_only": enabled,
        "dag_run_type": normalized_dag_run_type,
        "execution_mode": execution_mode,
        "publication_eligible": publication_eligible,
    }


def choose_fbref_backfill_mode(*, dry_run) -> str:
    """Branch before any control-run mutation or paid-network task."""

    return (
        "plan_backfill"
        if _boolean_parameter(dry_run, name="dry_run")
        else "validate_production_readiness"
    )


def plan_fbref_backfill(
    *,
    request_limit=FBREF_PRODUCTION_REQUEST_LIMIT,
    byte_limit_mb=FBREF_PRODUCTION_BYTE_LIMIT_MB,
    shard_size=FBREF_MAX_WARM_SESSION_TARGETS,
) -> dict:
    """Return the exact next historical cohort without changing state."""

    limits = validate_fbref_runtime_limits(
        run_type="backfill",
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=shard_size,
    )
    settings = _settings(
        run_type="backfill",
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=shard_size,
    )
    from scrapers.fbref.pipeline import backfill_season_cohort_capacity

    effective_limit = backfill_season_cohort_capacity(settings)
    rows = _control_store().list_backfill_seasons(limit=effective_limit)
    candidates = [
        {
            "competition_id": str(row["competition_id"]),
            "season_id": str(row["season_id"]),
            "canonical_url": str(row["canonical_url"]),
            "competition_name": (
                None
                if row.get("competition_name") is None
                else str(row["competition_name"])
            ),
        }
        for row in rows
    ]
    result = {
        **limits,
        "dry_run": True,
        "network_requests": 0,
        "state_mutations": 0,
        "effective_cohort_limit": effective_limit,
        "next_cohort_count": len(candidates),
        "next_cohort": candidates,
    }
    logger.info("FBref backfill dry-run: %s", json.dumps(result, sort_keys=True))
    return result


def _require_fbref_publication_mode(run: Mapping[str, object]) -> None:
    """Physically fence explicit non-publishing runs from publication."""

    metadata = run.get("metadata")
    if not isinstance(metadata, Mapping):
        # Runs created before execution-mode evidence was introduced have no
        # such marker. Their existing publication contract remains unchanged.
        return
    execution_mode = str(metadata.get("execution_mode") or "").casefold()
    explicitly_ineligible = (
        "publication_eligible" in metadata
        and metadata.get("publication_eligible") is not True
    )
    if (
        explicitly_ineligible
        or metadata.get("bootstrap_only") is True
        or execution_mode in {"bootstrap_only", "canary_nonpublishing"}
    ):
        raise RuntimeError(
            "FBref control run is explicitly non-publishing "
            f"(execution_mode={execution_mode or 'unknown'})"
        )


# Protect all four UTC publishing windows before creating a history control
# run, acquiring its publication lock, or issuing a paid request. Current
# ingest acquires its lock after readiness and control-run initialization.
# Admission estimates cannot replace runtime lock/queue coordination (#1328).
FBREF_HISTORY_WINDOW_MARGIN_MINUTES = 15
FBREF_HISTORY_WINDOW_OVERHEAD_MINUTES = 30
# Post-wave tail covers audit_raw_integrity (~3.5m), validate_current_scope_freshness
# (~6.7m), validate_run (~7m), and checkpoint/lock release (~2.5m; ~19.5m observed).
HISTORY_POST_WAVE_OVERHEAD_MINUTES = 20


def _normalize_shard_size(value: object) -> int:
    if type(value) is int:
        normalized = value
    elif isinstance(value, str) and value.strip().isdecimal():
        normalized = int(value.strip())
    else:
        raise ValueError("shard_size must be an integer")
    if not 1 <= normalized <= FBREF_MAX_WARM_SESSION_TARGETS:
        raise ValueError(
            f"shard_size must be between 1 and {FBREF_MAX_WARM_SESSION_TARGETS}"
        )
    return normalized


def guard_fbref_history_window(
    *,
    max_batches,
    shard_size,
    domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
    margin_minutes: int = FBREF_HISTORY_WINDOW_MARGIN_MINUTES,
    overhead_minutes: int = FBREF_HISTORY_WINDOW_OVERHEAD_MINUTES,
    now=None,
    measured_page_seconds=None,
) -> dict:
    """Refuse history inside a reserved window or too near the next one.

    The projection includes measured fetch+parse time with a conservative floor.
    Reservations include observed current completion and overhead. The short
    controller run/task limits and a fresh check after queue delay enforce the
    bound independently of this admission estimate.
    """

    batches = _normalize_live_batch_count(max_batches)
    shard = _normalize_shard_size(shard_size)
    try:
        interval_seconds = float(domain_interval_seconds)
    except (TypeError, ValueError) as exc:
        raise ValueError("domain_interval_seconds must be numeric") from exc
    if interval_seconds <= 0:
        raise ValueError("domain_interval_seconds must be positive")

    from scrapers.fbref.history import HISTORY_PAGE_SECONDS_FLOOR
    if measured_page_seconds is None:
        measured_page_seconds = HISTORY_PAGE_SECONDS_FLOOR
    measured = float(measured_page_seconds)
    if not math.isfinite(measured) or measured <= 0:
        raise ValueError("Missing or invalid measured fetch+parse duration")
    pages = batches * shard
    projected_minutes = int(overhead_minutes) + math.ceil(
        pages * max(interval_seconds, measured, HISTORY_PAGE_SECONDS_FLOOR) / 60
    )
    started_at = (
        datetime.now(timezone.utc)
        if now is None
        else now.astimezone(timezone.utc)
    )
    reservations = list(current_window_reservations(started_at))
    for reserved_start, reserved_end in reservations:
        if reserved_start <= started_at < reserved_end:
            from airflow.exceptions import AirflowFailException

            raise AirflowFailException(
                "FBref historical run overlaps a reserved ingest window: "
                f"{reserved_start.isoformat()} through {reserved_end.isoformat()}"
            )
    window_start = min(start for start, _ in reservations if start > started_at)
    deadline = window_start - timedelta(minutes=int(margin_minutes))
    projected_end = started_at + timedelta(minutes=projected_minutes)
    verdict = {
        "pages": pages,
        "projected_minutes": projected_minutes,
        "projected_end": projected_end.isoformat(),
        "deadline": deadline.isoformat(),
        "ingest_window_start": window_start.isoformat(),
    }
    if projected_end > deadline:
        from airflow.exceptions import AirflowFailException

        raise AirflowFailException(
            "FBref historical run would reach the next ingest window: "
            f"{pages} pages ≈ {projected_minutes} min, ends "
            f"{projected_end.isoformat()} > {deadline.isoformat()}"
        )
    logger.info("FBref history window guard passed: %s", json.dumps(verdict))
    return verdict


def choose_fbref_backfill_publication_path(*, publish) -> str:
    """Route a non-publishing historical run straight to lock release."""

    return (
        "export_publication_scope"
        if _boolean_parameter(publish, name="publish")
        else "release_publication_lock"
    )


FBREF_NONPUBLISHING_EXECUTION_MODES = frozenset(
    {"history_nonpublishing", "canary_nonpublishing", "bootstrap_only"}
)


def _require_fbref_nonpublishing_mode(run: Mapping[str, object]) -> None:
    """Reverse fence: only a self-declared non-publishing run gets advisory.

    ``_require_fbref_publication_mode`` keeps publication away from a canary.
    This is its mirror image and it is deliberately fail-closed: a missing or
    unreadable execution-mode marker means the run may still publish, so it
    must keep the hard gate rather than silently downgrade to warnings.
    """

    metadata = run.get("metadata")
    if not isinstance(metadata, Mapping):
        raise RuntimeError(
            "FBref advisory freshness requires execution-mode evidence"
        )
    execution_mode = str(metadata.get("execution_mode") or "").casefold()
    if (
        metadata.get("publication_eligible") is not False
        or execution_mode not in FBREF_NONPUBLISHING_EXECUTION_MODES
    ):
        raise RuntimeError(
            "FBref advisory freshness refused for a publishing run "
            f"(execution_mode={execution_mode or 'unknown'})"
        )


def export_fbref_publication_scope(
    *, airflow_run_id: str, dag_id: str
) -> dict:
    """Atomically publish one immutable control-run scope generation."""

    control_run_id = _control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    control = _control_store()
    run = control.get_run(control_run_id)
    if run is None:
        raise RuntimeError("FBref publication control run is missing")
    _require_fbref_publication_mode(run)
    with control.guard_publication_lock(control_run_id, source="fbref"):
        return _export_fbref_publication_scope_under_guard(
            control=control,
            control_run_id=control_run_id,
        )


def _export_fbref_publication_scope_under_guard(
    *, control, control_run_id: str
) -> dict:
    """Write the scope directly via PyIceberg while a PostgreSQL row lock fences its owner."""

    from datetime import datetime, timezone

    import pandas as pd

    from scrapers.base.pyiceberg_writer import WriteSpec
    from scrapers.fbref.bronze import (
        call_pyiceberg_io,
        columns_map_to_arrow_schema,
        dataframe_to_normalized_rows,
        ensure_and_evolve_pyiceberg_table,
    )
    from scrapers.fbref.typed_bronze import (
        COMPATIBILITY_LEAGUE_BY_COMPETITION_ID,
        TypedSourceContext,
    )

    rows = control.list_publication_scope(source="fbref")
    if not rows:
        raise RuntimeError("FBref publication scope is empty")
    exported_at = datetime.now(timezone.utc).replace(tzinfo=None)
    columns = {
        "source": "VARCHAR",
        "source_competition_id": "VARCHAR",
        "source_season_id": "VARCHAR",
        "canonical_season_id": "VARCHAR",
        "scope_kind": "VARCHAR",
        "legacy_league": "VARCHAR",
        "legacy_season": "BIGINT",
        "competition_name": "VARCHAR",
        "gender": "VARCHAR",
        "competition_crawl_state": "VARCHAR",
        "competition_lifecycle_state": "VARCHAR",
        "competition_present": "BOOLEAN",
        "season_label": "VARCHAR",
        "season_is_current": "BOOLEAN",
        "season_lifecycle_state": "VARCHAR",
        "season_present": "BOOLEAN",
        "direct_match_only": "BOOLEAN",
        "eligible_male": "BOOLEAN",
        "control_run_id": "VARCHAR",
        "scope_hash": "VARCHAR",
        "exported_at": "TIMESTAMP(6)",
    }
    records = []
    for row in rows:
        competition_id = str(row.get("source_competition_id") or "")
        source_season_id = str(row.get("source_season_id") or "")
        legacy_league = COMPATIBILITY_LEAGUE_BY_COMPETITION_ID.get(
            competition_id
        )
        legacy_season = None
        if legacy_league and source_season_id:
            legacy_season = TypedSourceContext(
                source_competition_id=competition_id,
                source_season_id=source_season_id,
                season_label=source_season_id,
            ).season
        records.append(
            {
                **{key: row.get(key) for key in columns},
                "source": "fbref",
                "legacy_league": legacy_league,
                "legacy_season": legacy_season,
                "control_run_id": control_run_id,
            }
        )
    hash_columns = tuple(
        name for name in columns if name not in {"scope_hash", "exported_at"}
    )
    canonical_rows = sorted(
        json.dumps(
            {name: record.get(name) for name in hash_columns},
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
        for record in records
    )
    scope_hash = hashlib.sha256(
        "\n".join(canonical_rows).encode("utf-8")
    ).hexdigest()
    records = [
        {
            **record,
            "scope_hash": scope_hash,
            "exported_at": exported_at,
        }
        for record in records
    ]
    frame = pd.DataFrame(records, columns=list(columns))
    frame["legacy_league"] = frame["legacy_league"].astype(object).where(
        frame["legacy_league"].notna(), None
    )
    frame["legacy_season"] = frame["legacy_season"].astype(object).where(
        frame["legacy_season"].notna(), None
    )
    eligible = int(frame["eligible_male"].fillna(False).sum())
    if eligible <= 0:
        raise RuntimeError("FBref publication scope has no eligible male rows")

    pywriter = _pyiceberg_bronze_writer()
    desired_schema = columns_map_to_arrow_schema(columns)
    resolved_schema = ensure_and_evolve_pyiceberg_table(
        pywriter,
        "bronze",
        FBREF_PUBLICATION_SCOPE_TABLE,
        desired_schema,
        partition_columns=(),
    )
    scope_filter = {
        "source": "fbref",
        "control_run_id": control_run_id,
    }
    existing_arrow = call_pyiceberg_io(
        f"scan_keys bronze.{FBREF_PUBLICATION_SCOPE_TABLE}",
        lambda: pywriter.scan_keys(
            "bronze",
            FBREF_PUBLICATION_SCOPE_TABLE,
            ("scope_hash",),
            scope_filter=scope_filter,
        ),
    )
    existing_count = existing_arrow.num_rows
    if existing_count:
        raw_hashes = existing_arrow["scope_hash"].to_pylist()
        non_null_hashes = {
            str(h) for h in raw_hashes if h is not None and str(h) != ""
        }
        has_null_hash = any(
            h is None or str(h) == "" for h in raw_hashes
        )
        if (
            existing_count != len(frame)
            or has_null_hash
            or len(non_null_hashes) != 1
            or next(iter(non_null_hashes)) != scope_hash
        ):
            raise RuntimeError(
                "FBref publication scope generation is immutable and the "
                f"existing rows differ for control_run_id={control_run_id}"
            )
        result = {
            "table": f"iceberg.bronze.{FBREF_PUBLICATION_SCOPE_TABLE}",
            "rows": existing_count,
            "eligible_male_rows": eligible,
            "quarantined_rows": existing_count - eligible,
            "control_run_id": control_run_id,
            "scope_hash": scope_hash,
            "idempotent": True,
        }
        logger.info(
            "FBref publication scope already exists: %s",
            json.dumps(result, sort_keys=True),
        )
        return result

    normalized_rows = dataframe_to_normalized_rows(frame, resolved_schema)
    spec = WriteSpec(
        database="bronze",
        table=FBREF_PUBLICATION_SCOPE_TABLE,
        mode="replace_scope",
        natural_key=(
            "source",
            "control_run_id",
            "source_competition_id",
            "source_season_id",
            "scope_kind",
        ),
        scope_filter=scope_filter,
        source="fbref",
        batch_id=control_run_id,
        min_replace_ratio=1.0,
        compare_ignore_columns=("exported_at",),
    )
    write_res = call_pyiceberg_io(
        f"replace_scope bronze.{FBREF_PUBLICATION_SCOPE_TABLE}",
        lambda: pywriter.commit_batch(normalized_rows, spec),
    )
    if not write_res.skipped_idempotent and write_res.rows_written != len(frame):
        raise RuntimeError(
            "FBref publication scope row-count mismatch: "
            f"inserted={write_res.rows_written}, expected={len(frame)}"
        )
    result = {
        "table": f"iceberg.bronze.{FBREF_PUBLICATION_SCOPE_TABLE}",
        "rows": len(frame),
        "eligible_male_rows": eligible,
        "quarantined_rows": len(frame) - eligible,
        "control_run_id": control_run_id,
        "scope_hash": scope_hash,
        "idempotent": False,
    }
    logger.info("FBref publication scope: %s", json.dumps(result, sort_keys=True))
    return result


def validate_fbref_publication_scope(*, control_run_id: str) -> dict:
    """Prove a succeeded run owns one complete immutable scope generation."""

    import uuid

    from scrapers.fbref.bronze import call_pyiceberg_io, pyiceberg_table_exists

    normalized = str(uuid.UUID(str(control_run_id).strip()))
    run = _control_store().get_run(normalized)
    if run is None or str(run.get("status") or "").casefold() != "succeeded":
        raise RuntimeError(
            "FBref publication scope requires a succeeded control run"
        )
    _require_fbref_publication_mode(run)
    pywriter = _pyiceberg_bronze_writer()
    exists, _ = pyiceberg_table_exists(
        pywriter, "bronze", FBREF_PUBLICATION_SCOPE_TABLE
    )
    if not exists:
        raise RuntimeError(
            "FBref publication scope is absent, ineligible, or not immutable"
        )
    arrow_tbl = call_pyiceberg_io(
        f"scan_keys bronze.{FBREF_PUBLICATION_SCOPE_TABLE}",
        lambda: pywriter.scan_keys(
            "bronze",
            FBREF_PUBLICATION_SCOPE_TABLE,
            ("eligible_male", "scope_hash"),
            scope_filter={"source": "fbref", "control_run_id": normalized},
        ),
    )
    total = arrow_tbl.num_rows
    if total <= 0:
        raise RuntimeError(
            "FBref publication scope is absent, ineligible, or not immutable"
        )
    eligible_vals = arrow_tbl["eligible_male"].to_pylist()
    raw_hashes = arrow_tbl["scope_hash"].to_pylist()
    eligible = sum(1 for val in eligible_vals if val is True)
    null_hashes = sum(1 for val in raw_hashes if val is None)
    non_null_hashes = sorted(
        {str(val) for val in raw_hashes if val is not None}
    )
    hash_count = len(non_null_hashes)
    scope_hash = non_null_hashes[0] if non_null_hashes else None
    if (
        eligible <= 0
        or hash_count != 1
        or not str(scope_hash or "").strip()
        or null_hashes != 0
    ):
        raise RuntimeError(
            "FBref publication scope is absent, ineligible, or not immutable"
        )
    return {
        "control_run_id": normalized,
        "rows": int(total),
        "eligible_male_rows": int(eligible),
        "scope_hash": str(scope_hash),
        "status": "ready",
    }


def _non_negative_metric(payload: Mapping[str, object], key: str) -> int:
    try:
        value = int(payload.get(key, 0) or 0)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid FBref freshness metric {key!r}") from exc
    if value < 0:
        raise ValueError(f"Invalid negative FBref freshness metric {key!r}")
    return value


def _freshness_stale_split(
    metrics: Mapping[str, object],
) -> tuple[int, int | None, bool]:
    """Separate aged copies from expansion only with measured intersections."""

    stale = _non_negative_metric(metrics, "stale_targets")
    never = _non_negative_metric(metrics, "never_fetched_targets")
    keys = {"aged_targets", "stale_never_fetched_targets"}
    present = keys.intersection(metrics)
    if not present:
        # Older producers count ALL never-fetched targets, including fresh
        # additions inside SLA. Subtracting that population hides aged copies.
        # Preserve rolling-upgrade support with a conservative upper bound.
        return stale, None, False
    if present != keys or any(metrics[key] is None for key in keys):
        raise ValueError("Incomplete FBref freshness stale split")
    aged = _non_negative_metric(metrics, "aged_targets")
    stale_never = _non_negative_metric(metrics, "stale_never_fetched_targets")
    if aged + stale_never != stale or stale_never > never:
        raise ValueError("Inconsistent FBref freshness stale split")
    return aged, stale_never, True


def validate_fbref_current_scope_freshness(
    *,
    airflow_run_id: str,
    dag_id: str,
    run_type: str,
    fail_fast: bool = True,
    enforce=None,
) -> dict:
    """Gate a run on current-scope freshness evidence.

    On the publishing current run (#1324) the verdict is the run's own
    result: it fails on broken evidence or when the run did no work, and
    reports aged/backlog targets of the whole scope as ``scope_debt``.  The
    backfill lanes keep failing closed when any target exceeds its SLA.

    ``ControlStore.get_run_summary`` selects the authoritative current scope.
    This callable intentionally uses only that public API, and accepts either
    the detailed per-page-kind document or its aggregate for rolling upgrades.

    ``enforce=False`` downgrades the verdict to advisory for a historical run
    that physically cannot publish.  It is not a switch an operator may flip on
    a publishing run: the run's own durable metadata has to prove it opted out
    (``_require_fbref_nonpublishing_mode``).  ``enforce=None`` is today's
    behaviour and stays the default for every existing caller.
    """

    normalized_run_type = str(run_type).strip().casefold()
    enforcing = (
        True if enforce is None else _boolean_parameter(enforce, name="enforce")
    )
    if normalized_run_type == "replay":
        return {"status": "not_applicable", "run_type": "replay"}
    if normalized_run_type not in {"current", "backfill"}:
        raise ValueError(f"Unknown FBref run_type: {run_type!r}")

    control_run_id = _control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    control = _control_store()
    if not enforcing and dag_id == "dag_fbref_history_controller":
        run = control.get_run(control_run_id)
        if run is None:
            raise RuntimeError("FBref freshness gate cannot find its control run")
        _require_fbref_nonpublishing_mode(run)
        return {
            "status": "advisory",
            "run_type": normalized_run_type,
            "publication_scope_freshness": {},
            "freshness_by_page_kind": {},
            "warnings": ["advisory:history_controller_fast_fence"],
        }

    from scrapers.fbref.policy import (
        DISCOVERY_PARSER_VERSION,
        PAGE_DOCUMENT_VERSION,
        TYPED_BRONZE_PARSER_VERSION,
    )

    debt_mode = enforcing and normalized_run_type == "current"
    summary_is_versioned = False
    if debt_mode:
        import inspect

        sig = inspect.signature(control.get_run_summary)
        accepts_versions = all(
            name in sig.parameters
            for name in (
                "parser_version",
                "typed_parser_version",
                "stateful_parser_version",
            )
        ) or any(
            param.kind is inspect.Parameter.VAR_KEYWORD
            for param in sig.parameters.values()
        )
        if accepts_versions:
            summary = control.get_run_summary(
                control_run_id,
                parser_version=PAGE_DOCUMENT_VERSION,
                typed_parser_version=TYPED_BRONZE_PARSER_VERSION,
                stateful_parser_version=DISCOVERY_PARSER_VERSION,
            )
            summary_is_versioned = True
        else:
            summary = control.get_run_summary(control_run_id)
    else:
        summary = control.get_run_summary(control_run_id)
    if summary is None:
        raise RuntimeError("FBref freshness gate cannot find its control run")
    if enforcing:
        _require_fbref_publication_mode(summary)
    else:
        _require_fbref_nonpublishing_mode(summary)

    aggregate = summary.get("publication_scope_freshness")
    if not isinstance(aggregate, Mapping):
        # Rolling upgrade compatibility for summaries written before the
        # publication-critical split.
        aggregate = summary.get("current_scope_freshness")
    by_kind = summary.get("freshness_by_page_kind")
    if not isinstance(aggregate, Mapping) and not isinstance(by_kind, Mapping):
        raise RuntimeError(
            "FBref control summary has no current-scope freshness evidence"
        )

    violations = []
    warnings = []
    # #1324: on the publishing current run the gate measures the run's own
    # result.  Aged copies and expansion backlog of the whole frontier are
    # the scope's debt: reported (warning + XCom ``scope_debt``), not enforced.
    debt_mode = enforcing and normalized_run_type == "current"
    scope_debt = {}
    if debt_mode:
        target_counts = summary.get("target_counts")
        if not isinstance(target_counts, Mapping):
            target_counts = {}
        claimed = sum(int(count or 0) for count in target_counts.values())
        succeeded = int(target_counts.get("succeeded") or 0)
        if claimed > 0 and succeeded == 0:
            violations.append(
                "run_work_zero: fbref current run did no work: "
                f"succeeded=0 claimed={claimed}"
            )
    if normalized_run_type == "backfill":
        pending = _non_negative_metric(summary, "promotion_pending_match_count")
        if pending:
            (violations if enforcing else warnings).append(
                f"promotion_pending_match_count={pending}"
            )
    # Historical matches are excluded from the daily publication scope by
    # construction, so their backlog is a campaign metric, never a gate.
    historical_pending = _non_negative_metric(
        summary, "historical_pending_match_count"
    )
    if historical_pending:
        warnings.append(
            f"historical_pending_match_count={historical_pending}"
        )
    normalized_kinds = {}
    if isinstance(by_kind, Mapping):
        missing = sorted(FBREF_REQUIRED_CURRENT_PAGE_KINDS - set(by_kind))
        if missing:
            violations.append("missing_page_kinds=" + ",".join(missing))
        for raw_kind, raw_metrics in by_kind.items():
            kind = str(raw_kind)
            if kind not in FBREF_PUBLICATION_CURRENT_PAGE_KINDS:
                continue
            if not isinstance(raw_metrics, Mapping):
                violations.append(f"{kind}:invalid_metrics")
                continue
            expected_seconds = (
                FBREF_CURRENT_SCOPE_FRESHNESS_HOURS[kind] * 60 * 60
            )
            try:
                reported_seconds = int(raw_metrics.get("sla_seconds", -1))
            except (TypeError, ValueError):
                reported_seconds = -1
            total = _non_negative_metric(raw_metrics, "total_targets")
            stale = _non_negative_metric(raw_metrics, "stale_targets")
            never = _non_negative_metric(raw_metrics, "never_fetched_targets")
            if reported_seconds <= 0 or reported_seconds > expected_seconds:
                violations.append(
                    f"{kind}:sla_seconds={reported_seconds}>"
                    f"{expected_seconds}"
                )
            if total == 0 and kind != "squad":
                violations.append(f"{kind}:total_targets=0")
            aged, stale_never, exact_split = _freshness_stale_split(raw_metrics)
            if stale and not exact_split:
                warnings.append(f"{kind}:legacy_freshness_split=conservative")
            if debt_mode and stale:
                scope_debt[kind] = {
                    "stale": stale,
                    "never_fetched": never,
                    "aged": aged,
                }
                warnings.append(
                    f"scope_debt:{kind}:stale={stale},never_fetched={never},"
                    f"aged={aged}"
                )
            elif aged:
                violations.append(
                    f"{kind}:stale={stale},never_fetched={never},aged={aged}"
                )
            elif stale:
                warnings.append(
                    f"{kind}:expansion_backlog="
                    f"{stale},never_fetched={never}"
                )
            normalized_kinds[kind] = {
                "sla_seconds": reported_seconds,
                "total_targets": total,
                "stale_targets": stale,
                "never_fetched_targets": never,
                "stale_never_fetched_targets": stale_never,
                "aged_targets": aged,
                "aged_targets_exact": exact_split,
            }

    normalized_aggregate = {}
    if isinstance(aggregate, Mapping):
        total = _non_negative_metric(aggregate, "total_targets")
        stale = _non_negative_metric(aggregate, "stale_targets")
        never = _non_negative_metric(aggregate, "never_fetched_targets")
        within_sla = aggregate.get("all_within_sla") is True
        aged, stale_never, exact_split = _freshness_stale_split(aggregate)
        if stale and not exact_split:
            warnings.append("current_scope:legacy_freshness_split=conservative")
        if total == 0:
            violations.append("current_scope:total_targets=0")
        if debt_mode and (stale or not within_sla):
            scope_debt["current_scope"] = {
                "stale": stale,
                "never_fetched": never,
                "aged": aged,
            }
            warnings.append(
                f"scope_debt:current_scope:stale={stale},never_fetched={never},"
                f"aged={aged},all_within_sla={within_sla}"
            )
        elif aged:
            violations.append(
                "current_scope:"
                f"stale={stale},never_fetched={never},aged={aged},"
                f"all_within_sla={within_sla}"
            )
        elif stale or not within_sla:
            # Same split as per-kind above: backlog widens the scope, it does
            # not rot it.  ``all_within_sla`` is reported by the control plane
            # over the same population, so it flips for backlog alone too.
            warnings.append(
                "current_scope:expansion_backlog="
                f"{stale},never_fetched={never},"
                f"all_within_sla={within_sla}"
            )
        normalized_aggregate = {
            "total_targets": total,
            "stale_targets": stale,
            "never_fetched_targets": never,
            "stale_never_fetched_targets": stale_never,
            "aged_targets": aged,
            "aged_targets_exact": exact_split,
            "all_within_sla": within_sla,
        }

    if violations and not enforcing:
        # The run proved it cannot publish, so a rotten publication scope is
        # somebody else's alarm: reporting it as this run's failure would only
        # stop the historical lane from ever moving.
        warnings.extend("advisory:" + violation for violation in violations)
        violations = []
    if violations:
        from airflow.exceptions import AirflowException, AirflowFailException

        # A verdict checked under the publication lock cannot change on retry.
        # The backfill preflight runs before that lock and remains retryable so
        # a concurrent current refresh may finish first.
        error_type = AirflowFailException if fail_fast else AirflowException
        raise error_type(
            "FBref current-scope freshness failed: " + "; ".join(violations)
        )
    if warnings:
        logger.warning(
            "FBref current-scope freshness passed with warnings: %s",
            "; ".join(warnings),
        )
    if not enforcing:
        status = "advisory"
    elif scope_debt:
        status = "passed_with_debt"
    else:
        status = "passed"
    result = {
        "status": status,
        "run_type": normalized_run_type,
        "publication_scope_freshness": normalized_aggregate,
        "freshness_by_page_kind": normalized_kinds,
        "warnings": warnings,
    }
    if debt_mode and summary_is_versioned and (
        os.environ.get(FBREF_ACCEPTANCE_OUTPUT_ROOT_ENV)
        or not os.environ.get("PYTEST_CURRENT_TEST")
    ):
        result["scope_debt"] = scope_debt
        try:
            cache_path = _freshness_summary_cache_path(control_run_id)
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            cache_payload = {
                "control_run_id": control_run_id,
                "updated_at": str(summary.get("updated_at") or ""),
                "parser_version": PAGE_DOCUMENT_VERSION,
                "typed_parser_version": TYPED_BRONZE_PARSER_VERSION,
                "stateful_parser_version": DISCOVERY_PARSER_VERSION,
                "summary": summary,
            }
            cache_path.write_text(
                json.dumps(cache_payload, default=str), encoding="utf-8"
            )
        except OSError:
            logger.debug("Skipping freshness summary cache write", exc_info=True)
    elif debt_mode:
        result["scope_debt"] = scope_debt
    return result


def _control_run_id(*, airflow_run_id: str, dag_id: str) -> str:
    from scrapers.fbref.control import make_control_run_id

    return make_control_run_id(airflow_run_id, dag_id=dag_id)


def _json_safe_control_result(result: Mapping[str, object]) -> dict:
    """Keep control-task XComs JSON-safe across UUID/datetime drivers."""

    safe = {}
    for key, value in result.items():
        if value is None or isinstance(value, (bool, int, float, str)):
            safe[str(key)] = value
        elif hasattr(value, "isoformat"):
            safe[str(key)] = value.isoformat()
        else:
            safe[str(key)] = str(value)
    return safe


def _fbref_acceptance_output_root() -> Path:
    configured = os.environ.get(
        FBREF_ACCEPTANCE_OUTPUT_ROOT_ENV,
        DEFAULT_FBREF_ACCEPTANCE_OUTPUT_ROOT,
    ).strip()
    path = Path(configured)
    if not configured or not path.is_absolute():
        raise ValueError(
            f"{FBREF_ACCEPTANCE_OUTPUT_ROOT_ENV} must be an absolute path"
        )
    return path.resolve()


def _fbref_raw_baseline_path(control_run_id: object) -> Path:
    import uuid

    normalized = str(uuid.UUID(str(control_run_id)))
    return (
        _fbref_acceptance_output_root()
        / normalized
        / FBREF_RAW_BASELINE_FILENAME
    )


def capture_fbref_raw_baseline(
    *, airflow_run_id: str, dag_id: str
) -> dict:
    """Persist one immutable pre-source inventory outside the raw prefix."""

    from scrapers.fbref.raw_audit import (
        capture_and_write_raw_inventory,
        capture_incremental_raw_baseline,
        open_authenticated_raw_inventory_cache,
        raw_baseline_anchor,
    )
    from scrapers.fbref.raw_store import RawPageStore

    control_run_id = _control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    path = _fbref_raw_baseline_path(control_run_id)
    control = _control_store()
    if _fbref_full_bucket_raw_audit() or dag_id in {
        "dag_replay_fbref",
        "dag_replay_fbref_bronze",
    }:
        reuse_inventory = None
        if not (path.exists() or path.is_symlink()):
            reuse_inventory = open_authenticated_raw_inventory_cache(
                _fbref_acceptance_output_root(), control
            )
        path, inventory, idempotent = capture_and_write_raw_inventory(
            RawPageStore.from_env(optional=False),
            path,
            reuse_inventory=reuse_inventory,
        )
    else:
        path, inventory, idempotent = capture_incremental_raw_baseline(
            RawPageStore.from_env(optional=False),
            path,
        )
    anchor = raw_baseline_anchor(
        inventory.summary, inventory.baseline_sha256
    )
    anchored = control.record_raw_baseline(control_run_id, anchor)
    result = {
        "status": "captured",
        "control_run_id": control_run_id,
        "object_count": int(inventory.summary["object_count"]),
        "encoded_bytes": int(inventory.summary["encoded_bytes"]),
        "fingerprint_sha256": str(
            inventory.summary["fingerprint_sha256"]
        ),
        "baseline_sha256": inventory.baseline_sha256,
        "baseline_path": str(path),
        "idempotent": bool(idempotent or anchored.get("idempotent")),
        "control_anchored": True,
    }
    logger.info("FBref raw baseline: %s", json.dumps(result, sort_keys=True))
    return result


def audit_fbref_raw_integrity(
    *,
    airflow_run_id: str,
    dag_id: str,
    run_type: str,
    source_control_run_id: Optional[str] = None,
) -> dict:
    """Gate Airflow publication on content-hashed raw evidence."""

    from scrapers.fbref.raw_audit import (
        audit_raw_fetches,
        audit_raw_fetches_incremental,
        cleanup_anchored_raw_inventory_indexes,
        load_audit_artifact,
        load_inventory_baseline,
        load_successful_run_attempts,
        open_disk_backed_inventory,
        promote_raw_inventory_cache,
        raw_baseline_anchor,
        successful_attempt_snapshot,
        write_audit_artifact,
    )
    from scrapers.fbref.raw_store import RawPageStore

    normalized_run_type = str(run_type).strip().casefold()
    if normalized_run_type not in {"current", "backfill", "replay"}:
        raise ValueError(f"Unknown FBref run_type: {run_type!r}")
    processing_run_id = _control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    if normalized_run_type == "replay":
        if not source_control_run_id:
            raise ValueError("FBref replay raw audit requires source_control_run_id")
        audited_run_id = str(uuid.UUID(str(source_control_run_id).strip()))
    else:
        if source_control_run_id not in (None, ""):
            raise ValueError(
                "source_control_run_id is valid only for FBref replay"
            )
        audited_run_id = processing_run_id

    control = _control_store()
    root = _fbref_acceptance_output_root()
    baseline_path = _fbref_raw_baseline_path(processing_run_id)
    expected_anchor = control.get_raw_baseline(processing_run_id)
    if expected_anchor is None:
        raise RuntimeError(
            "FBref raw baseline has no immutable control-plane anchor"
        )

    existing_audit = control.get_raw_audit(processing_run_id)
    if existing_audit is not None:
        baseline_summary, baseline_sha256 = load_inventory_baseline(
            baseline_path
        )
        actual_anchor = raw_baseline_anchor(
            baseline_summary, baseline_sha256
        )
        if dict(expected_anchor) != actual_anchor:
            raise RuntimeError(
                "FBref raw baseline does not match its immutable "
                "control-plane anchor"
            )
        expected_existing = {
            "status": "passed",
            "run_type": normalized_run_type,
            "audited_control_run_id": audited_run_id,
            "processing_control_run_id": processing_run_id,
            "zero_delta_required": normalized_run_type == "replay",
        }
        if any(
            existing_audit.get(key) != value
            for key, value in expected_existing.items()
        ):
            raise RuntimeError(
                "Existing FBref raw audit anchor has the wrong run contract"
            )
        sealed_snapshot = control.seal_raw_fetch_attempts(audited_run_id)
        if (
            int(sealed_snapshot["successful_attempt_count"])
            != int(existing_audit["successful_attempt_count"])
            or str(sealed_snapshot["successful_attempt_ids_sha256"])
            != str(existing_audit["attempt_snapshot_sha256"])
        ):
            raise RuntimeError(
                "Existing FBref raw audit anchor differs from sealed attempts"
            )
        artifact_path = Path(str(existing_audit["artifact"]))
        if not artifact_path.is_absolute():
            raise RuntimeError("Existing FBref raw audit path is not absolute")
        try:
            artifact_path.parent.resolve().relative_to(root)
        except ValueError as exc:
            raise RuntimeError(
                "Existing FBref raw audit path is outside acceptance storage"
            ) from exc
        artifact, digest_path = load_audit_artifact(
            artifact_path,
            expected_sha256=str(existing_audit["artifact_sha256"]),
        )
        artifact_metadata = artifact.get("metadata") or {}
        if (
            str(artifact.get("status") or "") != "passed"
            or str(artifact.get("control_run_id") or "") != audited_run_id
            or int(artifact.get("successful_attempt_count") or -1)
            != int(existing_audit["successful_attempt_count"])
            or int(artifact.get("audited_attempt_count") or -1)
            != int(existing_audit["audited_attempt_count"])
            or list(artifact.get("failures") or [])
            or not isinstance(artifact_metadata, Mapping)
            or str(
                artifact_metadata.get("processing_control_run_id") or ""
            )
            != processing_run_id
            or str(
                artifact_metadata.get("raw_attempt_snapshot_sha256") or ""
            )
            != str(existing_audit["attempt_snapshot_sha256"])
        ):
            raise RuntimeError(
                "Existing FBref raw audit artifact differs from its anchor"
            )
        summary = {
            "status": "passed",
            "control_run_id": audited_run_id,
            "processing_control_run_id": processing_run_id,
            "successful_attempt_count": int(
                existing_audit["successful_attempt_count"]
            ),
            "audited_attempt_count": int(
                existing_audit["audited_attempt_count"]
            ),
            "failure_count": 0,
            "zero_delta_required": normalized_run_type == "replay",
            "attempt_snapshot_sha256": str(
                existing_audit["attempt_snapshot_sha256"]
            ),
            "artifact": str(artifact_path),
            "artifact_sha256": str(existing_audit["artifact_sha256"]),
            "sha256_sidecar": str(digest_path),
            "control_anchored": True,
            "idempotent": True,
        }
        summary["inventory_retention"] = (
            cleanup_anchored_raw_inventory_indexes(
                root,
                control,
                protected_control_run_ids={processing_run_id},
            )
        )
        logger.info(
            "FBref raw integrity: %s", json.dumps(summary, sort_keys=True)
        )
        return summary

    baseline = open_disk_backed_inventory(baseline_path)
    actual_anchor = raw_baseline_anchor(
        baseline.summary, baseline.baseline_sha256
    )
    if dict(expected_anchor) != actual_anchor:
        raise RuntimeError(
            "FBref raw baseline does not match its immutable control-plane "
            "anchor"
        )

    sealed_snapshot = control.seal_raw_fetch_attempts(audited_run_id)
    attempts = load_successful_run_attempts(control, audited_run_id)
    loaded_snapshot = successful_attempt_snapshot(attempts)
    comparable_seal = {
        key: sealed_snapshot[key]
        for key in (
            "schema_version",
            "successful_attempt_count",
            "successful_attempt_ids_sha256",
        )
    }
    if loaded_snapshot != comparable_seal:
        raise RuntimeError(
            "FBref successful-attempt evidence differs from its sealed "
            "control-plane snapshot"
        )
    metadata = {
        "airflow_run_id": str(airflow_run_id),
        "dag_id": str(dag_id),
        "processing_control_run_id": processing_run_id,
        "run_type": normalized_run_type,
        "raw_attempt_snapshot_sha256": str(
            loaded_snapshot["successful_attempt_ids_sha256"]
        ),
    }
    git_sha = str(os.environ.get("GIT_SHA") or "").strip()
    if git_sha:
        metadata["git_sha"] = git_sha
    audit_fn = (
        audit_raw_fetches
        if (_fbref_full_bucket_raw_audit() or normalized_run_type == "replay")
        else audit_raw_fetches_incremental
    )
    result = audit_fn(
        RawPageStore.from_env(optional=False),
        attempts,
        control_run_id=audited_run_id,
        baseline_inventory=baseline,
        require_baseline=True,
        require_nonempty=True,
        require_zero_delta=normalized_run_type == "replay",
        metadata=metadata,
    )
    resealed_snapshot = control.seal_raw_fetch_attempts(audited_run_id)
    if {
        key: resealed_snapshot[key]
        for key in comparable_seal
    } != comparable_seal:
        raise RuntimeError(
            "FBref successful-attempt evidence changed during raw audit"
        )
    artifact_path, digest_path = write_audit_artifact(
        result,
        _fbref_acceptance_output_root(),
        artifact_id=(
            processing_run_id if normalized_run_type == "replay" else None
        ),
    )
    artifact_sha256 = digest_path.read_text(encoding="ascii").split()[0]
    summary = {
        "status": str(result["status"]),
        "control_run_id": audited_run_id,
        "processing_control_run_id": processing_run_id,
        "successful_attempt_count": int(result["successful_attempt_count"]),
        "audited_attempt_count": int(result["audited_attempt_count"]),
        "failure_count": len(result["failures"]),
        "zero_delta_required": normalized_run_type == "replay",
        "attempt_snapshot_sha256": str(
            loaded_snapshot["successful_attempt_ids_sha256"]
        ),
        "artifact": str(artifact_path),
        "artifact_sha256": artifact_sha256,
        "sha256_sidecar": str(digest_path),
    }
    logger.info(
        "FBref raw integrity: %s", json.dumps(summary, sort_keys=True)
    )
    if result["status"] != "passed":
        raise RuntimeError(
            "FBref raw integrity failed; "
            f"failure_count={summary['failure_count']}; "
            f"artifact={artifact_path}"
        )
    anchored = control.record_raw_audit(
        processing_run_id,
        {
            "schema_version": "fbref-raw-audit-anchor-v1",
            "status": "passed",
            "run_type": normalized_run_type,
            "audited_control_run_id": audited_run_id,
            "processing_control_run_id": processing_run_id,
            "successful_attempt_count": summary[
                "successful_attempt_count"
            ],
            "audited_attempt_count": summary["audited_attempt_count"],
            "failure_count": summary["failure_count"],
            "zero_delta_required": summary["zero_delta_required"],
            "attempt_snapshot_sha256": summary[
                "attempt_snapshot_sha256"
            ],
            "artifact_sha256": artifact_sha256,
            "artifact": str(artifact_path),
        },
    )
    summary["inventory_cache"] = (
        promote_raw_inventory_cache(root, processing_run_id, control)
        if _fbref_full_bucket_raw_audit()
        else {"status": "skipped_incremental"}
    )
    summary["inventory_retention"] = cleanup_anchored_raw_inventory_indexes(
        root,
        control,
        protected_control_run_ids={processing_run_id},
    )
    summary["control_anchored"] = True
    summary["idempotent"] = bool(anchored.get("idempotent"))
    return summary


def initialize_fbref_run(
    *,
    airflow_run_id: str,
    dag_id: str,
    run_type: str,
    request_limit=DEFAULT_REQUEST_LIMIT,
    byte_limit_mb=DEFAULT_BYTE_LIMIT // MIB,
    shard_size=DEFAULT_SHARD_SIZE,
    reservation_mb=DEFAULT_REQUEST_RESERVATION_BYTES // MIB,
    domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
    bootstrap_only=False,
    dag_run_type=None,
    publishing=True,
    version_reparse=False,
) -> str:
    normalized_run_type = str(run_type).strip().casefold()
    reparse = _boolean_parameter(version_reparse, name="version_reparse")
    if reparse and normalized_run_type != "replay":
        raise ValueError("FBref version re-parse requires run_type=replay")
    if normalized_run_type == "backfill":
        if str(dag_id) != "dag_fbref_history_controller":
            raise RuntimeError("Legacy history DAG/driver is retired; use the one authorized controller")
        _require_history_controller_enabled()
        normalized_shard = _normalize_shard_size(shard_size)
        if normalized_shard > HISTORY_MAX_SHARD_SIZE:
            raise ValueError(
                f"History controller shard_size must be between 1 and {HISTORY_MAX_SHARD_SIZE}"
            )
        if _boolean_parameter(publishing, name="publishing"):
            raise ValueError("The history controller cannot publish downstream")
        request_limit, byte_limit_mb, canary = _history_run_limits(
            request_limit,
            byte_limit_mb,
            run_id=_control_run_id(airflow_run_id=airflow_run_id, dag_id=dag_id),
        )
        shard_size = 1 if canary else normalized_shard
        logger.info(
            "FBref history run limits: request_limit=%s byte_limit_mb=%s "
            "shard_size=%s canary_first_run=%s",
            request_limit,
            byte_limit_mb,
            shard_size,
            canary,
        )
    publishes = _boolean_parameter(publishing, name="publishing")
    if not publishes and normalized_run_type != "backfill":
        raise ValueError(
            "FBref non-publishing mode is supported only for backfill runs"
        )
    settings = _settings(
        run_type=run_type,
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=shard_size,
        reservation_mb=reservation_mb,
        domain_interval_seconds=domain_interval_seconds,
    )
    if normalized_run_type == "current":
        execution = validate_fbref_current_execution_mode(
            bootstrap_only=bootstrap_only,
            dag_run_type=dag_run_type,
            request_limit=request_limit,
            byte_limit_mb=byte_limit_mb,
            shard_size=shard_size,
        )
    else:
        if _boolean_parameter(bootstrap_only, name="bootstrap_only"):
            raise ValueError(
                "FBref bootstrap_only is supported only for current runs"
            )
        execution = {
            "bootstrap_only": False,
            "dag_run_type": (
                None
                if dag_run_type is None
                else str(dag_run_type).strip().casefold()
            ),
            # Durable evidence: the freshness gate and the publication fence
            # both refuse to soften for a run that did not declare itself
            # non-publishing here, before a single page was fetched.
            "execution_mode": (
                "version_reparse"
                if reparse
                else normalized_run_type
                if publishes
                else "history_nonpublishing"
            ),
            "publication_eligible": publishes,
            "profile": normalized_run_type,
        }
    control_execution = {
        "bootstrap_only": execution["bootstrap_only"],
        "dag_run_type": execution.get("dag_run_type"),
        "execution_mode": execution["execution_mode"],
        "publication_eligible": execution["publication_eligible"],
        "runtime_profile": execution["profile"],
    }
    with managed_fbref_pipeline(_pipeline()) as pipeline:
        run_id = pipeline.initialize_run(
            airflow_run_id=airflow_run_id,
            dag_id=dag_id,
            settings=settings,
            execution_metadata=control_execution,
        )
    logger.info(
        "FBref control run initialized: %s (%s, mode=%s)",
        run_id,
        run_type,
        execution["execution_mode"],
    )
    return run_id


def acquire_fbref_publication_lock(
    *,
    airflow_run_id: str,
    dag_id: str,
    ttl_seconds=FBREF_PUBLICATION_LOCK_TTL_SECONDS,
    queue=False,
) -> dict:
    """Fence every FBref Bronze publisher until publication is terminal."""

    run_id = _control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    result = _control_store().acquire_publication_lock(
        run_id,
        dag_id=dag_id,
        ttl_seconds=int(ttl_seconds),
        **({"queue": True} if queue else {}),
    )
    logger.info(
        "FBref publication lock acquired: owner=%s idempotent=%s",
        run_id,
        result.get("idempotent"),
    )
    return _json_safe_control_result(result)


def release_fbref_publication_lock(
    *,
    airflow_run_id: Optional[str] = None,
    dag_id: Optional[str] = None,
    control_run_id: Optional[str] = None,
) -> dict:
    """Idempotently release one exact publication generation."""

    import uuid

    if control_run_id is not None and str(control_run_id).strip():
        run_id = str(uuid.UUID(str(control_run_id).strip()))
    else:
        if not airflow_run_id or not dag_id:
            raise ValueError(
                "release requires control_run_id or Airflow DAG/run identity"
            )
        run_id = _control_run_id(
            airflow_run_id=airflow_run_id, dag_id=dag_id
        )
    result = _control_store().release_publication_lock(run_id)
    logger.info(
        "FBref publication lock release: owner=%s released=%s idempotent=%s",
        run_id,
        result.get("released"),
        result.get("idempotent"),
    )
    return _json_safe_control_result(result)


def finalize_fbref_publication_lock(
    *,
    airflow_run_id: str,
    dag_id: str,
    bootstrap_only=False,
    **context,
) -> dict:
    """Release exact locks while preserving an honest terminal DAG verdict."""

    from airflow.exceptions import AirflowException

    dag_run = context.get("dag_run")
    instances = (
        dag_run.get_task_instances() if dag_run is not None else []
    )
    states = {
        str(getattr(instance, "task_id", "")): str(
            getattr(instance, "state", "") or ""
        ).casefold()
        for instance in instances
    }
    acquire_state = states.get("acquire_publication_lock", "missing")
    plan_state = states.get("plan_backfill", "missing")
    bootstrap_mode = _boolean_parameter(
        bootstrap_only, name="bootstrap_only"
    )
    if bootstrap_mode:
        if str(dag_id) != FBREF_BOOTSTRAP_DAG_ID:
            raise AirflowException(
                "FBref bootstrap finalizer is allowed only for "
                f"{FBREF_BOOTSTRAP_DAG_ID}"
            )
        released = release_fbref_publication_lock(
            airflow_run_id=airflow_run_id, dag_id=dag_id
        )
        failed_states = {
            task_id: states.get(task_id, "missing")
            for task_id in FBREF_BOOTSTRAP_REQUIRED_TASK_IDS
            if states.get(task_id, "missing") != "success"
        }
        if failed_states:
            raise AirflowException(
                "FBref bootstrap lock was released, but its source verdict "
                "is red: "
                + json.dumps(failed_states, sort_keys=True)
            )
        return {
            **released,
            "bootstrap_only": True,
            "status": "released_after_successful_bootstrap",
        }

    canary_release_state = states.get(
        "release_canary_publication_lock", "missing"
    )
    canary_validation_state = states.get("validate_canary_run", "missing")
    if (
        acquire_state == "success"
        and canary_validation_state in {"success", "failed"}
    ):
        if (
            canary_validation_state == "success"
            and canary_release_state == "success"
        ):
            return {
                "released": True,
                "canary": True,
                "status": "released_by_canary_path",
            }
        release_fbref_publication_lock(
            airflow_run_id=airflow_run_id, dag_id=dag_id
        )
        raise AirflowException(
            "FBref canary lock was released, but its source verdict is red "
            f"(validation={canary_validation_state}, "
            f"release={canary_release_state})"
        )
    if acquire_state == "skipped" and plan_state == "success":
        return {
            "released": False,
            "dry_run": True,
            "status": "not_acquired",
        }
    if acquire_state != "success":
        raise AirflowException(
            "FBref publication lock was not acquired; final source verdict "
            f"fails closed (state={acquire_state})"
        )
    export_state = states.get("export_publication_scope", "missing")
    if (
        states.get("choose_publication_path", "missing") == "success"
        and export_state == "skipped"
    ):
        # Непубликующая историческая полоса не экспортирует downstream scope.
        # Доказательство берём не из состояний тасков, а из durable
        # метаданных рана — ветку можно выбрать шаблоном, метаданные пишутся
        # до первой страницы и переживают ретрай.
        run = _control_store().get_run(
            _control_run_id(airflow_run_id=airflow_run_id, dag_id=dag_id)
        )
        if run is None:
            raise AirflowException(
                "FBref non-publishing finalizer cannot find its control run"
            )
        _require_fbref_nonpublishing_mode(run)
        released = release_fbref_publication_lock(
            airflow_run_id=airflow_run_id, dag_id=dag_id
        )
        validate_state = states.get("validate_run", "missing")
        if validate_state != "success":
            raise AirflowException(
                "FBref non-publishing lock was released, but its source "
                f"verdict is red (validate_run={validate_state})"
            )
        return {
            **released,
            "publishing": False,
            "status": "released_after_nonpublishing_run",
        }
    # The Bronze verdict ends at the publication export. No downstream
    # transform is launched from this control path.
    released = release_fbref_publication_lock(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    if export_state == "success":
        return {
            **released,
            "status": "released_after_publication_export",
        }
    if export_state in {"skipped", "upstream_failed"}:
        raise AirflowException(
            "FBref publication lock released because publication never "
            f"started (state={export_state})"
        )
    raise AirflowException(
        "FBref publication export failed; lock released "
        f"(state={export_state})"
    )


def seed_fbref_competition_index(
    *, airflow_run_id: str, dag_id: str
) -> str:
    run_id = _control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    with managed_fbref_pipeline(_pipeline()) as pipeline:
        target_id = pipeline.seed_competition_index()
    logger.info("FBref run %s seeded %s", run_id, target_id)
    return target_id


def seed_fbref_historical_seasons(
    *,
    airflow_run_id: str,
    dag_id: str,
    request_limit=DEFAULT_REQUEST_LIMIT,
    byte_limit_mb=DEFAULT_BYTE_LIMIT // MIB,
    shard_size=DEFAULT_SHARD_SIZE,
    reservation_mb=DEFAULT_REQUEST_RESERVATION_BYTES // MIB,
) -> dict:
    run_id = _control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    settings = _settings(
        run_type="backfill",
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=shard_size,
        reservation_mb=reservation_mb,
    )
    metadata = (_control_store().get_run(run_id) or {}).get("metadata", {})
    with managed_fbref_pipeline(_pipeline()) as pipeline:
        # Campaign slices keep their exact cohort; ordinary backfill repairs the
        # full durable denominator before selecting unfinished historical roots.
        recovery = (
            pipeline.recover_all_schedule_discovery()
            if "history_campaign" not in metadata else None
        )
        result = pipeline.seed_historical_seasons(
            run_id=run_id, settings=settings, limit=int(shard_size),
            **({"seasons": metadata["history_seasons"]} if "history_campaign" in metadata else {}),
        )
    if recovery is not None:
        result["schedule_recovery"] = recovery
    logger.info("FBref backfill seed for %s: %s", run_id, result)
    return result


def run_recovery_wave(
    *,
    airflow_run_id: str,
    dag_id: str,
    page_kinds: Sequence[str],
    run_type: str,
    request_limit=DEFAULT_REQUEST_LIMIT,
    byte_limit_mb=DEFAULT_BYTE_LIMIT // MIB,
    shard_size=DEFAULT_SHARD_SIZE,
    reservation_mb=DEFAULT_REQUEST_RESERVATION_BYTES // MIB,
    deadline_seconds: float = RECOVERY_WAVE_DEADLINE_SECONDS,
    include_version_lag: Optional[bool] = None,
) -> dict:
    """Parse reusable successful raw before any live transport is opened."""

    if deadline_seconds <= 0:
        raise ValueError("recovery deadline must be positive")
    settings = _settings(
        run_type=run_type,
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=shard_size,
        reservation_mb=reservation_mb,
    )
    control_run_id = _control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    aggregate: dict[str, object] = {"batches": 0}
    history_slice = dag_id == "dag_fbref_history_controller"
    started = time.monotonic()
    with managed_fbref_pipeline(_pipeline()) as pipeline:
        while True:
            # Checked before the call so no batch starts past the budget; the
            # first batch always runs.  Остаток когорты — следующему рану (#2001).
            elapsed = time.monotonic() - started if aggregate["batches"] else 0.0
            if elapsed >= deadline_seconds:
                aggregate["recovery_budget_exhausted"] = True
                aggregate["recovery_budget_seconds"] = deadline_seconds
                logger.warning(
                    "FBref raw recovery budget exhausted after %s batch(es) in "
                    "%.0fs (budget %ss) — оставляю остаток когорты следующему "
                    "рану и перехожу к живым волнам",
                    aggregate["batches"],
                    elapsed,
                    deadline_seconds,
                )
                break
            result = pipeline.recover_unprocessed_wave(
                control_run_id,
                page_kinds=list(page_kinds),
                settings=settings,
                # Inside the batch too: one batch of 25 heavy pages ran 88 min
                # past a 30-min budget (#2071).
                deadline=started + deadline_seconds,
                **({"include_version_lag": include_version_lag}
                   if include_version_lag is not None else {}),
            ).as_dict()
            cohort_size = int(result.get("cohort_size") or 0)
            if cohort_size == 0:
                break
            parsed = int(result.get("parsed") or 0)
            # Retiring a target the parser can never accept shrinks the cohort for
            # good, so it is progress even though nothing was parsed.  A
            # dead-lettered record retires the same way (#1317), so the drain must
            # count it too or a cohort that only dead-letters looks stalled.
            retired = (
                int(result.get("contract_quarantined") or 0)
                + int(result.get("dead_lettered") or 0)
                + int(result.get("incomplete_match_exhausted") or 0)
            )
            aggregate["batches"] = int(aggregate["batches"]) + 1
            for key, value in result.items():
                if key == "failures":
                    aggregate.setdefault(key, [])
                    aggregate[key].extend(value)
                elif isinstance(value, bool):
                    aggregate[key] = bool(aggregate.get(key, False)) or value
                elif isinstance(value, int):
                    aggregate[key] = int(aggregate.get(key, 0)) + value
            budget_returned = int(result.get("budget_returned") or 0)
            if budget_returned:
                # The batch stopped at the deadline, so its untried pages say
                # nothing about a stall; they go back to the next run (#2071).
                aggregate["recovery_budget_exhausted"] = True
                aggregate["recovery_budget_seconds"] = deadline_seconds
                logger.warning(
                    "FBref raw recovery budget (%ss) ran out inside batch %s — "
                    "%s непочатых страниц(ы) возвращено следующему рану",
                    deadline_seconds,
                    aggregate["batches"],
                    budget_returned,
                )
                break
            if history_slice:
                break
            # A failed incomplete match leaves raw recovery for a fresh fetch.
            refetches = int(result.get("incomplete_match_refetches") or 0) + int(
                result.get("incomplete_match_settled") or 0
            )
            if parsed == 0 and retired == 0 and refetches == 0:
                # Расчистка сырья идёт ПЕРЕД живыми волнами, поэтому её тупик
                # раньше убивал весь ран: 31.07 три мёртвые season-страницы
                # зациклили recovery и роняли и кампанию, и daily при нулевом
                # расходе. Застрявшая когорта — повод не трогать её этим раном,
                # а не повод не собирать ничего (#1145 Э1).
                aggregate["recovery_stalled"] = True
                aggregate["recovery_stalled_cohort_size"] = cohort_size
                logger.warning(
                    "FBref raw recovery made no progress with %s observation(s) "
                    "still selected — оставляю когорту следующему рану и перехожу "
                    "к живым волнам",
                    cohort_size,
                )
                break
    aggregate.setdefault("cohort_size", 0)
    aggregate.setdefault("parsed", 0)
    aggregate.setdefault("recovery_stalled", False)
    aggregate.setdefault("recovery_budget_exhausted", False)
    aggregate.setdefault("budget_returned", 0)
    logger.info(
        "FBref raw recovery drain: %s",
        json.dumps(aggregate, sort_keys=True),
    )
    return aggregate


def _process_group_exists(process_group_id: int) -> bool:
    """Probe the group itself; an exited leader says nothing about children."""

    try:
        os.killpg(int(process_group_id), 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _wait_for_process_group_exit(
    process_group_id: int, *, deadline: float
) -> bool:
    """Wait only until the supplied monotonic deadline for the whole group."""

    while _process_group_exists(process_group_id):
        remaining = float(deadline) - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(0.1, remaining))
    return True


def _terminate_process_group(
    process, process_group_id: Optional[int] = None
) -> tuple[str, str]:
    """Terminate the runner tree without an unbounded final wait."""

    pgid = int(
        process_group_id
        if process_group_id is not None
        else process.pid
    )

    def signal_group(sig) -> bool:
        try:
            os.killpg(pgid, sig)
        except ProcessLookupError:
            return False
        except OSError as exc:
            raise RuntimeError(
                f"could not signal FBref live process group {pgid}"
            ) from exc
        return True

    def partial(exc: BaseException) -> tuple[str, str]:
        return (
            getattr(exc, "stdout", None)
            or getattr(exc, "output", None)
            or "",
            getattr(exc, "stderr", None) or "",
        )

    try:
        term_deadline = (
            time.monotonic() + LIVE_WAVES_TERMINATION_GRACE_SECONDS
        )
        term_sent = signal_group(signal.SIGTERM)
        term_output: tuple[str, str]
        try:
            term_output = process.communicate(
                timeout=LIVE_WAVES_TERMINATION_GRACE_SECONDS
            )
        except subprocess.TimeoutExpired as term_exc:
            term_output = partial(term_exc)
    except BaseException:
        # A second cancellation while TERM cleanup is running must not leave
        # the detached group alive. Do not mask it after issuing SIGKILL.
        kill_deadline = time.monotonic() + LIVE_WAVES_KILL_GRACE_SECONDS
        kill_sent = signal_group(signal.SIGKILL)
        try:
            process.communicate(timeout=LIVE_WAVES_KILL_GRACE_SECONDS)
        except BaseException:
            pass
        if kill_sent and not _wait_for_process_group_exit(
            pgid, deadline=kill_deadline
        ):
            logger.critical(
                "FBref live process group %s still exists after SIGKILL", pgid
            )
        raise

    if not term_sent or _wait_for_process_group_exit(
        pgid, deadline=term_deadline
    ):
        return term_output

    kill_deadline = time.monotonic() + LIVE_WAVES_KILL_GRACE_SECONDS
    kill_sent = signal_group(signal.SIGKILL)
    kill_output = ("", "")
    try:
        kill_output = process.communicate(timeout=LIVE_WAVES_KILL_GRACE_SECONDS)
    except subprocess.TimeoutExpired as kill_exc:
        kill_output = partial(kill_exc)
    if kill_sent and not _wait_for_process_group_exit(
        pgid, deadline=kill_deadline
    ):
        raise RuntimeError(
            f"FBref live process group {pgid} survived SIGKILL grace"
        )
    return kill_output if any(kill_output) else term_output


def _spawn_live_runner(
    command, lifecycle: _LiveRunnerLifecycle, camoufox_profile: str = ""
) -> None:
    """Populate caller-owned state before arming cancellation exceptions."""

    handler_state, previous_handler = (
        _install_live_runner_sigterm_handler()
    )
    lifecycle.handler_state = handler_state
    lifecycle.previous_sigterm_handler = previous_handler
    lifecycle.handler_installed = True
    if handler_state["pending_signum"] is not None:
        pending_signum = int(handler_state["pending_signum"])
        handler_state["pending_signum"] = None
        raise _LiveRunnerTermination(pending_signum)
    lifecycle.process = subprocess.Popen(
        command,
        env=_live_runner_environment(camoufox_profile),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    # start_new_session makes the child's PID the durable PGID even if the
    # leader exits before cleanup begins. Keep it in caller-owned state so a
    # signal immediately after this helper returns can still reap the group.
    lifecycle.process_group_id = int(lifecycle.process.pid)
    handler_state["armed"] = True
    if handler_state["pending_signum"] is not None:
        pending_signum = int(handler_state["pending_signum"])
        handler_state["pending_signum"] = None
        handler_state["armed"] = False
        raise _LiveRunnerTermination(pending_signum)


def run_fbref_live_waves(
    *,
    airflow_run_id: str,
    dag_id: str,
    worker_id: str,
    page_kinds: Sequence[str],
    run_type: str,
    request_limit=DEFAULT_REQUEST_LIMIT,
    byte_limit_mb=DEFAULT_BYTE_LIMIT // MIB,
    shard_size=DEFAULT_SHARD_SIZE,
    reservation_mb=DEFAULT_REQUEST_RESERVATION_BYTES // MIB,
    domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
    max_batches: int = FBREF_MAX_LIVE_BATCHES,
    deadline_seconds: float = 0,
    camoufox_profile: str = "",
) -> dict:
    """Run all bounded live batches in one warm, unforked subprocess."""

    validate_fbref_runtime_limits(
        run_type=run_type,
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=shard_size,
    )
    normalized_batches = _normalize_live_batch_count(max_batches)
    # Refuse a malformed conf value before any control run is claimed.
    camoufox_profile = _normalize_camoufox_profile(camoufox_profile)
    if run_type == "backfill":
        if dag_id != "dag_fbref_history_controller":
            raise RuntimeError("Legacy history runner is retired")
        normalized_shard = _normalize_shard_size(shard_size)
        if (
            normalized_shard > HISTORY_MAX_SHARD_SIZE
            or normalized_batches > HISTORY_MAX_BATCHES
            or not 0 < float(deadline_seconds) <= HISTORY_WAVE_DEADLINE_SECONDS
        ):
            raise ValueError(
                f"History slice must stay at most {HISTORY_MAX_SHARD_SIZE} pages per batch, "
                f"at most {HISTORY_MAX_BATCHES} batches, with a bounded deadline"
            )
        request_limit, byte_limit_mb, canary = _history_run_limits(
            request_limit,
            byte_limit_mb,
            run_id=_control_run_id(airflow_run_id=airflow_run_id, dag_id=dag_id),
        )
        shard_size = 1 if canary else normalized_shard
        # Re-admit at wave start: setup and raw recovery have already finished,
        # so reserve only post-wave audit/validation/lock-release overhead and
        # recompute both batch count and wave deadline against the slice cutoff.
        admission = guard_fbref_history_slice(
            max_batches=normalized_batches,
            shard_size=shard_size,
            include_setup=False,
        )
        normalized_batches = min(normalized_batches, admission["admitted_batches"])
        wave_cutoff = datetime.fromisoformat(admission["deadline"]) - timedelta(
            minutes=HISTORY_POST_WAVE_OVERHEAD_MINUTES
        )
        remaining = (wave_cutoff - datetime.now(timezone.utc)).total_seconds()
        deadline_seconds = min(float(deadline_seconds), max(remaining, 1.0))
    command = [
        _legacy_scraper_python(),
        LIVE_WAVES_RUNNER,
        "--control-run-id",
        _control_run_id(airflow_run_id=airflow_run_id, dag_id=dag_id),
        "--parent-pid",
        str(os.getpid()),
        "--worker-id",
        worker_id,
        "--page-kinds",
        ",".join(page_kinds),
        "--run-type",
        run_type,
        "--request-limit",
        str(request_limit),
        "--byte-limit-mb",
        str(byte_limit_mb),
        "--shard-size",
        str(shard_size),
        "--reservation-mb",
        str(reservation_mb),
        "--domain-interval-seconds",
        str(domain_interval_seconds),
        "--max-batches",
        str(normalized_batches),
        "--deadline-seconds",
        str(float(deadline_seconds)),
    ]
    if run_type == "backfill" and not canary:
        command.extend(
            [
                "--parse-every-n-batches",
                str(HISTORY_PARSE_EVERY_N_BATCHES),
                "--parse-group-pages",
                str(HISTORY_PARSE_GROUP_PAGES),
            ]
        )
    elif (
        run_type == "current"
        and int(shard_size) > 1
        and int(request_limit) > FBREF_CANARY_REQUEST_LIMIT
    ):
        command.extend(["--parse-group-pages", str(int(shard_size))])
    lifecycle = _LiveRunnerLifecycle()
    stdout = ""
    stderr = ""
    process_group_terminated = False
    synchronous_abort_attempted = False
    try:
        try:
            # The spawn and every instruction after it execute inside this
            # outer exception table. Lifecycle state is caller-owned, so a
            # signal on an inner TimeoutExpired-handler boundary still reaches
            # the one cleanup path below.
            _spawn_live_runner(command, lifecycle, camoufox_profile)
            process = lifecycle.process
            process_group_id = lifecycle.process_group_id
            if process is None or process_group_id is None:
                raise RuntimeError(
                    "FBref live runner spawn did not return a PGID"
                )
            stdout, stderr = process.communicate(
                timeout=LIVE_WAVES_TIMEOUT_SECONDS
            )
            if _process_group_exists(process_group_id):
                raise RuntimeError(
                    "FBref live runner exited while descendants remained in "
                    f"its process group {process_group_id}"
                )
        except subprocess.TimeoutExpired as exc:
            if lifecycle.handler_state is not None:
                lifecycle.handler_state["armed"] = False
            process = lifecycle.process
            process_group_id = lifecycle.process_group_id
            if process is None or process_group_id is None:
                raise RuntimeError(
                    "FBref live runner timed out before its PGID was recorded"
                ) from exc
            stdout, stderr = _terminate_process_group(
                process, process_group_id
            )
            process_group_terminated = True
            logger.warning(
                "FBref live runner timed out.\nstdout:\n%s\nstderr:\n%s",
                _decoded_stream(stdout),
                _decoded_stream(stderr),
            )
            _log_partial_live_result(stdout)
            message = (
                "FBref live runner exceeded "
                f"{LIVE_WAVES_TIMEOUT_SECONDS}s"
            )
            _abort_failed_live_subprocess(
                airflow_run_id=airflow_run_id,
                dag_id=dag_id,
                error_class="LiveWavesSubprocessTimeout",
                error_message=message,
            )
            synchronous_abort_attempted = True
            raise RuntimeError(
                message + " and its process group was killed"
            ) from exc
    except BaseException as exc:
        if lifecycle.handler_state is not None:
            lifecycle.handler_state["armed"] = False
        process = lifecycle.process
        process_group_id = lifecycle.process_group_id
        if process is not None and not process_group_terminated:
            if process_group_id is None:
                process_group_id = int(process.pid)
            stdout, stderr = _terminate_process_group(
                process, process_group_id
            )
            process_group_terminated = True
            logger.warning(
                "FBref live runner was externally interrupted; its process "
                "group was terminated.\nstdout:\n%s\nstderr:\n%s",
                _decoded_stream(stdout),
                _decoded_stream(stderr),
            )
            _log_partial_live_result(stdout)
        if not synchronous_abort_attempted:
            _abort_failed_live_subprocess(
                airflow_run_id=airflow_run_id,
                dag_id=dag_id,
                error_class="LiveWavesExternalInterruption",
                error_message=(
                    "FBref live runner was interrupted by "
                    f"{type(exc).__name__}"
                ),
            )
        raise
    finally:
        if lifecycle.process is not None:
            for pipe in (
                getattr(lifecycle.process, "stdout", None),
                getattr(lifecycle.process, "stderr", None),
            ):
                if pipe is not None:
                    try:
                        pipe.close()
                    except Exception:  # noqa: BLE001 - best-effort pipe close
                        pass
            poll = getattr(lifecycle.process, "poll", None)
            if callable(poll):
                try:
                    poll()
                except Exception:  # noqa: BLE001 - best-effort child reap
                    pass
        if lifecycle.handler_installed:
            if lifecycle.handler_state is not None:
                lifecycle.handler_state["armed"] = False
            signal.signal(
                signal.SIGTERM, lifecycle.previous_sigterm_handler
            )
            pending_signum = (
                None
                if lifecycle.handler_state is None
                else lifecycle.handler_state["pending_signum"]
            )
            if pending_signum is not None and sys.exception() is None:
                lifecycle.handler_state["pending_signum"] = None
                raise _LiveRunnerTermination(int(pending_signum))

    if stderr:
        logger.info("FBref live runner stderr:\n%s", stderr.strip())
    if process.returncode != 0:
        message = (
            "FBref live runner failed with exit code "
            f"{process.returncode}"
        )
        # A runner killed outright (SIGKILL from outside, OOM) leaves a
        # non-zero code and its accumulated stdout, with no exception here.
        _log_partial_live_result(stdout)
        _abort_failed_live_subprocess(
            airflow_run_id=airflow_run_id,
            dag_id=dag_id,
            error_class="LiveWavesSubprocessFailure",
            error_message=message,
        )
        raise RuntimeError(message)
    try:
        result = _parse_prefixed_result(stdout, LIVE_WAVES_RESULT_PREFIX)
    except Exception as exc:
        _log_partial_live_result(stdout)
        _abort_failed_live_subprocess(
            airflow_run_id=airflow_run_id,
            dag_id=dag_id,
            error_class="LiveWavesResultMissing",
            error_message=str(exc),
        )
        raise
    if run_type == "backfill":
        result.update(
            canary_first_run=canary,
            request_limit=int(request_limit),
            byte_limit_mb=int(byte_limit_mb),
            shard_size=int(shard_size),
            admitted_batches=normalized_batches,
        )
    logger.info("FBref live waves: %s", json.dumps(result, sort_keys=True))
    return result


def _log_partial_live_result(stdout) -> None:
    """Name what a killed runner had already finished; never raise."""

    try:
        # Not _decoded_stream: that one truncates to the last 8000 characters
        # for the diagnostic dump, which can cut a progress document in half or
        # drop it behind later library noise.  The protocol is parsed from the
        # whole stream.
        if isinstance(stdout, bytes):
            text = stdout.decode("utf-8", "replace")
        else:
            text = "" if stdout is None else str(stdout)
        partial = _parse_prefixed_result(text, LIVE_WAVES_PROGRESS_PREFIX)
    except Exception:  # noqa: BLE001 - the task fails on its own cause
        logger.warning("FBref live waves left no partial result document")
        return
    logger.warning(
        "FBref live waves partial result: %s",
        json.dumps(partial, sort_keys=True),
    )


def _abort_failed_live_subprocess(
    *,
    airflow_run_id: str,
    dag_id: str,
    error_class: str,
    error_message: str,
) -> None:
    """Synchronously release the failed live run's leases and reservations."""

    try:
        abort_fbref_run(
            airflow_run_id=airflow_run_id,
            dag_id=dag_id,
            error_class=error_class,
            error_message=error_message,
        )
    except Exception:  # noqa: BLE001 - preserve the subprocess root cause
        logger.exception(
            "Could not synchronously abort FBref control run after live "
            "subprocess failure"
        )


def _decoded_stream(stream) -> str:
    """Best-effort text of a killed subprocess stream (bytes or str, may be None)."""
    if stream is None:
        return "<empty>"
    if isinstance(stream, bytes):
        stream = stream.decode("utf-8", "replace")
    text = str(stream).strip()
    return text[-8000:] if text else "<empty>"


def _parse_prefixed_result(stdout: str, prefix: str) -> dict:
    """Return the last exact runner document, ignoring library noise."""

    for line in reversed(stdout.splitlines()):
        if line.startswith(prefix):
            return json.loads(line[len(prefix):])
    raise RuntimeError("FBref runner subprocess emitted no result document")


def parse_fbref_wave(
    *,
    airflow_run_id: str,
    dag_id: str,
    page_kinds: Sequence[str],
    run_type: str,
    source_control_run_id: Optional[str] = None,
    request_limit=DEFAULT_REQUEST_LIMIT,
    byte_limit_mb=DEFAULT_BYTE_LIMIT // MIB,
    shard_size=DEFAULT_SHARD_SIZE,
    reservation_mb=DEFAULT_REQUEST_RESERVATION_BYTES // MIB,
    acceptance_replay=False,
) -> dict:
    settings = _settings(
        run_type=run_type,
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=shard_size,
        reservation_mb=reservation_mb,
    )
    normalized_source_run_id = (
        None
        if source_control_run_id is None
        or not str(source_control_run_id).strip()
        else str(source_control_run_id).strip()
    )
    if settings.run_type == "replay" and normalized_source_run_id is None:
        raise ValueError("Replay requires source_control_run_id")
    normalized_acceptance_replay = _boolean_parameter(
        acceptance_replay, name="acceptance_replay"
    )
    with managed_fbref_pipeline(_pipeline()) as pipeline:
        result = pipeline.parse_wave(
            _control_run_id(airflow_run_id=airflow_run_id, dag_id=dag_id),
            page_kinds=list(page_kinds),
            settings=settings,
            source_run_id=normalized_source_run_id,
            acceptance_replay=normalized_acceptance_replay,
        ).as_dict()
    logger.info("FBref offline parse wave: %s", json.dumps(result, sort_keys=True))
    return result


def drain_fbref_replay(
    *,
    airflow_run_id: str,
    dag_id: str,
    page_kinds: Sequence[str],
    run_type: str,
    source_control_run_id: Optional[str] = None,
    request_limit=0,
    byte_limit_mb=0,
    shard_size=DEFAULT_SHARD_SIZE,
    reservation_mb=DEFAULT_REQUEST_RESERVATION_BYTES // MIB,
    max_waves: int,
) -> dict:
    """Drain every eligible replay observation with a finite progress guard."""

    settings = _settings(
        run_type=run_type,
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=shard_size,
        reservation_mb=reservation_mb,
    )
    if settings.run_type != "replay":
        raise ValueError("Replay drain requires run_type=replay")
    normalized_source_run_id = (
        None
        if source_control_run_id is None
        or not str(source_control_run_id).strip()
        else str(source_control_run_id).strip()
    )
    if normalized_source_run_id is None:
        raise ValueError("Replay requires source_control_run_id")
    if type(max_waves) is int:
        wave_limit = max_waves
    elif isinstance(max_waves, str) and max_waves.strip().isdecimal():
        wave_limit = int(max_waves.strip())
    else:
        raise ValueError("max_waves must be an integer")
    if not 1 <= wave_limit <= FBREF_PRODUCTION_SAFETY_REQUEST_LIMIT + 1:
        raise ValueError(
            "max_waves must be between 1 and "
            f"{FBREF_PRODUCTION_SAFETY_REQUEST_LIMIT + 1}"
        )

    processing_run_id = _control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    totals = {
        "claimed": 0,
        "parsed": 0,
        "typed_promoted": 0,
        "seeded": 0,
        "skipped_ineligible": 0,
        "contract_quarantined": 0,
        "dead_lettered": 0,
    }
    completed_waves = 0
    with managed_fbref_pipeline(_pipeline()) as pipeline:
        for _wave_number in range(1, wave_limit + 1):
            wave = pipeline.parse_wave(
                processing_run_id,
                page_kinds=list(page_kinds),
                settings=settings,
                source_run_id=normalized_source_run_id,
            ).as_dict()
            try:
                cohort_size = int(wave["cohort_size"])
                claimed = int(wave["claimed"])
            except (KeyError, TypeError, ValueError) as exc:
                raise RuntimeError(
                    "FBref replay drain returned invalid progress evidence"
                ) from exc
            if (
                cohort_size < 0
                or cohort_size > settings.shard_size
                or claimed < 0
                or claimed > cohort_size
            ):
                raise RuntimeError(
                    "FBref replay drain returned invalid progress evidence"
                )
            if cohort_size == 0:
                result = {
                    "status": "drained",
                    "waves": completed_waves,
                    "max_waves": wave_limit,
                    **totals,
                }
                logger.info(
                    "FBref replay drain: %s",
                    json.dumps(result, sort_keys=True),
                )
                return result
            if claimed == 0:
                raise RuntimeError(
                    "FBref replay drain made no progress with "
                    f"{cohort_size} candidates still visible"
                )
            completed_waves += 1
            for field in totals:
                try:
                    value = int(wave.get(field) or 0)
                except (TypeError, ValueError) as exc:
                    raise RuntimeError(
                        "FBref replay drain returned invalid progress evidence"
                    ) from exc
                if value < 0:
                    raise RuntimeError(
                        "FBref replay drain returned invalid progress evidence"
                    )
                totals[field] += value

    raise RuntimeError(
        "FBref replay did not drain within "
        f"{wave_limit} waves; refusing to continue with raw pages unparsed"
    )


# Version re-parse (#1332) yields the publication lock to current refresh and
# history slices.  It does no work from a current window start until current
# had time to queue for the lock, nor inside a history admission window, and
# stops claiming pages early enough before the next of either for one group
# write (7-16 min) and the DAG tail.
FBREF_REPARSE_MAX_SECONDS = 2 * 60 * 60
FBREF_REPARSE_STOP_MARGIN_SECONDS = 45 * 60
FBREF_REPARSE_CURRENT_START_GRACE_SECONDS = 30 * 60
# A group already claimed is written to the end, so a new group starts only
# if it fits before stop_at.  Until this run measured one: up to four writes
# of 16 min plus parsing.
FBREF_REPARSE_FIRST_GROUP_SECONDS = 70 * 60
# Players are out of every lane (decision 3 of the 21.09 grill).
FBREF_REPARSE_PAGE_KINDS = (
    "competition_index",
    "competition",
    "season",
    "season_stats",
    "schedule",
    "standings",
    "squad",
    "matchlog",
    "match",
)
# Owner decision 03.11: while lagging raw remains, the 00:00 UTC current slot
# is given to re-parse.  Off unless the Variable says so.
FBREF_REPARSE_NIGHT_SLOT_VARIABLE = "fbref_reparse_night_slot"
FBREF_REPARSE_NIGHT_SLOT_HOUR_UTC = 0
FBREF_REPARSE_DAG_ID = "dag_reparse_fbref"


def fbref_reparse_night_slot_enabled() -> bool:
    """Variable on and lagging raw left; any error keeps current collecting."""

    try:
        from airflow.models import Variable

        from scrapers.fbref.policy import (
            DISCOVERY_PARSER_VERSION,
            PAGE_DOCUMENT_VERSION,
            TYPED_BRONZE_PARSER_VERSION,
        )

        value = Variable.get(FBREF_REPARSE_NIGHT_SLOT_VARIABLE, default_var="0")
        if str(value).strip().casefold() not in {"1", "true", "on"}:
            return False
        from airflow.models import DagModel

        # A paused re-parse DAG would leave the handed-over slot empty.
        reparse_dag = DagModel.get_dagmodel(FBREF_REPARSE_DAG_ID)
        if reparse_dag is None or reparse_dag.is_paused:
            return False
        return bool(_control_store().list_version_lagging_fetches(
            parser_version=PAGE_DOCUMENT_VERSION,
            typed_parser_version=TYPED_BRONZE_PARSER_VERSION,
            stateful_parser_version=DISCOVERY_PARSER_VERSION,
            page_kinds=FBREF_REPARSE_PAGE_KINDS,
            limit=1,
        ))
    except Exception:  # noqa: BLE001 - fail open towards collection
        logger.exception("FBref re-parse night-slot check failed; slot stays current")
        return False


def collect_fbref_current_slot(*, dag_run=None, data_interval_end=None, **_context) -> bool:
    """ShortCircuit: False hands the scheduled 00:00 UTC slot to re-parse."""

    if dag_run is None or str(getattr(dag_run, "run_type", "")) != "scheduled":
        return True
    if data_interval_end is None:
        return True
    end = data_interval_end
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    if end.astimezone(timezone.utc).hour != FBREF_REPARSE_NIGHT_SLOT_HOUR_UTC:
        return True
    if fbref_reparse_night_slot_enabled():
        logger.warning("FBref 00:00 UTC current slot handed to version re-parse (#1332)")
        return False
    return True


def fbref_reparse_stop_at(
    now: datetime,
    *,
    night_slot: bool = False,
    night_max_seconds: Optional[int] = None,
) -> datetime:
    """Return when a version re-parse acquiring the lock ``now`` must stop.

    ``night_slot``: the 00:00 UTC current slot is re-parse's, not a boundary,
    and a run that can reach that slot's reservation may last
    ``night_max_seconds`` instead of the usual cap.
    """

    at = now if now.tzinfo is not None else now.replace(tzinfo=timezone.utc)
    at = at.astimezone(timezone.utc)
    if history_slice_window(at) is not None:
        return at
    max_seconds = FBREF_REPARSE_MAX_SECONDS
    midnight = at.replace(hour=0, minute=0, second=0, microsecond=0)
    if night_slot and night_max_seconds:
        for day in (-1, 0, 1):
            night_start = midnight + timedelta(
                days=day, hours=FBREF_REPARSE_NIGHT_SLOT_HOUR_UTC
            )
            night_end = night_start + timedelta(
                seconds=SMALL_WAVE_DEADLINE_SECONDS
                + CURRENT_RESERVATION_HEADROOM_SECONDS
            )
            if (
                night_start
                - timedelta(
                    seconds=int(night_max_seconds)
                    + FBREF_REPARSE_STOP_MARGIN_SECONDS
                )
                <= at
                < night_end
            ):
                max_seconds = max(max_seconds, int(night_max_seconds))
                break
    current_starts = []
    for start, _end in current_window_reservations(at):
        if night_slot and start.hour == FBREF_REPARSE_NIGHT_SLOT_HOUR_UTC:
            continue
        current_starts.append(start)
    for start in current_starts:
        if start <= at < start + timedelta(
            seconds=FBREF_REPARSE_CURRENT_START_GRACE_SECONDS
        ):
            return at
    history_starts = [
        midnight + timedelta(
            days=day, hours=hour, minutes=HISTORY_SLICE_START_MINUTE
        )
        for day in (0, 1)
        for hour in HISTORY_SLICE_HOURS_UTC
    ]
    next_start = min(
        start for start in current_starts + history_starts if start > at
    )
    return max(at, min(
        at + timedelta(seconds=max_seconds),
        next_start - timedelta(seconds=FBREF_REPARSE_STOP_MARGIN_SECONDS),
    ))


# Night runs may hold the lock up to its TTL less this margin.
FBREF_REPARSE_LOCK_TTL_MARGIN_SECONDS = 15 * 60


def _fbref_reparse_stop_at(now: datetime, lock_ttl_seconds) -> datetime:
    return fbref_reparse_stop_at(
        now,
        night_slot=fbref_reparse_night_slot_enabled(),
        night_max_seconds=(
            None if lock_ttl_seconds is None
            else int(lock_ttl_seconds) - FBREF_REPARSE_LOCK_TTL_MARGIN_SECONDS
        ),
    )


def _fbref_reparse_must_yield(night_slot: bool) -> bool:
    """Between groups: give the lock back to a queued current run, or when
    the night slot this run was planned on is no longer handed over."""

    from airflow.models import DagRun

    if DagRun.find(dag_id="dag_ingest_fbref", state="running"):
        return True
    if _control_store().current_publication_waiter_pending():
        return True
    return night_slot and not fbref_reparse_night_slot_enabled()


def wait_fbref_reparse_lock(*, airflow_run_id, dag_id, ttl_seconds, **context):
    """Queue for the lock only once a first group fits in the night window.

    With the night slot handed over, a run started in a closed window (for
    example the 22:30 history admission) waits for the window to open
    instead of taking the lock for nothing and losing the hour.
    """

    if fbref_reparse_night_slot_enabled():
        now = datetime.now(timezone.utc)
        stop_at = _fbref_reparse_stop_at(now, ttl_seconds)
        if (stop_at - now).total_seconds() <= FBREF_REPARSE_FIRST_GROUP_SECONDS:
            return False
    return wait_fbref_publication_lock(
        airflow_run_id=airflow_run_id,
        dag_id=dag_id,
        ttl_seconds=ttl_seconds,
        **context,
    )


def drain_fbref_reparse(
    *,
    airflow_run_id: str,
    dag_id: str,
    page_kinds: Sequence[str],
    shard_size=DEFAULT_SHARD_SIZE,
    reservation_mb=DEFAULT_REQUEST_RESERVATION_BYTES // MIB,
    lock_ttl_seconds=None,
) -> dict:
    """Re-parse version-lagging raw in whole groups until the window ends."""

    settings = _settings(
        run_type="replay",
        request_limit=0,
        byte_limit_mb=0,
        shard_size=shard_size,
        reservation_mb=reservation_mb,
    )
    processing_run_id = _control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    now = datetime.now(timezone.utc)
    night_slot = fbref_reparse_night_slot_enabled()
    stop_at = _fbref_reparse_stop_at(now, lock_ttl_seconds)
    deadline = time.monotonic() + (stop_at - now).total_seconds()
    totals: dict[str, object] = {"waves": 0}
    status = "window_closed"
    # The slowest group so far, never below the first-group bound: one fast
    # generic group says nothing about the 100 matches that may follow.
    group_seconds = FBREF_REPARSE_FIRST_GROUP_SECONDS
    with managed_fbref_pipeline(_pipeline()) as pipeline:
        while time.monotonic() + group_seconds < deadline:
            if totals["waves"] and _fbref_reparse_must_yield(night_slot):
                status = "yielded"
                break
            group_started = time.monotonic()
            wave = pipeline.reparse_version_lag_wave(
                processing_run_id,
                page_kinds=list(page_kinds),
                settings=settings,
                deadline=deadline,
            ).as_dict()
            group_seconds = max(group_seconds, time.monotonic() - group_started)
            if int(wave.get("cohort_size") or 0) == 0:
                status = "drained"
                break
            totals["waves"] = int(totals["waves"]) + 1
            for key, value in wave.items():
                if isinstance(value, int) and not isinstance(value, bool):
                    totals[key] = int(totals.get(key, 0)) + value
            if int(wave.get("budget_returned") or 0):
                status = "window_closed"
                break
            progress = sum(
                int(wave.get(key) or 0)
                for key in (
                    "parsed",
                    "contract_quarantined",
                    "dead_lettered",
                    "incomplete_match_exhausted",
                    "incomplete_match_refetches",
                    "incomplete_match_settled",
                )
            )
            if progress == 0:
                # Leased elsewhere or deferred: leave it to the next run.
                status = "stalled"
                break
    result = {**totals, "status": status, "stop_at": stop_at.isoformat()}
    logger.info("FBref version re-parse: %s", json.dumps(result, sort_keys=True))
    return result


def finalize_fbref_reparse_lock(
    *, airflow_run_id: str, dag_id: str, **context
) -> dict:
    """Release the re-parse lock; the run's verdict is its validation.

    A lock that was never acquired (the soft-failing sensor gave the hour to
    current or history) aborts the control run, so its queue entry stops
    counting and the next hourly run queues afresh.
    """

    from airflow.exceptions import AirflowException

    dag_run = context.get("dag_run")
    states = {
        str(getattr(instance, "task_id", "")): str(
            getattr(instance, "state", "") or ""
        ).casefold()
        for instance in (dag_run.get_task_instances() if dag_run else [])
    }
    acquire_state = states.get("acquire_publication_lock", "missing")
    if acquire_state == "skipped":
        abort_fbref_run(
            airflow_run_id=airflow_run_id,
            dag_id=dag_id,
            error_class="PublicationLockNotAcquired",
            error_message="FBref version re-parse yielded the lock",
        )
        return {"released": False, "status": "not_acquired"}
    if acquire_state != "success":
        raise AirflowException(
            "FBref re-parse lock was not acquired "
            f"(state={acquire_state})"
        )
    released = release_fbref_publication_lock(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    validate_state = states.get("validate_run", "missing")
    if validate_state != "success":
        raise AirflowException(
            "FBref re-parse lock was released, but its verdict is red "
            f"(validate_run={validate_state})"
        )
    return {**released, "status": "released_after_version_reparse"}


def validate_fbref_run(
    *,
    airflow_run_id: str,
    dag_id: str,
    source_control_run_id: Optional[str] = None,
    publication_eligible: bool = True,
) -> dict:
    control_run_id = _control_run_id(airflow_run_id=airflow_run_id, dag_id=dag_id)
    preloaded_summary = None
    if (
        (source_control_run_id is None or not str(source_control_run_id).strip())
        and (
            os.environ.get(FBREF_ACCEPTANCE_OUTPUT_ROOT_ENV)
            or not os.environ.get("PYTEST_CURRENT_TEST")
        )
    ):
        try:
            from scrapers.fbref.policy import (
                DISCOVERY_PARSER_VERSION,
                PAGE_DOCUMENT_VERSION,
                TYPED_BRONZE_PARSER_VERSION,
            )

            cache_path = _freshness_summary_cache_path(control_run_id)
            if cache_path.is_file():
                cached = json.loads(cache_path.read_text(encoding="utf-8"))
                if (
                    isinstance(cached, Mapping)
                    and cached.get("control_run_id") == control_run_id
                    and cached.get("parser_version") == PAGE_DOCUMENT_VERSION
                    and cached.get("typed_parser_version") == TYPED_BRONZE_PARSER_VERSION
                    and cached.get("stateful_parser_version") == DISCOVERY_PARSER_VERSION
                    and isinstance(cached.get("summary"), Mapping)
                    and cached.get("updated_at")
                ):
                    current_run = _control_store().get_run(control_run_id)
                    if (
                        isinstance(current_run, Mapping)
                        and str(current_run.get("status") or "") == "running"
                        and str(current_run.get("updated_at") or "")
                        == str(cached.get("updated_at"))
                    ):
                        preloaded_summary = cached["summary"]
        except (OSError, ValueError, TypeError):
            preloaded_summary = None
    with managed_fbref_pipeline(_pipeline()) as pipeline:
        validate_kwargs = {
            "replay_source_run_id": (
                None
                if source_control_run_id is None
                or not str(source_control_run_id).strip()
                else str(source_control_run_id).strip()
            ),
            "publication_eligible": publication_eligible,
        }
        if preloaded_summary is not None:
            validate_kwargs["_preloaded_summary"] = preloaded_summary
        summary = pipeline.validate_and_finish(
            control_run_id,
            **validate_kwargs,
        )
    logger.info(
        "FBref validated run: requests=%s bytes=%s targets=%s datasets=%s",
        summary.get("requests_used"),
        summary.get("bytes_used"),
        summary.get("target_counts"),
        summary.get("dataset_validation_counts"),
    )
    logger.info("FBref control metrics: %s", json.dumps(summary, default=str))
    _record_control_traffic(summary, airflow_run_id=airflow_run_id)
    return summary


def validate_fbref_bootstrap_run(
    *,
    airflow_run_id: str,
    dag_id: str,
    bootstrap_only,
    dag_run_type,
    request_limit,
    byte_limit_mb,
    shard_size,
) -> dict:
    """Validate and finish a bootstrap run without making it publishable."""

    execution = validate_fbref_current_execution_mode(
        bootstrap_only=bootstrap_only,
        dag_run_type=dag_run_type,
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=shard_size,
    )
    if execution["execution_mode"] != "bootstrap_only":
        raise ValueError(
            "validate_fbref_bootstrap_run requires bootstrap_only=true"
        )
    control_run_id = _control_run_id(
        airflow_run_id=airflow_run_id, dag_id=dag_id
    )
    control = _control_store()
    control_run = control.get_run(control_run_id)
    _validate_fbref_bootstrap_control_evidence(
        control_run, expected_status="running"
    )
    summary = validate_fbref_run(
        airflow_run_id=airflow_run_id,
        dag_id=dag_id,
        publication_eligible=False,
    )
    control_run = control.get_run(control_run_id)
    _validate_fbref_bootstrap_control_evidence(
        control_run, expected_status="succeeded"
    )
    evidence = {
        "control_run_id": control_run_id,
        "control_status": "succeeded",
        "execution_mode": "bootstrap_only",
        "publication_eligible": False,
        "runtime_profile": execution["profile"],
        "validation_summary": summary,
    }
    logger.info("FBref bootstrap evidence: %s", json.dumps(evidence, default=str))
    return evidence


def _validate_fbref_bootstrap_control_evidence(
    control_run: Optional[Mapping[str, object]], *, expected_status: str
) -> None:
    """Prove bootstrap mode before finish and prove its terminal result."""

    if control_run is None:
        raise RuntimeError("FBref bootstrap control run evidence is missing")
    metadata = control_run.get("metadata")
    if not isinstance(metadata, Mapping):
        raise RuntimeError("FBref bootstrap control metadata is missing")
    try:
        exact_profile = (
            str(control_run.get("run_type") or "").casefold() == "current"
            and int(control_run.get("request_limit"))
            == FBREF_PRODUCTION_REQUEST_LIMIT
            and int(control_run.get("byte_limit"))
            == FBREF_PRODUCTION_BYTE_LIMIT_MB * MIB
            and int(metadata.get("shard_size"))
            == FBREF_MAX_WARM_SESSION_TARGETS
        )
    except (TypeError, ValueError):
        exact_profile = False
    if (
        str(metadata.get("execution_mode") or "") != "bootstrap_only"
        or metadata.get("bootstrap_only") is not True
        or metadata.get("publication_eligible") is not False
        or str(metadata.get("dag_run_type") or "") != "manual"
        or str(metadata.get("runtime_profile") or "") != "production"
        or not exact_profile
        or str(control_run.get("status") or "").casefold()
        != str(expected_status).casefold()
    ):
        raise RuntimeError(
            "FBref bootstrap control evidence does not prove a "
            f"non-publishing {expected_status} run"
        )


def choose_fbref_publication_path(
    *, request_limit: int, byte_limit_mb: int
) -> str:
    """Route the bounded canary away from publication tasks."""

    profile = validate_fbref_runtime_limits(
        run_type="current",
        request_limit=request_limit,
        byte_limit_mb=byte_limit_mb,
        shard_size=FBREF_MAX_WARM_SESSION_TARGETS,
    )["profile"]
    return (
        "validate_canary_run"
        if profile == "canary"
        else "validate_current_scope_freshness"
    )


def abort_fbref_run(
    *,
    airflow_run_id: str,
    dag_id: str,
    error_class: str = "AirflowDagFailure",
    error_message: str = "Airflow DAG reached a terminal failure",
) -> dict:
    """Abort one deterministic control run without constructing data clients."""

    result = _control_store().abort_run(
        _control_run_id(airflow_run_id=airflow_run_id, dag_id=dag_id),
        error_class=error_class,
        error_message=error_message,
    )
    logger.warning(
        "FBref control run abort result: status=%s released=%s settled=%s",
        result.get("status"),
        result.get("targets_released"),
        result.get("reservations_settled"),
    )
    return result


def fbref_dag_failure_callback(context: dict) -> None:
    """Best-effort state cleanup; task callbacks retain alert ownership."""

    try:
        dag_run = context.get("dag_run")
        dag = context.get("dag")
        task_instance = context.get("task_instance") or context.get("ti")
        airflow_run_id = (
            getattr(dag_run, "run_id", None) or context.get("run_id")
        )
        dag_id = (
            getattr(dag_run, "dag_id", None)
            or getattr(dag, "dag_id", None)
        )
        if not airflow_run_id or not dag_id:
            logger.warning("FBref DAG failure callback lacks run identity")
            return
        task_id = getattr(task_instance, "task_id", None) or "unknown"
        abort_fbref_run(
            airflow_run_id=str(airflow_run_id),
            dag_id=str(dag_id),
            error_class="AirflowDagFailure",
            error_message=f"Airflow DAG failed after task {task_id}",
        )
        if task_id not in {"release_publication_lock", "unknown"}:
            try:
                release_fbref_publication_lock(
                    airflow_run_id=str(airflow_run_id),
                    dag_id=str(dag_id),
                )
            except Exception:  # noqa: BLE001 - another owner stays fenced
                logger.exception("FBref publication lock cleanup failed")
        else:
            logger.warning(
                "Retaining FBref publication lock after cleanup failure "
                "(task=%s)",
                task_id,
            )
    except Exception:  # noqa: BLE001 - callbacks must not mask DAG state
        logger.exception("FBref control-run abort callback failed")


__all__ = [
    "acquire_fbref_publication_lock",
    "audit_fbref_raw_integrity",
    "abort_fbref_run",
    "capture_fbref_raw_baseline",
    "choose_fbref_backfill_mode",
    "choose_fbref_publication_path",
    "export_fbref_publication_scope",
    "finalize_fbref_publication_lock",
    "fbref_dag_failure_callback",
    "initialize_fbref_run",
    "drain_fbref_replay",
    "drain_fbref_reparse",
    "finalize_fbref_reparse_lock",
    "fbref_reparse_stop_at",
    "collect_fbref_current_slot",
    "wait_fbref_reparse_lock",
    "parse_fbref_wave",
    "plan_fbref_backfill",
    "release_fbref_publication_lock",
    "run_fbref_live_waves",
    "run_recovery_wave",
    "seed_fbref_competition_index",
    "seed_fbref_historical_seasons",
    "validate_fbref_bootstrap_run",
    "validate_fbref_current_execution_mode",
    "validate_fbref_current_scope_freshness",
    "validate_fbref_production_readiness",
    "validate_fbref_publication_scope",
    "validate_fbref_runtime_limits",
    "validate_fbref_run",
]


def wait_fbref_publication_lock(
    *, airflow_run_id, dag_id, ttl_seconds, shard_size=1, **context
):
    """Sensor poke commits queue position then returns its worker/pool slot."""
    history_admission = None
    if dag_id == "dag_fbref_history_controller":
        history_admission = guard_fbref_history_slice(shard_size=shard_size)
    ttl = int(ttl_seconds)
    now = datetime.now(timezone.utc)
    if isinstance(history_admission, dict) and history_admission.get("deadline"):
        slice_deadline = datetime.fromisoformat(history_admission["deadline"])
        ttl = min(ttl, int((slice_deadline - now).total_seconds()))
    dag_run = context.get("dag_run")
    dag = context.get("dag")
    if dag_run is not None and dag is not None and dag_run.start_date is not None:
        deadline = dag_run.start_date + dag.dagrun_timeout
        ttl = min(ttl, int((deadline - now).total_seconds()))
    if ttl < 60:
        from airflow.exceptions import AirflowFailException
        raise AirflowFailException("No run duration remains for a publication lock")
    result = acquire_fbref_publication_lock(airflow_run_id=airflow_run_id, dag_id=dag_id,
                                          ttl_seconds=ttl, queue=True)
    return bool(result.get("acquired") or result.get("idempotent"))


def _format_history_slice_windows(admission_minutes: int) -> str:
    base = datetime(2000, 1, 1, tzinfo=timezone.utc)
    windows = []
    for hour in HISTORY_SLICE_HOURS_UTC:
        start = base.replace(hour=hour, minute=HISTORY_SLICE_START_MINUTE)
        end = start + timedelta(minutes=int(admission_minutes))
        windows.append(f"{start:%H:%M}-{end:%H:%M}")
    return ", ".join(windows)


def guard_fbref_history_slice(
    *,
    max_batches=HISTORY_MAX_BATCHES,
    shard_size=1,
    include_setup: bool = True,
    **_context,
):
    """Admit the largest live batch count whose projection fits the slice.

    When ``include_setup`` is True (run entry / lock wait), admission closes at
    ``HISTORY_SLICE_ADMISSION_MINUTES`` (:30-:45) and reserves setup, recovery
    and (for multi-page batches) the post-wave tail before the slice deadline.
    When ``include_setup`` is False (re-admission at ``run_live_waves`` after
    setup and raw recovery already finished), admission stays open until
    ``HISTORY_SLICE_WAVE_ADMISSION_MINUTES`` (:30-:15) and only the measured
    post-wave tail (``HISTORY_POST_WAVE_OVERHEAD_MINUTES``) and live batches
    are charged. ``admitted_batches`` caps run_live_waves; zero admits nothing.
    """
    _require_history_controller_enabled()
    from airflow.exceptions import AirflowFailException
    now = datetime.now(timezone.utc)
    admission_minutes = (
        HISTORY_SLICE_ADMISSION_MINUTES
        if include_setup
        else HISTORY_SLICE_WAVE_ADMISSION_MINUTES
    )
    window = history_slice_window(now, admission_minutes=admission_minutes)
    if window is None:
        windows = _format_history_slice_windows(admission_minutes)
        raise AirflowFailException(f"FBref history admission is restricted to UTC windows {windows}")
    slice_start, _ = window
    slice_deadline = slice_start + timedelta(minutes=HISTORY_SLICE_DURATION_MINUTES)
    ceiling = _normalize_live_batch_count(max_batches)
    if ceiling > HISTORY_MAX_BATCHES:
        raise ValueError(
            f"History controller max_batches must be between 1 and {HISTORY_MAX_BATCHES}"
        )
    normalized_shard = _normalize_shard_size(shard_size)
    if normalized_shard > HISTORY_MAX_SHARD_SIZE:
        raise ValueError(
            f"History controller shard_size must be between 1 and {HISTORY_MAX_SHARD_SIZE}"
        )
    from scrapers.fbref.history import HistoryCampaign, HISTORY_SETUP_SECONDS
    campaign = HistoryCampaign(_control_store())
    if normalized_shard == 1:
        measured = campaign.page_seconds()
        overhead_minutes = (
            HISTORY_SETUP_SECONDS // 60
            if include_setup
            else HISTORY_POST_WAVE_OVERHEAD_MINUTES
        )
        extra_recovery_pages = 1 if include_setup else 0
    else:
        measured = campaign.batch_seconds(shard_size=normalized_shard)
        overhead_minutes = (
            (HISTORY_SETUP_SECONDS + HISTORY_RECOVERY_DEADLINE_SECONDS) // 60
            + HISTORY_POST_WAVE_OVERHEAD_MINUTES
            if include_setup
            else HISTORY_POST_WAVE_OVERHEAD_MINUTES
        )
        extra_recovery_pages = 0
    refusal = None
    for admitted in range(ceiling, 0, -1):
        try:
            verdict = guard_fbref_history_window(
                max_batches=admitted + extra_recovery_pages,
                shard_size=1,
                overhead_minutes=overhead_minutes,
                now=now,
                measured_page_seconds=measured,
            )
        except AirflowFailException as exc:
            refusal = exc
            continue
        current_deadline = datetime.fromisoformat(verdict["deadline"])
        effective_deadline = min(current_deadline, slice_deadline)
        projected_end = datetime.fromisoformat(verdict["projected_end"])
        if projected_end > effective_deadline:
            work_label = (
                f"{admitted} batch(es) ({admitted * normalized_shard} pages)"
                if normalized_shard > 1
                else f"{admitted + extra_recovery_pages} pages"
            )
            refusal = AirflowFailException(
                "FBref historical run would exceed its slice deadline: "
                f"{work_label} ≈ {verdict['projected_minutes']} min, ends "
                f"{projected_end.isoformat()} > {effective_deadline.isoformat()}"
            )
            continue
        result = {
            **verdict,
            "deadline": effective_deadline.isoformat(),
            "admitted_batches": admitted,
            "shard_size": normalized_shard,
            "admitted_pages": admitted * normalized_shard,
        }
        if normalized_shard > 1:
            result["pages"] = admitted * normalized_shard
        return result
    if normalized_shard > 1 and refusal is not None:
        message = str(refusal).replace(
            "1 pages ", f"1 batch ({normalized_shard} pages) "
        )
        raise AirflowFailException(message) from refusal
    raise refusal


def prepare_fbref_history_campaign(*, airflow_run_id, dag_id):
    from scrapers.fbref.history import HistoryCampaign
    # Repair descendants before completion can close a season with only its root.
    # Selection below still pins the exact campaign cohort for live waves.
    interval_s = _fbref_schedule_recovery_interval_seconds()
    run_recovery = True
    stamp_path = None
    stamp_enabled = bool(interval_s > 0 and _persistent_task_cache_enabled())
    if stamp_enabled:
        try:
            stamp_path = _schedule_recovery_stamp_path()
            if stamp_path.is_file():
                stamp = json.loads(stamp_path.read_text(encoding="utf-8"))
                last_ts = float(stamp.get("ran_at_epoch") or 0.0)
                if (datetime.now(timezone.utc).timestamp() - last_ts) < interval_s:
                    run_recovery = False
        except (OSError, ValueError, TypeError):
            run_recovery = True
    if run_recovery:
        with managed_fbref_pipeline(_pipeline()) as pipeline:
            recovery = pipeline.recover_all_schedule_discovery()
        if stamp_path is not None:
            try:
                stamp_path.parent.mkdir(parents=True, exist_ok=True)
                stamp_path.write_text(
                    json.dumps(
                        {"ran_at_epoch": datetime.now(timezone.utc).timestamp()}
                    ),
                    encoding="utf-8",
                )
            except OSError:
                logger.debug("Skipping schedule recovery stamp write", exc_info=True)
    else:
        recovery = {"skipped": True, "reason": "cooldown"}
    campaign = HistoryCampaign(_control_store())
    campaign.reconcile()
    run_id = _control_run_id(airflow_run_id=airflow_run_id, dag_id=dag_id)
    selected = campaign.select(run_id)
    return {"selected": selected, "schedule_recovery": recovery, **campaign.summary()}


def checkpoint_fbref_history_campaign(*, airflow_run_id, dag_id, **context):
    """Persist progress on success or interruption, then release exact owner."""
    from scrapers.fbref.history import HistoryCampaign
    dag_run = context.get("dag_run")
    states = {instance.task_id: str(instance.state) for instance in dag_run.get_task_instances()} if dag_run else {}
    if states.get("prepare_history_campaign") != "success":
        return finalize_fbref_publication_lock(airflow_run_id=airflow_run_id, dag_id=dag_id, **context)
    run_id = _control_run_id(airflow_run_id=airflow_run_id, dag_id=dag_id)
    campaign = HistoryCampaign(_control_store())
    try:
        ti = context.get("ti")
        result = ti.xcom_pull(task_ids="run_live_waves") if ti is not None else None
        if isinstance(result, Mapping):
            campaign.record_timing(run_id, result)
        return campaign.reconcile(only_in_progress=True)
    finally:
        finalize_fbref_publication_lock(airflow_run_id=airflow_run_id, dag_id=dag_id, **context)


def _require_history_controller_enabled():
    from scrapers.fbref.settings import strict_binary_flag
    if not strict_binary_flag("FBREF_HISTORY_CONTROLLER_ENABLED"):
        from airflow.exceptions import AirflowFailException
        raise AirflowFailException("FBref history controller is disabled pending explicit launch approval")
