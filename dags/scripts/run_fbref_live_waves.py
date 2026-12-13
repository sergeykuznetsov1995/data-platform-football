"""Run bounded FBref fetch/parse batches in one contained process group.

The runner owns one warm fetcher and metered proxy lease for the live run.
Every batch commits immutable raw evidence before running offline discovery,
then immediately admits newly discovered targets into the next batch.  A tiny
watchdog kills browser descendants if the Airflow task or runner is SIGKILLed.
"""

from __future__ import annotations

import argparse
import ctypes
import json
import logging
import os
import re
import signal
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Mapping

from scrapers.base.resource_guards import managed_resource
from scrapers.fbref.control import ControlStore
from scrapers.fbref.fetcher import FBrefFetcher
from scrapers.fbref.pipeline import FBrefPipeline, PipelineSettings
from scrapers.fbref.proxy_lease import FBREF_DAG_IDS
from scrapers.fbref.readiness import validate_fbref_proxy_meter
from scrapers.fbref.settings import (
    FBREF_PRODUCTION_SAFETY_BYTE_LIMIT_MIB,
    FBREF_PRODUCTION_SAFETY_REQUEST_LIMIT,
    MIB,
    strict_binary_flag,
)


RESULT_PREFIX = "FBREF_LIVE_WAVES_RESULT:"
# Emitted after every batch, so a runner killed mid-flight still leaves its
# last complete aggregate in the pipe the parent already reads.
PROGRESS_PREFIX = "FBREF_LIVE_WAVES_PROGRESS:"
logger = logging.getLogger(__name__)
LOG_DIRECTORY = "/opt/airflow/logs/fbref_live_waves"
# Slice of the meter's allowance this run never claims, so the warm-HTTP lease
# extension still fits after the meter booked spend the fetcher cannot see
# (64 KiB per collapsed lease, see the note at its use site) (#1188).
LEASE_EXTENSION_RACE_HEADROOM_BYTES = 64 * 1024 * 1024
_PR_SET_PDEATHSIG = 1


def _close_fbref_pipeline(pipeline: object) -> None:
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
def _managed_fbref_pipeline(pipeline: object):
    """Yield *pipeline* and close its Trino managers on exit without masking errors."""

    body_failed = False
    try:
        with managed_resource(pipeline) as active:
            yield active
    except BaseException:
        body_failed = True
        raise
    finally:
        try:
            _close_fbref_pipeline(pipeline)
        except Exception:
            if not body_failed:
                raise


class _RunnerTermination(SystemExit):
    """Request normal Python unwinding after the runner receives SIGTERM."""

    def __init__(self, signum: int) -> None:
        self.signum = int(signum)
        super().__init__(128 + self.signum)


def _install_sigterm_unwind_handler() -> tuple[dict, object]:
    """Raise once, then latch later TERM signals during exact finalization."""

    previous = signal.getsignal(signal.SIGTERM)
    state = {"termination_started": False, "pending_signum": None}

    def handle(signum, _frame) -> None:
        normalized = int(signum)
        if not state["termination_started"]:
            state["termination_started"] = True
            raise _RunnerTermination(normalized)
        # Strict provider close and durable tail/control settlement must be
        # one uninterrupted sequence. The outer task owns the bounded grace
        # period and SIGKILL fallback if that sequence cannot finish.
        state["pending_signum"] = normalized

    try:
        signal.signal(signal.SIGTERM, handle)
    except ValueError as exc:
        raise RuntimeError(
            "FBref live runner must execute in the main thread"
        ) from exc
    return state, previous


@contextmanager
def _defer_sigterm_during_finalization():
    """Latch TERM until provider, tail, and control ownership are closed."""

    previous = signal.getsignal(signal.SIGTERM)
    pending_signals: list[int] = []

    def latch(signum, _frame) -> None:
        pending_signals.append(int(signum))

    try:
        signal.signal(signal.SIGTERM, latch)
    except ValueError:
        # Only the main thread can own Python signal handlers. Alternate
        # in-process callers retain their surrounding interruption policy.
        yield
        return

    failed = False
    try:
        yield
    except BaseException:
        failed = True
        raise
    finally:
        signal.signal(signal.SIGTERM, previous)
        if pending_signals and not failed:
            signum = pending_signals[-1]
            if previous is signal.SIG_IGN:
                return
            if previous is signal.SIG_DFL:
                os.kill(os.getpid(), signum)
            else:
                previous(signum, None)


def _set_parent_death_signal(signum: int) -> None:
    """Ask Linux to kill this runner when its Airflow task parent dies."""

    if not sys.platform.startswith("linux"):
        raise RuntimeError("FBref live runner requires Linux parent-death support")
    libc = ctypes.CDLL(None, use_errno=True)
    result = int(libc.prctl(_PR_SET_PDEATHSIG, int(signum), 0, 0, 0))
    if result != 0:
        error_number = ctypes.get_errno()
        raise OSError(error_number, os.strerror(error_number))


def _arm_parent_death_containment(
    expected_parent_pid: int,
    *,
    set_signal=_set_parent_death_signal,
    get_parent_pid=os.getppid,
) -> None:
    """Arm PDEATHSIG without the classic parent-died-before-prctl race."""

    expected = int(expected_parent_pid)
    if expected <= 1:
        raise ValueError("parent PID must identify the Airflow task process")
    set_signal(signal.SIGKILL)
    actual = int(get_parent_pid())
    if actual != expected:
        raise RuntimeError(
            "Airflow task parent disappeared before FBref containment armed"
        )


def _watchdog_child(read_fd: int, runner_pid: int, process_group_id: int) -> None:
    """Kill the runner's whole process group after an unexpected pipe EOF."""

    # Do not retain the Popen stdout/stderr pipes if the runner is SIGKILLed.
    for descriptor in (0, 1, 2):
        try:
            os.close(descriptor)
        except OSError:
            pass
    normal_exit = False
    try:
        # If the runner died between fork() and this check, do not wait for a
        # pipe state that another just-forked browser child might still hold.
        if os.getppid() != runner_pid:
            os.killpg(process_group_id, signal.SIGKILL)
            os._exit(2)
        while True:
            try:
                item = os.read(read_fd, 1)
            except InterruptedError:
                continue
            if item == b"N":
                normal_exit = True
                break
            if not item:
                break
    finally:
        try:
            os.close(read_fd)
        except OSError:
            pass
    if not normal_exit:
        os.killpg(process_group_id, signal.SIGKILL)
    os._exit(0 if normal_exit else 2)


@dataclass
class _ProcessGroupWatchdog:
    child_pid: int
    write_fd: int
    process_group_id: int
    disarmed: bool = False

    @classmethod
    def start(cls) -> "_ProcessGroupWatchdog":
        runner_pid = os.getpid()
        process_group_id = os.getpgrp()
        if process_group_id != runner_pid:
            raise RuntimeError(
                "FBref live runner must be the leader of its own process group"
            )
        read_fd, write_fd = os.pipe2(os.O_CLOEXEC)
        child_pid = os.fork()
        if child_pid == 0:  # pragma: no cover - exercised by subprocess test
            try:
                os.close(write_fd)
                _watchdog_child(read_fd, runner_pid, process_group_id)
            finally:
                os._exit(3)
        os.close(read_fd)
        return cls(
            child_pid=child_pid,
            write_fd=write_fd,
            process_group_id=process_group_id,
        )

    def disarm(self) -> None:
        if self.disarmed:
            return
        self.disarmed = True
        try:
            os.write(self.write_fd, b"N")
        except OSError:
            pass
        finally:
            try:
                os.close(self.write_fd)
            except OSError:
                pass
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            try:
                waited, _ = os.waitpid(self.child_pid, os.WNOHANG)
            except ChildProcessError:
                return
            if waited == self.child_pid:
                return
            time.sleep(0.01)
        try:
            os.kill(self.child_pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            os.waitpid(self.child_pid, 0)
        except ChildProcessError:
            pass


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--control-run-id", required=True)
    parser.add_argument("--parent-pid", type=int, required=True)
    parser.add_argument("--worker-id", required=True)
    parser.add_argument("--page-kinds", required=True, help="comma separated")
    parser.add_argument("--run-type", required=True)
    parser.add_argument("--request-limit", type=int, required=True)
    parser.add_argument("--byte-limit-mb", type=int, required=True)
    parser.add_argument("--shard-size", type=int, required=True)
    parser.add_argument("--reservation-mb", type=int, required=True)
    parser.add_argument("--domain-interval-seconds", type=float, required=True)
    parser.add_argument(
        "--max-batches",
        type=int,
        choices=range(1, 81),
        default=80,
    )
    parser.add_argument(
        "--deadline-seconds",
        type=float,
        default=0,
        help="Absolute wall-clock budget for the batch loop; 0 disables it",
    )
    return parser


_SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def _attach_run_log_file(control_run_id: str) -> logging.Handler | None:
    """Keep this run's log next to the task's, not only in the parent's pipe."""

    normalized = str(control_run_id or "").strip()
    if not _SAFE_RUN_ID_RE.fullmatch(normalized) or ".." in normalized:
        raise ValueError("Invalid control_run_id for runner log file")
    try:
        os.makedirs(LOG_DIRECTORY, exist_ok=True)
        handler = logging.FileHandler(
            os.path.join(LOG_DIRECTORY, f"{normalized}.log")
        )
    except OSError as exc:
        print(
            f"could not open the runner log file: {exc}",
            file=sys.stderr,
            flush=True,
        )
        return None
    handler.setFormatter(
        logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    )
    root = logging.getLogger()
    # The file must hold the progress documents whatever the caller configured,
    # otherwise the one artefact that survives a SIGKILLed parent is empty.
    if root.level > logging.INFO:
        root.setLevel(logging.INFO)
    root.addHandler(handler)
    return handler


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        stream=sys.stderr,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = build_parser().parse_args(argv)
    log_handler = _attach_run_log_file(args.control_run_id)
    _sigterm_state, previous_sigterm = _install_sigterm_unwind_handler()
    watchdog = None
    try:
        _arm_parent_death_containment(args.parent_pid)
        watchdog = _ProcessGroupWatchdog.start()
        return _run(args)
    finally:
        try:
            if watchdog is not None:
                watchdog.disarm()
        finally:
            try:
                signal.signal(signal.SIGTERM, previous_sigterm)
            finally:
                if log_handler is not None:
                    logging.getLogger().removeHandler(log_handler)
                    log_handler.close()


def _print_progress(document: Mapping) -> None:
    payload = json.dumps(document, sort_keys=True)
    # Two independent places on purpose: the pipe is what the parent parses,
    # and the log file is what survives when the parent itself is SIGKILLed
    # and its pipe dies with it.
    print(f"{PROGRESS_PREFIX}{payload}", flush=True)
    logger.info("%s%s", PROGRESS_PREFIX, payload)


def _run(args: argparse.Namespace) -> int:
    # The budget is counted from the runner's own start, so the meter check and
    # fetcher construction below are spent out of it rather than added to it.
    started = time.monotonic()
    page_kinds = [kind for kind in args.page_kinds.split(",") if kind]
    if not page_kinds:
        raise SystemExit("at least one page kind is required")
    proxy_control_url = str(
        os.environ.get("FBREF_PROXY_CONTROL_URL") or ""
    ).strip()
    if not proxy_control_url:
        raise RuntimeError(
            "FBREF_PROXY_CONTROL_URL is required; live FBref cannot run direct"
        )

    live_profiles = {
        (FBREF_PRODUCTION_SAFETY_REQUEST_LIMIT, FBREF_PRODUCTION_SAFETY_BYTE_LIMIT_MIB),
        (100, 50),
    }
    if str(args.run_type).strip().casefold() == "backfill":
        live_profiles.add((160, 80))
    requested_profile = (int(args.request_limit), int(args.byte_limit_mb))
    if requested_profile not in live_profiles:
        raise ValueError("Unsupported FBref live safety profile")

    persistent_http_session = strict_binary_flag(
        "FBREF_PERSISTENT_HTTP_SESSION"
    )
    settings = PipelineSettings(
        run_type=args.run_type,
        request_limit=args.request_limit,
        byte_limit=args.byte_limit_mb * MIB,
        shard_size=args.shard_size,
        request_reservation_bytes=args.reservation_mb * MIB,
        domain_interval_seconds=args.domain_interval_seconds,
        persistent_http_session=persistent_http_session,
    )
    # Validate immutable run identity before constructing Trino writers or a
    # fetcher that could request a paid lease.
    control = ControlStore.from_env()
    run = control.get_run(args.control_run_id)
    if run is None:
        raise RuntimeError("FBref control run does not exist")
    raw_metadata = run.get("metadata") or {}
    if isinstance(raw_metadata, str):
        raw_metadata = json.loads(raw_metadata)
    if not isinstance(raw_metadata, Mapping):
        raise RuntimeError("FBref control run metadata is invalid")
    stored_persistent = raw_metadata.get("persistent_http_session")
    if stored_persistent is None:
        if persistent_http_session:
            raise RuntimeError(
                "FBref control run has no persistent HTTP profile marker"
            )
    elif (
        not isinstance(stored_persistent, bool)
        or stored_persistent != persistent_http_session
    ):
        raise RuntimeError(
            "FBref control run persistent HTTP profile differs from live runner"
        )
    dag_id = str(raw_metadata.get("dag_id") or "")
    if dag_id not in FBREF_DAG_IDS:
        raise RuntimeError("FBref control run has invalid paid-proxy DAG provenance")
    if str(run.get("run_type") or "") != args.run_type:
        raise RuntimeError("FBref control run type differs from live runner")
    if (
        int(run.get("request_limit") or -1) != settings.request_limit
        or int(run.get("byte_limit") or -1) != settings.byte_limit
    ):
        raise RuntimeError("FBref control run safety profile differs from live runner")
    provider_context = {
        "source": "fbref",
        "dag_id": dag_id,
        "run_id": args.control_run_id,
        "task_id": "run_live_waves",
        "scope": args.worker_id,
        "canonical_url": "https://fbref.com/en/",
    }
    # The proxy filter meters the byte budget per dagrun, shared across every
    # task attempt (#1107).  A retry subprocess therefore must not re-request
    # the full CLI cap: subtract what earlier attempts already spent or still
    # hold reserved, exactly as the filter's own run_remaining does.
    dagrun_bytes_spent = int(run.get("bytes_used") or 0) + int(
        run.get("bytes_reserved") or 0
    )
    current_run_remaining = max(
        0, settings.byte_limit - dagrun_bytes_spent
    )
    meter = validate_fbref_proxy_meter(
        proxy_control_url,
        control_token=os.environ.get("FBREF_PROXY_CONTROL_TOKEN"),
        required_bytes=settings.byte_limit,
        minimum_configured_exits=(
            4
            if requested_profile
            == (
                FBREF_PRODUCTION_SAFETY_REQUEST_LIMIT,
                FBREF_PRODUCTION_SAFETY_BYTE_LIMIT_MIB,
            )
            else 1
        ),
    )
    # Claiming the whole remaining allowance makes the warm-HTTP lease extension
    # unsatisfiable, and the runner turns the meter's 409 into
    # hard_transport_policy — the wave dies mid-flight with its paid Cloudflare
    # bootstrap burnt (#1188).  The missing amount is NOT this run's own spend
    # (that cancels out: the meter adds the lease's own total back into the
    # ceiling) and not a neighbour's (the gateway serialises FBref with
    # --max-active-leases 1; all ten observed deaths had zero foreign spend).
    # It is what the meter books after the fact and the fetcher never observes:
    # a lease that collapses is charged its whole retained reservation under the
    # 'uncertain-read-ahead' pseudo-host (filter_proxy.py::_reap_expired_leases),
    # plus reservations the health endpoint's remaining does not subtract while
    # the extension ceiling does.  Each reader reserves at most 64 KiB, but a
    # lease may hold several at once, so this is a bound on the observed drift
    # (65 536 B in every death sampled over 2026-08-15..17), NOT a proof of the
    # worst case.  The headroom below is therefore deliberate slack, not an
    # exact figure — the real fix is to ask the meter for its current ceiling at
    # the phase boundary instead of predicting it (#1188).  It hangs on
    # whichever term binds, because that book-keeping lands in the daily, dagrun
    # and per-URL counters alike, and it is clamped to a quarter so a nearly
    # spent budget still leaves a usable, non-zero cap.
    daily_remaining = max(0, int(meter["daily_remaining_bytes"]))
    shared_remaining = min(current_run_remaining, daily_remaining)
    race_headroom = min(
        LEASE_EXTENSION_RACE_HEADROOM_BYTES, shared_remaining // 4
    )
    provider_byte_budget = shared_remaining - race_headroom
    with _managed_fbref_pipeline(FBrefPipeline.from_env()) as pipeline:
        pipeline.finalization_guard = _defer_sigterm_during_finalization
        pipeline.fetcher_factory = (
            lambda _proxy_file, max_browser_requests, max_browser_bytes: FBrefFetcher(
                max_browser_requests=max_browser_requests,
                max_browser_bytes=max_browser_bytes,
                provider_context=provider_context,
                provider_max_bytes=provider_byte_budget,
                proxy_control_url=proxy_control_url,
                persistent_http_session=persistent_http_session,
            )
        )
        result = pipeline.run_live_waves(
            args.control_run_id,
            worker_id=args.worker_id,
            page_kinds=page_kinds,
            settings=settings,
            max_batches=args.max_batches,
            deadline_monotonic=(
                started + args.deadline_seconds if args.deadline_seconds else None
            ),
            on_batch=_print_progress,
        ).as_dict()
    print(f"{RESULT_PREFIX}{json.dumps(result, sort_keys=True)}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
