"""Cross-process writer lock for SofaScore Bronze MERGEs (D5, issue #1218).

Every Bronze write already goes through Iceberg MERGE with a commit-conflict
retry (``TrinoTableManager._execute_committing``), but that retry is only
serialized inside one process (``_COMMIT_LOCK`` is a ``threading.Lock``).
Lesson 55 observed a silent loss with two concurrent writers (``pool=2``) and
the mechanism was never established, so a second writer lane (package #3:
second history gateway, player lane) needs a conservative premise: at most
one process commits to SofaScore Bronze at a time.  The lock is taken only
around the contiguous block of ``save_to_iceberg`` calls at the end of a
phase -- network capture stays parallel, commits are serialized -- so the
cost is seconds of waiting per commit block.

Unlike the FotMob lock (``run_fotmob_scraper._writer_lock``) this one waits:
a busy lock is polled with ``pg_try_advisory_lock`` until
``SOFASCORE_WRITER_LOCK_TIMEOUT_SECONDS`` elapse, because the second lane is
legitimate work that should queue, not fail.  Inside an active refresh scope
(``SOFASCORE_SCOPE_DEADLINE_EPOCH``, #2133) the wait is additionally capped
to that absolute deadline minus a 30-second completion reserve, so repeated
reacquisition cannot starve the scope past the task timeout Airflow would
kill it at.  The session-level advisory lock is released when the connection
closes, so a killed process leaves no stale lock behind.  The DSN is the
Airflow metadata DB the scraper process already carries in
``AIRFLOW__DATABASE__SQL_ALCHEMY_CONN``.
"""

from __future__ import annotations

import faulthandler
import hashlib
import inspect
import json
import logging
import math
import os
import sys
import threading
import time
from contextlib import contextmanager
from typing import Callable, Iterator, Mapping, Optional

logger = logging.getLogger(__name__)

WRITER_LOCK_ENV = "SOFASCORE_WRITER_LOCK"
WRITER_LOCK_TIMEOUT_ENV = "SOFASCORE_WRITER_LOCK_TIMEOUT_SECONDS"
WRITER_LOCK_DSN_ENV = "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"
DEFAULT_WRITER_LOCK_TIMEOUT_SECONDS = 1800
SCOPE_DEADLINE_ENV = "SOFASCORE_SCOPE_DEADLINE_EPOCH"
SCOPE_DEADLINE_RESERVE_SECONDS = 30.0
# #2062: the longest a process may hold the global Bronze key. Below the
# waiters' own timeout, so a stuck holder is dumped and killed before it fails
# every other SofaScore writer (measured legit holds: p99 306s, max 1316s).
WRITER_LOCK_MAX_HOLD_ENV = "SOFASCORE_WRITER_LOCK_MAX_HOLD_SECONDS"
DEFAULT_WRITER_LOCK_MAX_HOLD_SECONDS = 1500
WRITER_LOCK_HOLD_EXIT_CODE = 75
WRITER_LOCK_POLL_SECONDS = 5.0
WRITER_LOCK_KEY = int.from_bytes(
    hashlib.blake2b(b"sofascore-bronze-writer", digest_size=8).digest(),
    "big",
    signed=True,
)
HEATMAPS_WRITER_LOCK_KEY = int.from_bytes(
    hashlib.blake2b(
        b"sofascore-bronze-writer:sofascore_player_heatmaps", digest_size=8
    ).digest(),
    "big",
    signed=True,
)
DEFAULT_MANIFEST_LOCK_TIMEOUT_SECONDS = 120


def _group_lock_key(name: str) -> int:
    return int.from_bytes(
        hashlib.blake2b(f"sofascore-bronze-writer:{name}".encode("ascii"), digest_size=8).digest(),
        "big",
        signed=True,
    )


WRITER_LOCK_GROUP_KEYS: dict[str, int] = {
    "global": WRITER_LOCK_KEY,
    "heatmaps": HEATMAPS_WRITER_LOCK_KEY,
    "season": _group_lock_key("season"),
    "matches": _group_lock_key("matches"),
    "players": _group_lock_key("players"),
    "rejected_rows": _group_lock_key("rejected_rows"),
    "manifest": _group_lock_key("manifest"),
}
MANIFEST_WRITER_LOCK_KEY = WRITER_LOCK_GROUP_KEYS["manifest"]
_SQLALCHEMY_PREFIX = "postgresql+psycopg2://"


class WriterLockTimeout(RuntimeError):
    """Another SofaScore writer held the Bronze lock for the whole timeout."""


def _abort_stuck_holder(message: str) -> None:
    """Dump every thread's stack and exit, which closes the PG session."""

    try:
        logger.critical(message)
        for handler in logging.getLogger().handlers:
            try:
                handler.flush()
            except Exception:
                pass
        faulthandler.dump_traceback(file=sys.stderr, all_threads=True)
        sys.stderr.flush()
    finally:
        # Diagnostics must never keep a stuck holder (and its lock) alive.
        os._exit(WRITER_LOCK_HOLD_EXIT_CODE)


def _writer_lock_dsn(env: Mapping[str, str]) -> str:
    dsn = str(env.get(WRITER_LOCK_DSN_ENV, "")).strip()
    if not dsn:
        raise RuntimeError(
            f"{WRITER_LOCK_DSN_ENV} is not set; the SofaScore bronze writer lock "
            f"cannot be taken (set {WRITER_LOCK_ENV}=0 only for offline replay)"
        )
    if dsn.startswith(_SQLALCHEMY_PREFIX):
        dsn = "postgresql://" + dsn[len(_SQLALCHEMY_PREFIX):]
    return dsn


@contextmanager
def bronze_writer_lock(
    environ: Optional[Mapping[str, str]] = None,
    *,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    wall_clock: Callable[[], float] = time.time,
    _lock_key: int = WRITER_LOCK_KEY,
    _bounded_hold: Optional[bool] = None,
    _abort: Callable[[str], None] = _abort_stuck_holder,
    _timer: Optional[Callable[..., threading.Timer]] = None,
) -> Iterator[bool]:
    """Hold the SofaScore Bronze writer lock for the duration of the block.

    Yields ``True`` once the advisory lock is held, or ``False`` when the lock
    is explicitly disabled (``SOFASCORE_WRITER_LOCK=0|false|no``).  There is
    no silent bypass: a missing DSN with the lock enabled fails closed.
    """

    env = os.environ if environ is None else environ
    if str(env.get(WRITER_LOCK_ENV, "1")).strip().casefold() in {"0", "false", "no"}:
        logger.warning(
            "SofaScore writer lock disabled via %s — parallel Bronze writes "
            "are not serialized",
            WRITER_LOCK_ENV,
        )
        yield False
        return

    dsn = _writer_lock_dsn(env)
    timeout = int(
        env.get(WRITER_LOCK_TIMEOUT_ENV, DEFAULT_WRITER_LOCK_TIMEOUT_SECONDS)
    )
    scope_deadline = str(env.get(SCOPE_DEADLINE_ENV, "")).strip()
    if scope_deadline:
        remaining = (
            float(scope_deadline) - wall_clock() - SCOPE_DEADLINE_RESERVE_SECONDS
        )
        timeout = min(timeout, max(0, int(remaining)))

    # Global and explicit table-scoped writer keys are bounded: a season key legitimately spans capture.
    is_bounded = (_lock_key == WRITER_LOCK_KEY) if _bounded_hold is None else _bounded_hold
    max_hold = (
        float(env.get(WRITER_LOCK_MAX_HOLD_ENV, DEFAULT_WRITER_LOCK_MAX_HOLD_SECONDS))
        if is_bounded else None
    )

    import psycopg2

    connect_kwargs: dict[str, object] = {}
    if "connect_timeout" not in dsn:
        try:
            params = inspect.signature(psycopg2.connect).parameters
            accepts_timeout = "connect_timeout" in params or any(
                p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()
            )
        except (TypeError, ValueError):
            accepts_timeout = True
        if accepts_timeout:
            connect_kwargs["connect_timeout"] = min(
                10, max(1, int(math.ceil(timeout)) if timeout > 0 else 1)
            )
    connection = psycopg2.connect(dsn, **connect_kwargs)
    watchdog = None
    try:
        connection.autocommit = True
        started = clock()
        warned = False
        while True:
            with connection.cursor() as cursor:
                cursor.execute("SELECT pg_try_advisory_lock(%s)", (_lock_key,))
                acquired = bool(cursor.fetchone()[0])
            waited = clock() - started
            if acquired:
                if waited:
                    logger.info(
                        "SofaScore bronze writer lock (key %s) acquired after %.0fs",
                        _lock_key, waited,
                    )
                break
            if waited >= timeout:
                raise WriterLockTimeout(
                    "another SofaScore writer held the bronze writer lock "
                    f"(key {_lock_key}) for {timeout}s; giving up"
                )
            if not warned:
                warned = True
                logger.warning(
                    "SofaScore bronze writer lock (key %s) is busy; waiting up to %ss",
                    _lock_key, timeout,
                )
            sleep(WRITER_LOCK_POLL_SECONDS)
        if max_hold is not None and max_hold > 0:
            watchdog = (_timer or threading.Timer)(max_hold, _abort, args=(
                f"SofaScore bronze writer lock hold limit exceeded: key {_lock_key} "
                f"held for {max_hold:.0f}s ({WRITER_LOCK_MAX_HOLD_ENV}); dumping "
                "stacks and exiting to release it",
            ))
            watchdog.daemon = True
            watchdog.start()
        yield True
    finally:
        if watchdog is not None:
            watchdog.cancel()
        # Closing the session releases the advisory lock; an explicit UNLOCK
        # would not run when the process dies.
        connection.close()


@contextmanager
def season_capture_lock(
    tournament_id: str | int,
    season_id: str | int,
    freshness_key: str,
    environ: Optional[Mapping[str, str]] = None,
    *,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> Iterator[bool]:
    """Serialize check→capture→raw/manifest flush for one season freshness.

    Unlike the Bronze writer key, this namespace preserves parallel capture
    of other seasons. PostgreSQL releases the session lock on process death;
    no new shared filesystem mount or live lockfile migration is needed.
    """
    identity = ["sofascore-season-capture-v1", str(tournament_id), str(season_id), freshness_key]
    if not all(isinstance(value, str) and value.strip() for value in identity):
        raise ValueError("season capture lock identity must not be empty")
    key = int.from_bytes(hashlib.blake2b(
        json.dumps(identity, separators=(",", ":")).encode(), digest_size=8,
    ).digest(), "big", signed=True)
    with bronze_writer_lock(environ, sleep=sleep, clock=clock, _lock_key=key) as acquired:
        yield acquired


@contextmanager
def heatmaps_writer_lock(
    environ: Optional[Mapping[str, str]] = None,
    *,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    wall_clock: Callable[[], float] = time.time,
    _abort: Callable[[str], None] = _abort_stuck_holder,
    _timer: Optional[Callable[..., threading.Timer]] = None,
) -> Iterator[bool]:
    """Table-scoped Bronze writer lock for ``iceberg.bronze.sofascore_player_heatmaps``.

    Serializes concurrent heatmap writers/replays with bounded-hold watchdog
    protection without blocking on unrelated SofaScore Bronze commits.
    """
    with bronze_writer_lock(
        environ,
        sleep=sleep,
        clock=clock,
        wall_clock=wall_clock,
        _lock_key=HEATMAPS_WRITER_LOCK_KEY,
        _bounded_hold=True,
        _abort=_abort,
        _timer=_timer,
    ) as acquired:
        yield acquired


_DEFAULT_BRONZE_WRITER_LOCK = bronze_writer_lock


@contextmanager
def scoped_bronze_writer_lock(
    group: str,
    environ: Optional[Mapping[str, str]] = None,
    *,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    wall_clock: Callable[[], float] = time.time,
    _abort: Callable[[str], None] = _abort_stuck_holder,
    _timer: Optional[Callable[..., threading.Timer]] = None,
) -> Iterator[bool]:
    """Acquire a disjoint table-group Bronze advisory lock.

    Delegates to ``bronze_writer_lock()`` when a test monkeypatches the module
    attribute with a zero-arg fake context manager.
    """
    if group not in WRITER_LOCK_GROUP_KEYS:
        raise ValueError(
            f"unknown SofaScore writer lock group {group!r}; "
            f"expected one of {sorted(WRITER_LOCK_GROUP_KEYS)}"
        )
    if bronze_writer_lock is not _DEFAULT_BRONZE_WRITER_LOCK:
        with bronze_writer_lock() as acquired:
            yield acquired
        return
    with bronze_writer_lock(
        environ,
        sleep=sleep,
        clock=clock,
        wall_clock=wall_clock,
        _lock_key=WRITER_LOCK_GROUP_KEYS[group],
        _bounded_hold=True,
        _abort=_abort,
        _timer=_timer,
    ) as acquired:
        yield acquired


@contextmanager
def manifest_writer_lock(
    environ: Optional[Mapping[str, str]] = None,
    *,
    timeout_seconds: int = DEFAULT_MANIFEST_LOCK_TIMEOUT_SECONDS,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
    wall_clock: Callable[[], float] = time.time,
    _abort: Callable[[str], None] = _abort_stuck_holder,
    _timer: Optional[Callable[..., threading.Timer]] = None,
) -> Iterator[bool]:
    """Bounded writer lock serializing ``iceberg.ops.sofascore_capture_manifest`` commits."""
    env = dict(os.environ if environ is None else environ)
    raw_timeout = str(env.get(WRITER_LOCK_TIMEOUT_ENV, "")).strip()
    effective_timeout = int(timeout_seconds)
    if raw_timeout:
        effective_timeout = min(int(raw_timeout), effective_timeout)
    env[WRITER_LOCK_TIMEOUT_ENV] = str(max(0, effective_timeout))
    with bronze_writer_lock(
        env,
        sleep=sleep,
        clock=clock,
        wall_clock=wall_clock,
        _lock_key=MANIFEST_WRITER_LOCK_KEY,
        _bounded_hold=True,
        _abort=_abort,
        _timer=_timer,
    ) as acquired:
        yield acquired


@contextmanager
def optional_manifest_writer_lock(
    environ: Optional[Mapping[str, str]] = None,
    *,
    timeout_seconds: int = DEFAULT_MANIFEST_LOCK_TIMEOUT_SECONDS,
) -> Iterator[bool]:
    """Take ``manifest_writer_lock`` in Airflow/DB contexts; no-op in pure offline tests."""
    env = os.environ if environ is None else environ
    if (
        not str(env.get(WRITER_LOCK_DSN_ENV, "")).strip()
        and not str(env.get("AIRFLOW_CTX_DAG_ID", "")).strip()
    ):
        yield False
        return
    with manifest_writer_lock(env, timeout_seconds=timeout_seconds) as acquired:
        yield acquired
