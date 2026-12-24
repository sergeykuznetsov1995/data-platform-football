"""Safari TLS transport, adaptive pacing, raw bundle persistence, and Bronze replay/writer."""

from __future__ import annotations

import json
import logging
import threading
import time
import uuid
from contextlib import nullcontext
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Mapping, Optional, Sequence

import pandas as pd

from scrapers.base.atomic_state import atomic_write_json
from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.base.resource_guards import managed_resource
from scrapers.sofascore.discovery import _close_settled
from scrapers.sofascore.heatmaps import (
    DEFAULT_HEATMAP_HOST,
    DEFAULT_HEATMAP_IMPERSONATE,
    HEATMAP_BRONZE_ARROW_SCHEMA,
    HEATMAP_BRONZE_TABLE,
    HEATMAP_NATURAL_KEYS,
    HEATMAP_PARTITION_COLS,
    MatchHeatmapPlan,
    PlayerFetchOutcome,
    build_match_bundle_bytes,
    heatmap_request_path,
    match_bundle_target,
    parse_match_bundle_to_bronze_rows,
    parse_player_heatmap_body,
)
from scrapers.sofascore.lease_client import _DiscoveryLeaseProvider, redact_sensitive
from scrapers.sofascore.partition_keys import assert_canonical_leagues
from scrapers.sofascore.raw_store import RawPayloadStore
from scrapers.sofascore.writer_lock import heatmaps_writer_lock
from scrapers.utils.rate_limiter import RateLimiter

logger = logging.getLogger(__name__)

DEFAULT_HEATMAP_DAG_ID = "operator_sofascore_all_mens_metadata"
DEFAULT_HEATMAP_RATE_LIMIT_PER_MINUTE = 180
MAX_HEATMAP_RATE_LIMIT_PER_MINUTE = 600
DEFAULT_LEASE_MAX_BYTES = 8 * 1024 * 1024
DEFAULT_LEASE_TTL_SECONDS = 3600
_LEASE_BYTE_HEADROOM = 0.9
_LEASE_TTL_MARGIN_SECONDS = 60.0
_ESTIMATED_BYTES_PER_PLAYER = 1024

SAFARI_HEATMAP_HEADERS: dict[str, str] = {
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Origin": "https://www.sofascore.com",
    "Referer": "https://www.sofascore.com/",
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.4 Safari/605.1.15"
    ),
}


class HeatmapTransportError(RuntimeError):
    """Base error for bounded heatmap transport failures."""


class HeatmapBudgetError(HeatmapTransportError):
    """Raised when the explicit paid-byte budget cap is reached."""


class HeatmapCircuitOpenError(HeatmapTransportError):
    """Raised when consecutive 403/challenge refusals trip the safety circuit."""


class HeatmapFetchError(HeatmapTransportError):
    """Raised when a single request exhausts bounded retries."""


def _utc_now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


class HeatmapRateLimiter(RateLimiter):
    """Token bucket with one-way step-down on HTTP 429 (`rate -> 180 -> 60 -> 20`)."""

    def __init__(self, rate_per_minute: int = DEFAULT_HEATMAP_RATE_LIMIT_PER_MINUTE) -> None:
        if (
            isinstance(rate_per_minute, bool)
            or not isinstance(rate_per_minute, int)
            or not 1 <= rate_per_minute <= MAX_HEATMAP_RATE_LIMIT_PER_MINUTE
        ):
            raise ValueError(
                f"rate_per_minute must be an integer in 1..{MAX_HEATMAP_RATE_LIMIT_PER_MINUTE}, "
                f"got {rate_per_minute!r}"
            )
        super().__init__(max_requests=rate_per_minute, window_seconds=60.0, burst_size=1)
        self.rate_per_minute = rate_per_minute

    def on_rate_limited(self) -> int:
        """Step down pacing one-way on source HTTP 429 and return the new rate."""
        with self._lock:
            self._refill()
            current = int(self.config.max_requests)
            if current > 180:
                target = 180
            elif current > 60:
                target = 60
            elif current > 20:
                target = 20
            else:
                return current
            self.config.max_requests = target
            self.config.burst_size = 1
            self._refill_rate = target / 60.0
            self._tokens = min(self._tokens, 1.0)
            self.rate_per_minute = target
            logger.warning(
                "SofaScore heatmap HTTP 429: stepping down rate limit %d -> %d req/min",
                current,
                target,
            )
            return target


def _default_curl_session_factory(impersonate: str, _timeout_seconds: float) -> Any:
    from curl_cffi import requests as cfreq

    session = cfreq.Session(impersonate=impersonate)
    session.trust_env = False
    return session


def _extract_response_bytes(response: Any) -> bytes:
    content = getattr(response, "content", b"")
    if isinstance(content, bytearray):
        return bytes(content)
    if isinstance(content, str):
        return content.encode("utf-8")
    if isinstance(content, bytes):
        return content
    return bytes(content or b"")


def _is_challenge_response(body: bytes) -> bool:
    try:
        payload = json.loads(body.decode("utf-8"))
    except Exception:
        return False
    return (
        isinstance(payload, dict)
        and isinstance(payload.get("error"), dict)
        and payload["error"].get("reason") == "challenge"
    )


class SafariLeaseHeatmapTransport:
    """Metered sticky-lease Safari TLS transport over the SofaScore gateway."""

    def __init__(
        self,
        *,
        control_url: str,
        budget_cap_bytes: int,
        run_id: str,
        task_id: str = "sofascore_heatmap_worker",
        dag_id: str = DEFAULT_HEATMAP_DAG_ID,
        control_token: Optional[str] = None,
        base_url: str = DEFAULT_HEATMAP_HOST,
        impersonate: str = DEFAULT_HEATMAP_IMPERSONATE,
        per_lease_max_bytes: int = DEFAULT_LEASE_MAX_BYTES,
        lease_ttl_seconds: int = DEFAULT_LEASE_TTL_SECONDS,
        timeout_seconds: float = 20.0,
        max_attempts: int = 3,
        max_consecutive_403: int = 3,
        rate_limiter: Optional[HeatmapRateLimiter] = None,
        lease_provider: Optional[Any] = None,
        session_factory: Optional[Callable[[str, float], Any]] = None,
        sleeper: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if not base_url.startswith("https://"):
            raise ValueError("SofaScore heatmap base_url must use https")
        if isinstance(budget_cap_bytes, bool) or not isinstance(budget_cap_bytes, int) or budget_cap_bytes <= 0:
            raise ValueError("budget_cap_bytes must be a positive integer")
        if per_lease_max_bytes <= 0 or lease_ttl_seconds <= 0:
            raise ValueError("per_lease_max_bytes and lease_ttl_seconds must be positive")
        if max_attempts < 1 or max_consecutive_403 < 1:
            raise ValueError("max_attempts and max_consecutive_403 must be positive")

        self.base_url = base_url.rstrip("/")
        self.impersonate = str(impersonate)
        self.budget_cap_bytes = int(budget_cap_bytes)
        self.per_lease_max_bytes = int(per_lease_max_bytes)
        self.lease_ttl_seconds = int(lease_ttl_seconds)
        self.timeout_seconds = float(timeout_seconds)
        self.max_attempts = int(max_attempts)
        self.max_consecutive_403 = int(max_consecutive_403)
        self.run_id = str(run_id)
        self.task_id = str(task_id)
        self._sleeper = sleeper
        self._clock = clock
        self._rate_limiter = rate_limiter or HeatmapRateLimiter()
        self._provider = lease_provider or _DiscoveryLeaseProvider(
            control_url,
            control_token=control_token,
            dag_id=dag_id,
        )
        self._control_token = control_token or getattr(self._provider, "_control_token", "")
        self._session_factory = session_factory or _default_curl_session_factory

        self._lock = threading.RLock()
        self._state_cond = threading.Condition(self._lock)
        self._local = threading.local()
        self._tracked_sessions: list[Any] = []
        self._lease: Optional[Any] = None
        self._proxy_url: Optional[str] = None
        self._lease_generation = 0
        self._in_flight = 0
        self._rotating = False
        self._closing = False
        self._lease_estimated_bytes = 0
        self._lease_count = 0
        self._upstream_repins = 0
        self._provider_bytes = 0
        self._requests = 0
        self._ok_200 = 0
        self._not_found_404 = 0
        self._http_429 = 0
        self._http_403 = 0
        self._consecutive_403 = 0
        self._last_403_generation: Optional[int] = None
        self._accounting_status = "verified"

    @property
    def stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "requests": self._requests,
                "ok_200": self._ok_200,
                "not_found_404": self._not_found_404,
                "http_429": self._http_429,
                "http_403": self._http_403,
                "provider_bytes": self._provider_bytes,
                "lease_count": self._lease_count,
                "upstream_repins": self._upstream_repins,
                "accounting_status": self._accounting_status,
                "rate_per_minute": self._rate_limiter.rate_per_minute,
            }

    @property
    def estimated_spent_bytes(self) -> int:
        with self._lock:
            return self._provider_bytes + self._lease_estimated_bytes

    def has_budget_for(self, estimated_bytes: int = 0) -> bool:
        needed = max(0, int(estimated_bytes))
        with self._lock:
            return (self._provider_bytes + self._lease_estimated_bytes + needed) <= self.budget_cap_bytes

    def _redact(self, value: Any, lease: Optional[Any] = None) -> str:
        with self._lock:
            active = lease or self._lease
            proxy_url = str(self._proxy_url or "")
        return redact_sensitive(
            value,
            secrets=(
                str(getattr(active, "token", "") or ""),
                proxy_url,
                self._control_token,
            ),
        )

    def _close_tracked_sessions_locked(self) -> None:
        sessions = list(self._tracked_sessions)
        self._tracked_sessions.clear()
        for session in sessions:
            closer = getattr(session, "close", None)
            if callable(closer):
                try:
                    closer()
                except Exception:
                    pass

    def _acquire_locked(self) -> tuple[int, str]:
        remaining = self.budget_cap_bytes - self._provider_bytes
        if remaining <= 0:
            raise HeatmapBudgetError(
                f"Heatmap paid-byte budget exhausted: {self._provider_bytes}/{self.budget_cap_bytes}"
            )
        lease = None
        try:
            lease = self._provider.acquire(
                max_bytes=min(self.per_lease_max_bytes, remaining),
                ttl_seconds=self.lease_ttl_seconds,
                run_id=self.run_id,
                task_id=self.task_id,
            )
            proxy_url = self._provider.authenticated_proxy_url(lease)
            self._lease = lease
            self._proxy_url = proxy_url
            self._lease_estimated_bytes = 0
            self._lease_count += 1
            self._lease_generation += 1
            return self._lease_generation, proxy_url
        except Exception as exc:
            if self._lease is None and lease is not None:
                self._lease = lease
            msg = self._redact(exc, lease=lease)
            is_transport_err = isinstance(exc, HeatmapTransportError)
            self._release_locked(raise_on_error=False)
            if is_transport_err:
                raise HeatmapTransportError(msg) from None
            raise HeatmapTransportError(f"Heatmap lease unavailable: {msg}") from None

    def _release_locked(self, *, raise_on_error: bool) -> None:
        lease = self._lease
        self._lease = None
        self._proxy_url = None
        self._lease_estimated_bytes = 0
        self._close_tracked_sessions_locked()
        if lease is None:
            return
        try:
            snapshot = _close_settled(self._provider, lease, self._sleeper)
        except Exception as exc:
            self._provider_bytes += int(getattr(lease, "max_bytes", 0) or 0)
            self._accounting_status = "unresolved_close"
            if raise_on_error:
                msg = self._redact(exc, lease=lease)
                raise HeatmapTransportError(f"Heatmap lease close failed: {msg}") from None
            return
        self._provider_bytes += int(snapshot.provider_bytes)
        self._upstream_repins += int(snapshot.upstream_repins)
        if self._provider_bytes > self.budget_cap_bytes and raise_on_error:
            raise HeatmapBudgetError(
                f"Heatmap paid-byte budget exceeded: {self._provider_bytes}/{self.budget_cap_bytes}"
            )

    def _rotate_locked(self, *, expected_generation: Optional[int], raise_on_error: bool) -> None:
        if self._closing:
            return
        if expected_generation is not None and self._lease_generation != expected_generation:
            while self._rotating:
                self._state_cond.wait()
            return
        if self._lease is None:
            return
        if self._rotating:
            while self._rotating:
                self._state_cond.wait()
            return
        self._rotating = True
        self._lease_generation += 1
        self._state_cond.notify_all()
        try:
            while self._in_flight > 0:
                self._state_cond.wait()
            self._release_locked(raise_on_error=raise_on_error)
        finally:
            self._rotating = False
            self._state_cond.notify_all()

    def _acquire_slot(self) -> tuple[Any, str, int]:
        with self._lock:
            while self._rotating:
                self._state_cond.wait()
            if self._closing:
                raise HeatmapTransportError("Heatmap transport is closed")
            lease = self._lease
            if lease is not None and (
                self._lease_estimated_bytes >= _LEASE_BYTE_HEADROOM * lease.max_bytes
                or self._clock() >= lease.expires_at - _LEASE_TTL_MARGIN_SECONDS
            ):
                self._rotate_locked(expected_generation=self._lease_generation, raise_on_error=True)
                if self._closing:
                    raise HeatmapTransportError("Heatmap transport is closed")
            if self._lease is None or self._proxy_url is None:
                gen, proxy_url = self._acquire_locked()
            else:
                gen, proxy_url = self._lease_generation, self._proxy_url
            self._in_flight += 1
        try:
            session = self._session_for_generation(gen)
        except Exception:
            with self._lock:
                self._in_flight -= 1
                self._state_cond.notify_all()
            raise
        return session, proxy_url, gen

    def _record_403_and_rotate_locked(self, gen: int) -> int:
        self._http_403 += 1
        if self._last_403_generation != gen:
            self._last_403_generation = gen
            self._consecutive_403 += 1
        consec_403 = self._consecutive_403
        self._rotate_locked(expected_generation=gen, raise_on_error=True)
        return consec_403

    def _session_for_generation(self, generation: int) -> Any:
        session = getattr(self._local, "session", None)
        if session is not None and getattr(self._local, "generation", None) == generation:
            return session
        if session is not None:
            closer = getattr(session, "close", None)
            if callable(closer):
                try:
                    closer()
                except Exception:
                    pass
            self._local.session = None
            self._local.generation = None
        new_session = self._session_factory(self.impersonate, self.timeout_seconds)
        try:
            new_session.trust_env = False
        except Exception:
            pass
        with self._lock:
            if self._closing:
                closer = getattr(new_session, "close", None)
                if callable(closer):
                    try:
                        closer()
                    except Exception:
                        pass
                raise HeatmapTransportError("Heatmap transport is closed")
            self._tracked_sessions.append(new_session)
            if generation == self._lease_generation:
                self._local.session = new_session
                self._local.generation = generation
        return new_session

    def fetch_player_heatmap(self, match_id: str, player_id: str) -> PlayerFetchOutcome:
        """Fetch one match-player heatmap JSON using Safari TLS over a sticky lease."""
        path = heatmap_request_path(match_id, player_id)
        url = f"{self.base_url}{path}"
        last_error: Optional[Exception] = None

        for attempt in range(1, self.max_attempts + 1):
            session, proxy_url, gen = self._acquire_slot()
            response: Any = None
            transport_exc_msg: Optional[str] = None
            try:
                self._rate_limiter.acquire()
                with self._lock:
                    self._requests += 1
                response = session.get(
                    url,
                    headers=dict(SAFARI_HEATMAP_HEADERS),
                    proxies={"http": proxy_url, "https": proxy_url},
                    timeout=self.timeout_seconds,
                    allow_redirects=False,
                )
            except Exception as exc:
                transport_exc_msg = self._redact(exc)
            finally:
                with self._lock:
                    self._in_flight -= 1
                    self._state_cond.notify_all()

            if transport_exc_msg is not None:
                last_error = HeatmapFetchError(f"Transport error on {path}: {transport_exc_msg}")
                with self._lock:
                    self._rotate_locked(expected_generation=gen, raise_on_error=True)
                if attempt < self.max_attempts:
                    self._sleeper(min(2 ** (attempt - 1), 4))
                    continue
                raise last_error from None

            body = _extract_response_bytes(response)
            status = int(getattr(response, "status_code", 0) or 0)
            with self._lock:
                if self._lease_generation == gen:
                    self._lease_estimated_bytes += len(body) + 512

            if status == 200:
                if _is_challenge_response(body):
                    with self._lock:
                        consec_403 = self._record_403_and_rotate_locked(gen)
                    if consec_403 >= self.max_consecutive_403:
                        raise HeatmapCircuitOpenError(
                            f"Consecutive challenge responses reached {consec_403}"
                        )
                    last_error = HeatmapFetchError(f"Challenge JSON on {path}")
                    if attempt < self.max_attempts:
                        self._sleeper(min(2 ** (attempt - 1), 4))
                        continue
                    raise last_error
                # Validate valid heatmap JSON before accepting 200; malformed/HTML 200 rotates & retries.
                try:
                    parse_player_heatmap_body(body)
                except (ValueError, TypeError) as exc:
                    parse_err = str(exc)
                    with self._lock:
                        self._rotate_locked(expected_generation=gen, raise_on_error=True)
                    last_error = HeatmapFetchError(f"Malformed HTTP 200 payload on {path}: {parse_err}")
                    if attempt < self.max_attempts:
                        self._sleeper(min(2 ** (attempt - 1), 4))
                        continue
                    raise last_error from None
                with self._lock:
                    if self._lease_generation == gen:
                        self._consecutive_403 = 0
                        self._last_403_generation = None
                    self._ok_200 += 1
                return PlayerFetchOutcome(
                    match_id=str(match_id),
                    player_id=str(player_id),
                    http_status=200,
                    raw_body=body,
                    fetched_at=_utc_now_iso(),
                    request_path=path,
                )

            if status == 404:
                with self._lock:
                    if self._lease_generation == gen:
                        self._consecutive_403 = 0
                        self._last_403_generation = None
                    self._not_found_404 += 1
                return PlayerFetchOutcome(
                    match_id=str(match_id),
                    player_id=str(player_id),
                    http_status=404,
                    raw_body=None,
                    fetched_at=_utc_now_iso(),
                    request_path=path,
                )

            if status == 403:
                with self._lock:
                    consec_403 = self._record_403_and_rotate_locked(gen)
                if consec_403 >= self.max_consecutive_403:
                    raise HeatmapCircuitOpenError(
                        f"Consecutive HTTP 403 responses reached {consec_403}"
                    )
                last_error = HeatmapFetchError(f"HTTP 403 on {path}")
                if attempt < self.max_attempts:
                    self._sleeper(min(2 ** (attempt - 1), 4))
                    continue
                raise last_error

            if status == 429:
                with self._lock:
                    self._http_429 += 1
                    self._rate_limiter.on_rate_limited()
                    self._rotate_locked(expected_generation=gen, raise_on_error=True)
                last_error = HeatmapFetchError(f"HTTP 429 on {path}")
                if attempt < self.max_attempts:
                    self._sleeper(min(2 ** (attempt - 1), 4))
                    continue
                raise last_error

            if 500 <= status <= 599:
                with self._lock:
                    self._rotate_locked(expected_generation=gen, raise_on_error=True)
                last_error = HeatmapFetchError(f"HTTP {status} on {path}")
                if attempt < self.max_attempts:
                    self._sleeper(min(2 ** (attempt - 1), 4))
                    continue
                raise last_error

            raise HeatmapFetchError(f"Unexpected HTTP {status} on {path}")

        raise last_error or HeatmapFetchError(f"Exhausted retries on {path}")

    def close(self) -> None:
        try:
            with self._lock:
                self._closing = True
                self._state_cond.notify_all()
                while self._in_flight > 0:
                    self._state_cond.wait()
                self._release_locked(raise_on_error=False)
                self._state_cond.notify_all()
        finally:
            closer = getattr(self._provider, "close_session", None)
            if callable(closer):
                closer()

    def __enter__(self) -> "SafariLeaseHeatmapTransport":
        return self

    def __exit__(self, _exc_type: Any, _exc: Any, _tb: Any) -> bool:
        self.close()
        return False


def write_heatmap_rows_pyiceberg(
    rows: Sequence[Mapping[str, Any]],
    *,
    pywriter: PyIcebergBronzeWriter,
    batch_id: str,
) -> Optional[Any]:
    """Ensure ``bronze.sofascore_player_heatmaps`` and atomically upsert partition scopes."""
    pywriter.ensure_table(
        "bronze",
        HEATMAP_BRONZE_TABLE,
        HEATMAP_BRONZE_ARROW_SCHEMA,
        partition_columns=HEATMAP_PARTITION_COLS,
    )
    if not rows:
        return None
    assert_canonical_leagues(pd.DataFrame({"league": [row["league"] for row in rows]}))

    by_scope: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    for row in rows:
        key = (str(row["league"]), str(row["season"]))
        by_scope.setdefault(key, []).append(row)

    scopes = [
        ({"league": league, "season": season}, scope_rows)
        for (league, season), scope_rows in sorted(by_scope.items())
    ]
    return pywriter.commit_upsert_scopes(
        scopes,
        database="bronze",
        table=HEATMAP_BRONZE_TABLE,
        natural_key=HEATMAP_NATURAL_KEYS,
        source="sofascore",
        batch_id=batch_id,
    )


@dataclass
class HeatmapCheckpoint:
    """Atomic JSON checkpoint tracking completed matches and aggregate metrics."""

    completed_matches: set[str] = field(default_factory=set)
    failed_matches: dict[str, str] = field(default_factory=dict)
    matches_done: int = 0
    requests: int = 0
    ok_200: int = 0
    not_found_404: int = 0
    provider_bytes: int = 0
    http_429: int = 0
    http_403: int = 0
    updated_at: str = ""

    @classmethod
    def load(cls, path: str | Path) -> "HeatmapCheckpoint":
        target = Path(path)
        if not target.exists():
            return cls()
        raw = json.loads(target.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Heatmap checkpoint must be a JSON object: {target}")
        metrics = raw.get("metrics") or {}
        return cls(
            completed_matches={str(m) for m in (raw.get("completed_matches") or []) if str(m).strip()},
            failed_matches={str(k): str(v) for k, v in (raw.get("failed_matches") or {}).items()},
            matches_done=int(metrics.get("matches_done", 0) or 0),
            requests=int(metrics.get("requests", 0) or 0),
            ok_200=int(metrics.get("ok_200", 0) or 0),
            not_found_404=int(metrics.get("not_found_404", 0) or 0),
            provider_bytes=int(metrics.get("provider_bytes", 0) or 0),
            http_429=int(metrics.get("http_429", 0) or 0),
            http_403=int(metrics.get("http_403", 0) or 0),
            updated_at=str(raw.get("updated_at") or ""),
        )

    def save(self, path: str | Path) -> Path:
        self.updated_at = _utc_now_iso()
        payload = {
            "completed_matches": sorted(self.completed_matches, key=int),
            "failed_matches": dict(sorted(self.failed_matches.items())),
            "metrics": {
                "matches_done": self.matches_done,
                "requests": self.requests,
                "ok_200": self.ok_200,
                "not_found_404": self.not_found_404,
                "provider_bytes": self.provider_bytes,
                "http_429": self.http_429,
                "http_403": self.http_403,
            },
            "updated_at": self.updated_at,
        }
        return atomic_write_json(path, payload)


@dataclass(frozen=True)
class CollectionSummary:
    """Summary returned by a live or replay heatmap run (contains no secrets)."""

    batch_id: str
    matches_planned: int
    matches_skipped_done: int
    matches_completed: int
    matches_failed: int
    rows_written: int
    requests: int
    ok_200: int
    not_found_404: int
    provider_bytes: int
    http_429: int
    http_403: int
    source_request_count: int
    halted_reason: Optional[str] = None
    stopped_reason: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def run_heatmap_collection(
    plans: Sequence[MatchHeatmapPlan],
    *,
    raw_store: RawPayloadStore,
    transport_factory: Optional[Callable[[int], Any]] = None,
    shared_transport: Optional[Any] = None,
    pyiceberg_writer: Optional[PyIcebergBronzeWriter] = None,
    checkpoint_path: Optional[str | Path] = None,
    workers: int = 3,
    flush_matches: int = 50,
    batch_id: Optional[str] = None,
    freshness_key: str = "final",
    commit_lock: Optional[threading.Lock] = None,
    use_bronze_writer_lock: bool = False,
    max_runtime_seconds: Optional[float] = None,
    monotonic_clock: Callable[[], float] = time.monotonic,
) -> CollectionSummary:
    """Collect match-level heatmap bundles in parallel, persist raw, and flush to Bronze."""
    if workers < 1 or flush_matches < 1:
        raise ValueError("workers and flush_matches must be positive")
    if shared_transport is not None and transport_factory is not None:
        raise ValueError("Specify at most one of shared_transport or transport_factory")
    if shared_transport is None and transport_factory is None:
        raise ValueError("Either shared_transport or transport_factory is required")
    if max_runtime_seconds is not None and max_runtime_seconds <= 0:
        raise ValueError("max_runtime_seconds must be positive")

    effective_batch_id = batch_id or f"sofascore-heatmaps-{uuid.uuid4().hex[:12]}"
    checkpoint = HeatmapCheckpoint.load(checkpoint_path) if checkpoint_path else HeatmapCheckpoint()

    pending_plans = [p for p in plans if p.match_id not in checkpoint.completed_matches]
    skipped_done = len(plans) - len(pending_plans)

    work_lock = threading.Lock()
    raw_lock = threading.Lock()
    buffer_lock = threading.Lock()
    flush_lock = commit_lock or threading.Lock()
    stop_event = threading.Event()
    stop_claiming_event = threading.Event()
    work_idx = 0
    in_flight_estimated_bytes = 0
    deadline = None if max_runtime_seconds is None else monotonic_clock() + float(max_runtime_seconds)

    pending_match_ids: list[str] = []
    pending_rows: list[dict[str, Any]] = []
    transport_stats: list[dict[str, Any]] = []
    failed_matches: dict[str, str] = {}
    halted_reasons: list[str] = []
    stopped_reasons: list[str] = []
    rows_written = 0
    matches_completed = 0

    def flush_pending() -> None:
        nonlocal rows_written, matches_completed
        with buffer_lock:
            if not pending_match_ids:
                return
            batch_match_ids = list(pending_match_ids)
            batch_rows = list(pending_rows)
            pending_match_ids.clear()
            pending_rows.clear()

        with flush_lock:
            if pyiceberg_writer is not None and batch_rows:
                try:
                    lock_cm = heatmaps_writer_lock() if use_bronze_writer_lock else nullcontext()
                    with lock_cm:
                        res = write_heatmap_rows_pyiceberg(
                            batch_rows,
                            pywriter=pyiceberg_writer,
                            batch_id=effective_batch_id,
                        )
                except Exception as exc:
                    err = f"BronzeWriteError: {type(exc).__name__}: {exc}"
                    logger.error("Bronze write failed; raw bundles preserved for replay: %s", err)
                    with buffer_lock:
                        for mid in batch_match_ids:
                            failed_matches[mid] = err
                        halted_reasons.append(err)
                    stop_event.set()
                    return
                if res is not None and res.committed:
                    rows_written += int(res.rows_written)
            checkpoint.completed_matches.update(batch_match_ids)
            for mid in batch_match_ids:
                checkpoint.failed_matches.pop(mid, None)
            matches_completed += len(batch_match_ids)
            checkpoint.matches_done += len(batch_match_ids)
            if checkpoint_path:
                try:
                    checkpoint.save(checkpoint_path)
                except Exception as exc:
                    err = f"CheckpointSaveError: {type(exc).__name__}: {exc}"
                    logger.error("Checkpoint save failed: %s", err)
                    with buffer_lock:
                        halted_reasons.append(err)
                    stop_event.set()
                    return

    def _run_worker_loop(active_transport: Any) -> None:
        nonlocal work_idx, in_flight_estimated_bytes
        while not stop_event.is_set() and not stop_claiming_event.is_set():
            claimed_estimated_bytes = 0
            with work_lock:
                if stop_event.is_set() or stop_claiming_event.is_set():
                    break
                if deadline is not None and monotonic_clock() >= deadline:
                    with buffer_lock:
                        stopped_reasons.append("max_runtime_reached")
                    stop_claiming_event.set()
                    break
                if work_idx >= len(pending_plans):
                    break
                candidate_plan = pending_plans[work_idx]
                has_budget_fn = getattr(active_transport, "has_budget_for", None)
                if callable(has_budget_fn):
                    estimated_match_bytes = max(1, len(candidate_plan.player_ids)) * _ESTIMATED_BYTES_PER_PLAYER
                    if not has_budget_fn(in_flight_estimated_bytes + estimated_match_bytes):
                        with buffer_lock:
                            stopped_reasons.append("budget_cap_reached")
                        stop_claiming_event.set()
                        break
                    claimed_estimated_bytes = estimated_match_bytes
                    in_flight_estimated_bytes += claimed_estimated_bytes
                work_idx += 1
                plan = candidate_plan

            try:
                outcomes: list[PlayerFetchOutcome] = []
                match_error: Optional[str] = None
                stopped_cleanly = False
                for pid in plan.player_ids:
                    if stop_event.is_set():
                        stopped_cleanly = True
                        break
                    try:
                        outcomes.append(active_transport.fetch_player_heatmap(plan.match_id, pid))
                    except (HeatmapCircuitOpenError, HeatmapBudgetError) as exc:
                        match_error = f"{type(exc).__name__}: {exc}"
                        with buffer_lock:
                            halted_reasons.append(match_error)
                        stop_event.set()
                        break
                    except Exception as exc:
                        match_error = f"{type(exc).__name__}: {exc}"
                        break

                if stopped_cleanly and match_error is None:
                    continue

                if match_error is not None or len(outcomes) != len(plan.player_ids):
                    with buffer_lock:
                        failed_matches[plan.match_id] = match_error or "incomplete_match"
                    continue

                bundle_bytes = build_match_bundle_bytes(plan, outcomes)
                target = match_bundle_target(plan, freshness_key=freshness_key)
                with raw_lock:
                    record = raw_store.store_bytes(
                        target,
                        bundle_bytes,
                        request_url=f"{DEFAULT_HEATMAP_HOST}/api/v1/event/{plan.match_id}/heatmap-bundle",
                        http_status=200,
                        response_headers={"content-type": "application/json"},
                    )
                rows = parse_match_bundle_to_bronze_rows(
                    bundle_bytes,
                    raw_blob_key=record.blob_key,
                    batch_id=effective_batch_id,
                )
                should_flush = False
                with buffer_lock:
                    pending_match_ids.append(plan.match_id)
                    pending_rows.extend(rows)
                    if len(pending_match_ids) >= flush_matches:
                        should_flush = True
                if should_flush:
                    flush_pending()
            finally:
                if claimed_estimated_bytes:
                    with work_lock:
                        in_flight_estimated_bytes -= claimed_estimated_bytes

    def worker_fn(worker_idx: int) -> None:
        transport: Any = None
        try:
            if shared_transport is not None:
                _run_worker_loop(shared_transport)
            else:
                assert transport_factory is not None
                transport = transport_factory(worker_idx)
                with managed_resource(transport):
                    _run_worker_loop(transport)
        except Exception as exc:
            err = f"WorkerError: {type(exc).__name__}: {exc}"
            logger.error("Heatmap worker %d failed unexpectedly: %s", worker_idx, err)
            with buffer_lock:
                halted_reasons.append(err)
            stop_event.set()
        finally:
            # For per-worker transports, read stats AFTER managed_resource exits so the final closed lease is billed.
            if transport is not None:
                stats = getattr(transport, "stats", None)
                if isinstance(stats, dict):
                    with buffer_lock:
                        transport_stats.append(dict(stats))

    worker_count = min(workers, max(1, len(pending_plans)))
    if pending_plans:
        threads = [
            threading.Thread(target=worker_fn, args=(idx,), name=f"ss-heatmap-{idx}", daemon=False)
            for idx in range(worker_count)
        ]
        if shared_transport is not None:
            try:
                with managed_resource(shared_transport):
                    for th in threads:
                        th.start()
                    for th in threads:
                        th.join()
            except Exception as exc:
                err = f"WorkerError: {type(exc).__name__}: {exc}"
                logger.error("Shared heatmap transport failed: %s", err)
                with buffer_lock:
                    halted_reasons.append(err)
                stop_event.set()
            finally:
                for th in threads:
                    if th.is_alive():
                        th.join()
                stats = getattr(shared_transport, "stats", None)
                if isinstance(stats, dict):
                    transport_stats.append(dict(stats))
        else:
            for th in threads:
                th.start()
            for th in threads:
                th.join()

    flush_pending()

    req_sum = sum(int(s.get("requests", 0)) for s in transport_stats)
    ok_sum = sum(int(s.get("ok_200", 0)) for s in transport_stats)
    nf_sum = sum(int(s.get("not_found_404", 0)) for s in transport_stats)
    bytes_sum = sum(int(s.get("provider_bytes", 0)) for s in transport_stats)
    r429_sum = sum(int(s.get("http_429", 0)) for s in transport_stats)
    r403_sum = sum(int(s.get("http_403", 0)) for s in transport_stats)

    if checkpoint_path:
        checkpoint.failed_matches.update(failed_matches)
        checkpoint.requests += req_sum
        checkpoint.ok_200 += ok_sum
        checkpoint.not_found_404 += nf_sum
        checkpoint.provider_bytes += bytes_sum
        checkpoint.http_429 += r429_sum
        checkpoint.http_403 += r403_sum
        checkpoint.save(checkpoint_path)

    return CollectionSummary(
        batch_id=effective_batch_id,
        matches_planned=len(plans),
        matches_skipped_done=skipped_done,
        matches_completed=matches_completed,
        matches_failed=len(failed_matches),
        rows_written=rows_written,
        requests=req_sum,
        ok_200=ok_sum,
        not_found_404=nf_sum,
        provider_bytes=bytes_sum,
        http_429=r429_sum,
        http_403=r403_sum,
        source_request_count=req_sum,
        halted_reason=halted_reasons[0] if halted_reasons else None,
        stopped_reason=None if halted_reasons else (stopped_reasons[0] if stopped_reasons else None),
    )


def replay_match_bundles_to_bronze(
    plans: Sequence[MatchHeatmapPlan],
    *,
    raw_store: RawPayloadStore,
    pyiceberg_writer: PyIcebergBronzeWriter,
    batch_id: Optional[str] = None,
    freshness_key: str = "final",
    flush_matches: int = 100,
    use_bronze_writer_lock: bool = False,
) -> CollectionSummary:
    """Re-parse committed raw match bundles into Bronze with zero source requests."""
    if flush_matches < 1:
        raise ValueError("flush_matches must be positive")
    effective_batch_id = batch_id or f"sofascore-heatmaps-replay-{uuid.uuid4().hex[:12]}"

    pending_rows: list[dict[str, Any]] = []
    matches_replayed = 0
    rows_written = 0
    ok_200 = 0
    not_found_404 = 0

    def _flush() -> None:
        nonlocal rows_written
        if not pending_rows:
            return
        lock_cm = heatmaps_writer_lock() if use_bronze_writer_lock else nullcontext()
        with lock_cm:
            res = write_heatmap_rows_pyiceberg(
                pending_rows,
                pywriter=pyiceberg_writer,
                batch_id=effective_batch_id,
            )
        if res is not None and res.committed:
            rows_written += int(res.rows_written)
        pending_rows.clear()

    for plan in plans:
        target = match_bundle_target(plan, freshness_key=freshness_key)
        bundle_bytes, record = raw_store.load_bytes(target)
        rows = parse_match_bundle_to_bronze_rows(
            bundle_bytes,
            raw_blob_key=record.blob_key,
            batch_id=effective_batch_id,
            bundle_content_hash=record.content_hash,
        )
        for row in rows:
            if row["http_status"] == 200:
                ok_200 += 1
            else:
                not_found_404 += 1
        pending_rows.extend(rows)
        matches_replayed += 1
        if matches_replayed % flush_matches == 0:
            _flush()

    _flush()

    return CollectionSummary(
        batch_id=effective_batch_id,
        matches_planned=len(plans),
        matches_skipped_done=0,
        matches_completed=matches_replayed,
        matches_failed=0,
        rows_written=rows_written,
        requests=0,
        ok_200=ok_200,
        not_found_404=not_found_404,
        provider_bytes=0,
        http_429=0,
        http_403=0,
        source_request_count=0,
        halted_reason=None,
    )


__all__ = [
    "CollectionSummary",
    "DEFAULT_HEATMAP_DAG_ID",
    "DEFAULT_HEATMAP_RATE_LIMIT_PER_MINUTE",
    "DEFAULT_LEASE_MAX_BYTES",
    "DEFAULT_LEASE_TTL_SECONDS",
    "HeatmapBudgetError",
    "HeatmapCheckpoint",
    "HeatmapCircuitOpenError",
    "HeatmapFetchError",
    "HeatmapRateLimiter",
    "HeatmapTransportError",
    "MAX_HEATMAP_RATE_LIMIT_PER_MINUTE",
    "SAFARI_HEATMAP_HEADERS",
    "SafariLeaseHeatmapTransport",
    "replay_match_bundles_to_bronze",
    "run_heatmap_collection",
    "write_heatmap_rows_pyiceberg",
]
