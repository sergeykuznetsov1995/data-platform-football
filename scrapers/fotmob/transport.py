"""Measured, cache-aware HTTP transport for FotMob JSON endpoints."""

from __future__ import annotations

import hashlib
import json
import math
import random
import threading
import time
import zlib
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from enum import Enum
from typing import Any, Callable, Mapping, Optional, Sequence, Union
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit

import requests
from urllib3.exceptions import HTTPError as Urllib3HTTPError

from scrapers.base.safe_raw import DEFAULT_MAX_GZIP_BYTES, safe_gzip_decompress
from scrapers.fotmob.raw_store import (
    FotMobRawStore,
    RawJsonRecord,
    RawStoreError,
    RawTargetNotFound,
)
from scrapers.fotmob.request_signature import (
    MAS_BUNDLE_ORIGIN,
    MAS_HEADER,
    MAS_HOMEPAGE_URL,
    MAS_REJECTED_HEADER,
    MasParams,
    MasRequestSigner,
    MasSignature,
    MasSourceError,
    app_chunk_path,
    mas_applies,
    params_from_bundle,
    relative_request_url,
)
from scrapers.fotmob.turnstile_pass import (
    TurnstilePass,
    TurnstilePassProvider,
    is_turnstile_rejection,
)


FOTMOB_API_BASE = "https://www.fotmob.com/api/data"
FOTMOB_ALLOWED_HOSTS = frozenset({"www.fotmob.com", "data.fotmob.com"})
RETRYABLE_HTTP_STATUSES = frozenset({408, 425, 429})
BAN_TARGET_THRESHOLD = 3
BAN_PAUSE_SECONDS = 15 * 60
MAX_DECOMPRESSED_WIRE_BYTES = DEFAULT_MAX_GZIP_BYTES
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)
_UNSET = object()

ParamValue = Union[str, int, float, bool, None, Sequence[object]]
Params = Union[Mapping[str, ParamValue], Sequence[tuple[str, ParamValue]]]


class FetchOutcome(str, Enum):
    SUCCESS = "success"
    NOT_MODIFIED = "not_modified"
    STALE_REPLAY = "stale_replay"
    NOT_AVAILABLE = "not_available"
    RETRYABLE_FAILURE = "retryable_failure"
    TERMINAL_FAILURE = "terminal_failure"


@dataclass(frozen=True)
class CanonicalTarget:
    canonical_url: str
    target_key: str


@dataclass(frozen=True)
class FetchResult:
    """One logical fetch, including all network and replay accounting."""

    outcome: FetchOutcome
    target_key: str
    url: str
    http_status: Optional[int]
    json_data: Any
    body: Optional[bytes]
    attempts: int
    retries: int
    cache_hit: bool
    stale: bool
    terminal: bool
    etag: Optional[str]
    last_modified: Optional[str]
    raw_uri: Optional[str]
    content_hash: Optional[str]
    fetched_at: Optional[str]
    encoded_bytes: int
    decoded_bytes: int
    direct_bytes: int
    proxy_bytes: int
    error: Optional[str] = None
    retry_after: Optional[timedelta] = None
    source_observed_at: Optional[str] = None
    validated_at: Optional[str] = None
    stop_reason: Optional[str] = None
    blocked_until: Optional[datetime] = None

    @property
    def status(self) -> str:
        """JSON-friendly alias used by ingest manifests."""
        return self.outcome.value

    @property
    def ok(self) -> bool:
        return self.outcome in {
            FetchOutcome.SUCCESS,
            FetchOutcome.NOT_MODIFIED,
            FetchOutcome.STALE_REPLAY,
        }

    @property
    def data(self) -> Any:
        """Compatibility alias for callers expecting a short payload name."""
        return self.json_data


@dataclass(frozen=True)
class TransportStats:
    logical_targets: int = 0
    attempts: int = 0
    retries: int = 0
    status_counts: Mapping[str, int] = field(default_factory=dict)
    outcome_counts: Mapping[str, int] = field(default_factory=dict)
    encoded_bytes: int = 0
    decoded_bytes: int = 0
    direct_bytes: int = 0
    proxy_bytes: int = 0
    cache_hits: int = 0
    stale_replays: int = 0
    not_modified: int = 0
    mas_signed: int = 0
    mas_rejections: Mapping[str, int] = field(default_factory=dict)
    mas_discovery_failures: int = 0
    mas_last_error: Optional[str] = None
    turnstile_rejections: int = 0
    turnstile_refreshes: int = 0
    turnstile_refresh_failures: int = 0
    turnstile_last_error: Optional[str] = None


def _iter_params(params: Optional[Params]) -> list[tuple[str, str]]:
    if params is None:
        return []
    source = params.items() if isinstance(params, Mapping) else params
    flattened: list[tuple[str, str]] = []
    for raw_key, raw_value in source:
        key = str(raw_key)
        if raw_value is None:
            # Match requests' treatment of ``params={"x": None}``.
            continue
        if isinstance(raw_value, Sequence) and not isinstance(
            raw_value,
            (str, bytes, bytearray),
        ):
            for item in raw_value:
                if item is not None:
                    flattened.append((key, str(item)))
        else:
            flattened.append((key, str(raw_value)))
    return flattened


def canonicalize_target(
    url_or_endpoint: str,
    params: Optional[Params] = None,
    *,
    api_base: str = FOTMOB_API_BASE,
) -> CanonicalTarget:
    """Validate and canonicalize one allowlisted FotMob JSON target.

    Short names (``"leagues"``) are resolved under ``/api/data``.  Query
    pairs from both the URL and ``params`` are sorted, preserving repeated
    keys, so equivalent calls share one raw manifest and validator set.
    """
    candidate = str(url_or_endpoint).strip()
    if not candidate:
        raise ValueError("FotMob endpoint must not be empty")
    if "://" not in candidate:
        if candidate.startswith("/"):
            candidate = urljoin("https://www.fotmob.com", candidate)
        else:
            candidate = f"{api_base.rstrip('/')}/{candidate.lstrip('/')}"

    parsed = urlsplit(candidate)
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError(f"Invalid FotMob URL: {url_or_endpoint!r}") from exc
    hostname = (parsed.hostname or "").lower()
    if (
        parsed.scheme.lower() != "https"
        or hostname not in FOTMOB_ALLOWED_HOSTS
        or parsed.username is not None
        or parsed.password is not None
        or port not in {None, 443}
    ):
        raise ValueError(f"URL is outside the FotMob HTTPS allowlist: {candidate!r}")

    path = parsed.path or "/"
    query_pairs = parse_qsl(parsed.query, keep_blank_values=True)
    query_pairs.extend(_iter_params(params))
    query_pairs.sort(key=lambda pair: (pair[0], pair[1]))
    query = urlencode(query_pairs, doseq=False)
    canonical_url = urlunsplit(("https", hostname, path, query, ""))
    target_key = hashlib.sha256(canonical_url.encode("utf-8")).hexdigest()
    return CanonicalTarget(canonical_url=canonical_url, target_key=target_key)


def _safe_zlib_decompress(
    data: bytes,
    *,
    max_bytes: Optional[int] = None,
    wbits: int = zlib.MAX_WBITS,
) -> bytes:
    limit = MAX_DECOMPRESSED_WIRE_BYTES if max_bytes is None else max_bytes
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise ValueError(f"max_bytes must be a positive integer, got {limit!r}")
    decompressor = zlib.decompressobj(wbits)
    out = decompressor.decompress(data, limit + 1)
    if decompressor.unconsumed_tail or len(out) > limit:
        raise ValueError(
            f"Decompressed deflate payload exceeds limit of {limit} bytes"
        )
    tail = decompressor.flush(limit - len(out) + 1)
    if len(out) + len(tail) > limit:
        raise ValueError(
            f"Decompressed deflate payload exceeds limit of {limit} bytes"
        )
    if not decompressor.eof:
        raise zlib.error("Incomplete or truncated deflate stream")
    return out + tail


def _decode_wire_body(encoded: bytes, content_encoding: Optional[str]) -> bytes:
    body = encoded
    encodings = [
        item.strip().lower()
        for item in (content_encoding or "").split(",")
        if item.strip()
    ]
    for encoding in reversed(encodings):
        if encoding in {"identity", ""}:
            continue
        if encoding in {"gzip", "x-gzip"}:
            body = safe_gzip_decompress(
                body, max_bytes=MAX_DECOMPRESSED_WIRE_BYTES
            )
            continue
        if encoding == "deflate":
            try:
                body = _safe_zlib_decompress(
                    body, max_bytes=MAX_DECOMPRESSED_WIRE_BYTES
                )
            except zlib.error:
                body = _safe_zlib_decompress(
                    body,
                    max_bytes=MAX_DECOMPRESSED_WIRE_BYTES,
                    wbits=-zlib.MAX_WBITS,
                )
            continue
        raise ValueError(f"Unsupported Content-Encoding: {encoding}")
    return body


def _read_encoded_response(response: requests.Response) -> bytes:
    raw = getattr(response, "raw", None)
    if raw is not None:
        try:
            return raw.read(decode_content=False)
        except TypeError:
            return raw.read()
    # Mainly useful for small fake responses in downstream unit tests.  Real
    # requests always exposes ``raw`` when called with ``stream=True``.
    return response.content


def _parse_retry_after(value: Optional[str], now: datetime) -> Optional[float]:
    if not value:
        return None
    candidate = value.strip()
    try:
        seconds = float(candidate)
        return max(0.0, seconds) if math.isfinite(seconds) else None
    except ValueError:
        pass
    try:
        parsed = parsedate_to_datetime(candidate)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return max(0.0, (parsed - now).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return None


class FotMobTransport:
    """Direct-only HTTP transport with validation, retries and raw replay."""

    def __init__(
        self,
        raw_store: Optional[FotMobRawStore] = None,
        *,
        session: Optional[requests.Session] = None,
        max_attempts: int = 4,
        timeout: Union[float, tuple[float, float]] = 30.0,
        max_stale_seconds: Optional[float] = None,
        rate_limiter: Optional[object] = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        jitter_fn: Callable[[float, float], float] = random.uniform,
        backoff_base: float = 1.0,
        jitter_seconds: float = 0.25,
        max_retry_delay: float = 60.0,
        request_signer: Optional[MasRequestSigner] = None,
        turnstile_provider: Optional[TurnstilePassProvider] = None,
    ) -> None:
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if max_stale_seconds is not None and max_stale_seconds < 0:
            raise ValueError("max_stale_seconds must be non-negative")
        self.raw_store = raw_store
        self._owns_session = session is None
        self._session_pool_lock = threading.Lock()
        self._pool_generation = 0
        self._idle_sessions: list[requests.Session] = []
        self._owned_sessions: list[requests.Session] = []
        if self._owns_session:
            self._primary_session = self._build_owned_session()
            with self._session_pool_lock:
                self._idle_sessions.append(self._primary_session)
            self.session = self._primary_session
        else:
            assert session is not None
            self._primary_session = self._configure_session(session)
            self.session = self._primary_session
        self.max_attempts = max_attempts
        self.timeout = timeout
        self.max_stale_seconds = max_stale_seconds
        self.rate_limiter = rate_limiter
        self.sleep_fn = sleep_fn
        self._default_sleep = sleep_fn is time.sleep
        self.jitter_fn = jitter_fn
        self.backoff_base = max(0.0, backoff_base)
        self.jitter_seconds = max(0.0, jitter_seconds)
        self.max_retry_delay = max(0.0, max_retry_delay)
        self._guard_lock = threading.Lock()
        self._forbidden_targets: set[str] = set()
        self.blocked_until: Optional[datetime] = None
        self.stop_reason: Optional[str] = None
        self._pause_pending = False
        self._pause_seq = 0
        self._stats_lock = threading.Lock()
        self._thread_attempts = threading.local()
        self._cancelled = threading.Event()
        self.request_signer = request_signer
        self.turnstile_provider = turnstile_provider
        self._stats: dict[str, Any] = {}
        self.reset_stats()

    @staticmethod
    def _configure_session(session: requests.Session) -> requests.Session:
        # ``trust_env=False`` is the important direct-only invariant: requests
        # must never inherit HTTP(S)_PROXY, ALL_PROXY or .netrc credentials.
        session.trust_env = False
        session.proxies.clear()
        # Query parameters merged by the session would change the request line
        # after it was signed.
        session_params = getattr(session, "params", None)
        if isinstance(session_params, dict):
            session_params.clear()
        session.headers.update(
            {
                "User-Agent": DEFAULT_USER_AGENT,
                "Accept": "application/json, text/plain, */*",
                "Accept-Language": "en-US,en;q=0.9",
                # Restrict encodings to formats decoded and measured below.
                "Accept-Encoding": "gzip, deflate",
                "Referer": "https://www.fotmob.com/",
                "Origin": "https://www.fotmob.com",
            }
        )
        return session

    def _build_owned_session(self) -> requests.Session:
        new_session = requests.Session()
        self._configure_session(new_session)
        with self._session_pool_lock:
            self._owned_sessions.append(new_session)
        return new_session

    def _acquire_session(self) -> tuple[requests.Session, Optional[int]]:
        if not self._owns_session:
            return self.session, None
        primary = getattr(self, "_primary_session", None)
        if primary is not None and getattr(self, "session", primary) is not primary:
            return self.session, None
        with self._session_pool_lock:
            gen = self._pool_generation
            if self._idle_sessions:
                return self._idle_sessions.pop(), gen
        created = self._build_owned_session()
        with self._session_pool_lock:
            if gen != self._pool_generation:
                if created in self._owned_sessions:
                    self._owned_sessions.remove(created)
                closer = getattr(created, "close", None)
                if callable(closer):
                    try:
                        closer()
                    except Exception:
                        pass
                raise RuntimeError("FotMob transport closed during session checkout")
        return created, gen

    def _release_session(
        self, session: Optional[requests.Session], gen: Optional[int]
    ) -> None:
        if session is None or gen is None:
            return
        with self._session_pool_lock:
            if gen == self._pool_generation:
                self._idle_sessions.append(session)
                return
        closer = getattr(session, "close", None)
        if callable(closer):
            try:
                closer()
            except Exception:
                pass

    def close(self) -> None:
        """Close all owned pooled HTTP sessions."""
        with self._session_pool_lock:
            self._pool_generation += 1
            self._idle_sessions.clear()
            sessions = list(self._owned_sessions)
            self._owned_sessions.clear()
        for owned in sessions:
            closer = getattr(owned, "close", None)
            if callable(closer):
                try:
                    closer()
                except Exception:
                    pass

    def __enter__(self) -> "FotMobTransport":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        self.close()
        return False

    def enable_request_signature(self) -> None:
        """Attach the ``x-mas`` web client signature (#2514) to ``/api/*`` requests."""
        self.request_signer = MasRequestSigner(load_params=self._discover_mas_params)

    def enable_turnstile_pass(
        self, provider: Optional[TurnstilePassProvider] = None
    ) -> None:
        """Send the browser-issued Turnstile pass (#2689) with JSON requests."""
        self.turnstile_provider = (
            provider if provider is not None else TurnstilePassProvider.from_env()
        )

    def cancel(self) -> None:
        """Interrupt retry/rate-limit waits and close pooled connections."""

        self._cancelled.set()
        if self._owns_session:
            self.close()
        else:
            close = getattr(self.session, "close", None)
            if close is not None:
                close()

    def _raise_if_cancelled(self) -> None:
        if self._cancelled.is_set():
            raise RuntimeError("FotMob transport cancelled")

    def _sleep_interruptibly(self, delay: float) -> None:
        delay = max(0.0, float(delay))
        if self._default_sleep:
            if self._cancelled.wait(delay):
                self._raise_if_cancelled()
            return
        self.sleep_fn(delay)
        self._raise_if_cancelled()

    def _acquire_rate_limit(self) -> bool:
        if self.rate_limiter is None:
            return True
        acquire = self.rate_limiter.acquire
        while True:
            self._raise_if_cancelled()
            if self._pause_state() is not None:
                return False
            try:
                acquired = acquire(timeout=0.25)
            except TypeError:
                # Compatibility for small injected limiters. Production's
                # limiter supports bounded waits and remains cancellable.
                acquired = acquire()
            if acquired is not False:
                return True

    def _shared_guard(self):
        return getattr(self.rate_limiter, "shared", None)

    def flush_pending_pause(self) -> None:
        """Publish an unconfirmed pause even when no further fetch is planned."""
        with self._guard_lock:
            if not self._pause_pending:
                return
            seq = self._pause_seq
            until_to_publish = self.blocked_until
            reason_to_publish = self.stop_reason
            shared = self._shared_guard()
        if shared is not None:
            shared.pause(until_to_publish, reason_to_publish)
        with self._guard_lock:
            if self._pause_seq == seq:
                self._pause_pending = False

    def _pause(self, seconds: float, reason: str) -> None:
        until = datetime.now(timezone.utc) + timedelta(seconds=seconds)
        with self._guard_lock:
            if self.blocked_until is None or until > self.blocked_until:
                self.blocked_until = until
            if self.stop_reason != "ban":
                self.stop_reason = reason
            self._pause_seq += 1
            seq = self._pause_seq
            until_to_publish = self.blocked_until
            reason_to_publish = self.stop_reason
            shared = self._shared_guard()
            if shared is not None:
                self._pause_pending = True
        if shared is not None:
            shared.pause(until_to_publish, reason_to_publish)
            with self._guard_lock:
                if self._pause_seq == seq:
                    self._pause_pending = False

    def _pause_state(self):
        shared = self._shared_guard()
        if shared is not None:
            self.flush_pending_pause()
            state = shared.pause_state()
            if state is not None:
                with self._guard_lock:
                    until, reason = state
                    if self.blocked_until is None or until > self.blocked_until:
                        self.blocked_until = until
                    if self.stop_reason != "ban":
                        self.stop_reason = reason
        with self._guard_lock:
            if self.blocked_until and (
                self.stop_reason == "ban"
                or self.blocked_until > datetime.now(timezone.utc)
            ):
                return self.blocked_until, self.stop_reason
        return None

    def _observe_response(self, target, response) -> None:
        with self._guard_lock:
            if int(response.status_code) == 403:
                self._forbidden_targets.add(target.target_key)
                banned = len(self._forbidden_targets) >= BAN_TARGET_THRESHOLD
            else:
                self._forbidden_targets.clear()
                banned = False
        if banned:
            self._pause(BAN_PAUSE_SECONDS, "ban")
        seconds = _parse_retry_after(
            response.headers.get("Retry-After"), datetime.now(timezone.utc)
        )
        if seconds is not None and seconds > 0:
            self._pause(seconds, "retry_after")

    def _can_retry_response(self, response, attempts: int, limit: int) -> bool:
        seconds = _parse_retry_after(
            response.headers.get("Retry-After"), datetime.now(timezone.utc)
        )
        return attempts < limit and (seconds or 0) <= self.max_retry_delay

    def _paused_result(self, target, attempts, network_bytes):
        state = self._pause_state()
        if state is None:
            return None
        until, reason = state
        result = self._result(
            outcome=FetchOutcome.RETRYABLE_FAILURE,
            target=target, http_status=None, body=None, json_data=None,
            attempts=attempts, network_bytes=network_bytes,
            error=f"FotMob source paused: {reason}",
            retry_after=max(timedelta(0), until - datetime.now(timezone.utc)),
        )
        return self._finish(replace(result, stop_reason=reason, blocked_until=until))

    def reset_stats(self) -> None:
        with self._stats_lock:
            self._stats = {
                "logical_targets": 0,
                "attempts": 0,
                "retries": 0,
                "status_counts": {},
                "outcome_counts": {},
                "encoded_bytes": 0,
                "decoded_bytes": 0,
                "direct_bytes": 0,
                "proxy_bytes": 0,
                "cache_hits": 0,
                "stale_replays": 0,
                "not_modified": 0,
                "mas_signed": 0,
                "mas_rejections": {},
                "turnstile_rejections": 0,
                "turnstile_refreshes": 0,
                "turnstile_refresh_failures": 0,
            }

    def snapshot_stats(self) -> TransportStats:
        with self._stats_lock:
            values = dict(self._stats)
            values["status_counts"] = dict(self._stats["status_counts"])
            values["outcome_counts"] = dict(self._stats["outcome_counts"])
            values["mas_rejections"] = dict(self._stats["mas_rejections"])
        if self.request_signer is not None:
            (
                values["mas_discovery_failures"],
                values["mas_last_error"],
            ) = self.request_signer.diagnostics()
        if self.turnstile_provider is not None:
            values["turnstile_last_error"] = self.turnstile_provider.diagnostics()[1]
        return TransportStats(**values)

    def thread_attempt_stats(self, *, reset: bool = False) -> dict[str, int]:
        """Completed HTTP attempts on this worker, also available after an exception."""
        if reset:
            self._thread_attempts.attempts = 0
            self._thread_attempts.direct_bytes = 0
        return {
            "attempts": getattr(self._thread_attempts, "attempts", 0),
            "direct_bytes": getattr(self._thread_attempts, "direct_bytes", 0),
            "proxy_bytes": 0,
        }

    def _start_target(self) -> None:
        self.thread_attempt_stats(reset=True)
        with self._stats_lock:
            self._stats["logical_targets"] += 1

    def _record_attempt(self, status: Union[int, str], encoded_bytes: int) -> None:
        self._thread_attempts.attempts = getattr(self._thread_attempts, "attempts", 0) + 1
        self._thread_attempts.direct_bytes = getattr(self._thread_attempts, "direct_bytes", 0) + encoded_bytes
        status_key = str(status)
        with self._stats_lock:
            self._stats["attempts"] += 1
            counts = self._stats["status_counts"]
            counts[status_key] = counts.get(status_key, 0) + 1
            self._stats["encoded_bytes"] += encoded_bytes
            self._stats["direct_bytes"] += encoded_bytes

    def _record_response_bytes(self, encoded_bytes: int) -> None:
        self._thread_attempts.direct_bytes = getattr(self._thread_attempts, "direct_bytes", 0) + encoded_bytes
        with self._stats_lock:
            self._stats["encoded_bytes"] += encoded_bytes
            self._stats["direct_bytes"] += encoded_bytes

    def _finish(self, result: FetchResult) -> FetchResult:
        with self._guard_lock:
            if self.blocked_until and self.blocked_until > datetime.now(timezone.utc):
                result = replace(
                    result, stop_reason=self.stop_reason,
                    blocked_until=self.blocked_until,
                )
        with self._stats_lock:
            self._stats["retries"] += result.retries
            counts = self._stats["outcome_counts"]
            counts[result.status] = counts.get(result.status, 0) + 1
            self._stats["decoded_bytes"] += result.decoded_bytes
            self._stats["proxy_bytes"] += result.proxy_bytes
            if result.cache_hit:
                self._stats["cache_hits"] += 1
            if result.stale:
                self._stats["stale_replays"] += 1
            if result.outcome == FetchOutcome.NOT_MODIFIED:
                self._stats["not_modified"] += 1
        return result

    def _discover_mas_params(self) -> MasParams:
        """Read the signing constants from the two live web client documents."""
        # ``fetch_document`` resets this thread's per-target counters; the
        # caller's exception-path accounting must keep the attempts it made
        # for its own target.
        attempts = getattr(self._thread_attempts, "attempts", 0)
        direct_bytes = getattr(self._thread_attempts, "direct_bytes", 0)
        try:
            html = self._mas_document(MAS_HOMEPAGE_URL)
            chunk = self._mas_document(
                urljoin(MAS_BUNDLE_ORIGIN, app_chunk_path(html))
            )
            return params_from_bundle(chunk)
        finally:
            self._thread_attempts.attempts = attempts
            self._thread_attempts.direct_bytes = direct_bytes

    def _mas_document(self, url: str) -> str:
        document = self.fetch_document(url)
        if not document.ok or document.body is None:
            raise MasSourceError(
                f"{urlsplit(url).path}: HTTP {document.http_status}: {document.error}"
            )
        try:
            return document.body.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise MasSourceError(f"{urlsplit(url).path}: not UTF-8: {exc}") from exc

    def _sign_request(
        self,
        signer: MasRequestSigner,
        target: CanonicalTarget,
        headers: Mapping[str, str],
        params: MasParams,
    ) -> tuple[dict[str, str], MasSignature]:
        """Per-request headers for constants obtained from ``signer.prepare()``;
        signing itself performs no I/O."""
        request_headers = dict(headers)
        signed = signer.sign(relative_request_url(target.canonical_url), params)
        with self._stats_lock:
            self._stats["mas_signed"] += 1
        request_headers[MAS_HEADER] = signed.header
        return request_headers, signed

    def _mas_rejection(self, response) -> Optional[str]:
        """Reason of an ``x-mas`` rejection of a signed-target request."""
        if int(response.status_code) != 401:
            return None
        reason = response.headers.get(MAS_REJECTED_HEADER)
        if reason is None:
            return None
        with self._stats_lock:
            rejections = self._stats["mas_rejections"]
            rejections[reason] = rejections.get(reason, 0) + 1
        return reason

    def _turnstile_rejected(self, response, encoded: bytes) -> bool:
        """Count and recognise the edge's answer to a missing or refused pass."""
        if self.turnstile_provider is None:
            return False
        try:
            body = _decode_wire_body(encoded, response.headers.get("Content-Encoding"))
        except (OSError, EOFError, zlib.error, ValueError):
            return False
        if not is_turnstile_rejection(body):
            return False
        with self._stats_lock:
            self._stats["turnstile_rejections"] += 1
        return True

    def _replace_turnstile_pass(self, stale: Optional[TurnstilePass], *, retry: bool) -> bool:
        """Whether a pass other than ``stale`` is ready for the corrected attempt."""
        if not retry:
            return False
        outcome = self.turnstile_provider.refresh(
            stale, cancel_check=lambda: self._cancelled.is_set()
        )
        with self._stats_lock:
            if outcome.attempted and outcome.issued is not None:
                self._stats["turnstile_refreshes"] += 1
            if outcome.issued is None and not outcome.cancelled:
                self._stats["turnstile_refresh_failures"] += 1
        return outcome.issued is not None

    @staticmethod
    def _json(body: bytes) -> Any:
        # json.loads(bytes) handles UTF-8/16/32 and BOM detection itself.
        return json.loads(body)

    def _load_cache(
        self,
        target: CanonicalTarget,
    ) -> tuple[Optional[bytes], Any, Optional[RawJsonRecord], Optional[str]]:
        if self.raw_store is None:
            return None, None, None, None
        try:
            body, record = self.raw_store.load(target)
            # Validate JSON once before using validators or replaying on 304.
            parsed = self._json(body)
            return body, parsed, record, None
        except RawTargetNotFound:
            return None, None, None, None
        except (RawStoreError, OSError, ValueError, json.JSONDecodeError) as exc:
            return None, None, None, f"raw cache unavailable: {type(exc).__name__}: {exc}"

    def _stale_is_eligible(self, record: Optional[RawJsonRecord]) -> bool:
        if record is None:
            return False
        if self.max_stale_seconds is None:
            return True
        try:
            validated = datetime.fromisoformat(record.validated_at)
            if validated.tzinfo is None:
                validated = validated.replace(tzinfo=timezone.utc)
            age = (datetime.now(timezone.utc) - validated).total_seconds()
            return age <= self.max_stale_seconds
        except (TypeError, ValueError):
            return False

    @staticmethod
    def _cache_fields(record: Optional[RawJsonRecord]) -> dict[str, Optional[str]]:
        if record is None:
            return {
                "etag": None,
                "last_modified": None,
                "raw_uri": None,
                "content_hash": None,
                "fetched_at": None,
            }
        return {
            "etag": record.etag,
            "last_modified": record.last_modified,
            "raw_uri": record.raw_uri,
            "content_hash": record.content_hash,
            "fetched_at": record.fetched_at,
        }

    def _result(
        self,
        *,
        outcome: FetchOutcome,
        target: CanonicalTarget,
        http_status: Optional[int],
        body: Optional[bytes],
        json_data: Any,
        attempts: int,
        network_bytes: int,
        cache_hit: bool = False,
        stale: bool = False,
        terminal: bool = False,
        record: Optional[RawJsonRecord] = None,
        error: Optional[str] = None,
        expects_json: bool = True,
        retry_after: Optional[timedelta] = None,
        source_observed_at: Optional[str] = None,
    ) -> FetchResult:
        # FotMob answers HTTP 200 with a literal JSON ``null`` body for dead
        # catalog entries (placeholder/promo competitions).  A null payload
        # carries no data for any parser, so every data-bearing outcome —
        # fresh 200, 304 replay or stale replay — degrades to NOT_AVAILABLE
        # instead of crashing a downstream parser into false schema drift.
        # A stale replay retains its provenance: it is not a new authoritative
        # source observation even though its cached payload is still null.
        if (
            expects_json
            and json_data is None
            and outcome
            in {
                FetchOutcome.SUCCESS,
                FetchOutcome.NOT_MODIFIED,
                FetchOutcome.STALE_REPLAY,
            }
        ):
            stale_null_replay = stale
            outcome = FetchOutcome.NOT_AVAILABLE
            body = None
            if stale_null_replay:
                terminal = False
            else:
                cache_hit = False
                stale = False
                terminal = True
            error = error or "FotMob returned a null JSON body"
        fields = self._cache_fields(record)
        observed_at = (
            source_observed_at or (record.validated_at if record is not None else datetime.now(timezone.utc).isoformat())
            if not stale and outcome in {
                FetchOutcome.SUCCESS, FetchOutcome.NOT_MODIFIED, FetchOutcome.NOT_AVAILABLE,
            } else None
        )
        return FetchResult(
            outcome=outcome,
            target_key=target.target_key,
            url=target.canonical_url,
            http_status=http_status,
            json_data=json_data,
            body=body,
            attempts=attempts,
            retries=max(0, attempts - 1),
            cache_hit=cache_hit,
            stale=stale,
            terminal=terminal,
            encoded_bytes=network_bytes,
            decoded_bytes=len(body) if body is not None else 0,
            direct_bytes=network_bytes,
            proxy_bytes=0,
            error=error,
            retry_after=retry_after,
            validated_at=observed_at or (record.validated_at if record is not None else None),
            source_observed_at=observed_at,
            **fields,
        )

    def _stale_or_failure(
        self,
        *,
        target: CanonicalTarget,
        http_status: Optional[int],
        attempts: int,
        network_bytes: int,
        cached_body: Optional[bytes],
        cached_record: Optional[RawJsonRecord],
        allow_stale_on_error: bool,
        error: str,
        cached_json: Any = _UNSET,
        retry_after: Optional[timedelta] = None,
    ) -> FetchResult:
        if (
            allow_stale_on_error
            and cached_body is not None
            and self._stale_is_eligible(cached_record)
        ):
            return self._finish(
                self._result(
                    outcome=FetchOutcome.STALE_REPLAY,
                    target=target,
                    http_status=http_status,
                    body=cached_body,
                    json_data=(
                        self._json(cached_body)
                        if cached_json is _UNSET
                        else cached_json
                    ),
                    attempts=attempts,
                    network_bytes=network_bytes,
                    cache_hit=True,
                    stale=True,
                    record=cached_record,
                    error=error,
                    retry_after=retry_after,
                )
            )
        return self._finish(
            self._result(
                outcome=FetchOutcome.RETRYABLE_FAILURE,
                target=target,
                http_status=http_status,
                body=None,
                json_data=None,
                attempts=attempts,
                network_bytes=network_bytes,
                record=cached_record,
                error=error,
                retry_after=retry_after,
            )
        )

    def _stale_or_terminal(
        self,
        *,
        target: CanonicalTarget,
        http_status: Optional[int],
        attempts: int,
        network_bytes: int,
        cached_body: Optional[bytes],
        cached_record: Optional[RawJsonRecord],
        allow_stale_on_error: bool,
        error: str,
        cached_json: Any = _UNSET,
    ) -> FetchResult:
        """Replay last-good data for an invalid fresh payload/commit failure."""
        if (
            allow_stale_on_error
            and cached_body is not None
            and self._stale_is_eligible(cached_record)
        ):
            return self._finish(
                self._result(
                    outcome=FetchOutcome.STALE_REPLAY,
                    target=target,
                    http_status=http_status,
                    body=cached_body,
                    json_data=(
                        self._json(cached_body)
                        if cached_json is _UNSET
                        else cached_json
                    ),
                    attempts=attempts,
                    network_bytes=network_bytes,
                    cache_hit=True,
                    stale=True,
                    record=cached_record,
                    error=error,
                )
            )
        return self._finish(
            self._result(
                outcome=FetchOutcome.TERMINAL_FAILURE,
                target=target,
                http_status=http_status,
                body=None,
                json_data=None,
                attempts=attempts,
                network_bytes=network_bytes,
                terminal=True,
                record=cached_record,
                error=error,
            )
        )

    def _retry_delay(self, attempt: int, retry_after: Optional[str]) -> float:
        specified = _parse_retry_after(retry_after, datetime.now(timezone.utc))
        if specified is None:
            specified = self.backoff_base * (2 ** max(0, attempt - 1))
        jitter = self.jitter_fn(0.0, self.jitter_seconds)
        return min(self.max_retry_delay, max(0.0, specified + jitter))

    @staticmethod
    def _retry_after_duration(value: Optional[str]) -> Optional[timedelta]:
        seconds = _parse_retry_after(value, datetime.now(timezone.utc))
        return None if seconds is None else timedelta(seconds=seconds)

    def replay_json(
        self,
        url_or_endpoint: str,
        params: Optional[Params] = None,
    ) -> FetchResult:
        """Read and validate a target without making a network request."""
        self._raise_if_cancelled()
        target = canonicalize_target(url_or_endpoint, params)
        self._start_target()
        body, parsed_json, record, cache_error = self._load_cache(target)
        if body is None or record is None:
            return self._finish(
                self._result(
                    outcome=FetchOutcome.TERMINAL_FAILURE,
                    target=target,
                    http_status=None,
                    body=None,
                    json_data=None,
                    attempts=0,
                    network_bytes=0,
                    terminal=True,
                    error=cache_error or "raw target not found",
                )
            )
        return self._finish(
            self._result(
                outcome=FetchOutcome.SUCCESS,
                target=target,
                http_status=None,
                body=body,
                json_data=parsed_json,
                attempts=0,
                network_bytes=0,
                cache_hit=True,
                record=record,
            )
        )

    def replay_target_key(
        self, target_key: str, *, observation: Optional[Mapping[str, Any]] = None,
    ) -> FetchResult:
        """Replay the exact raw target recorded by an ingest manifest.

        This is primarily for Next.js player payloads: their canonical URL
        contains a rotating build id, while the durable manifest already
        records the precise raw target used by the original fetch.  Replaying
        by key avoids guessing a single build id for a multi-day backfill.
        """

        normalized = str(target_key).strip().casefold()
        if len(normalized) != 64 or any(
            character not in "0123456789abcdef" for character in normalized
        ):
            raise ValueError("raw replay target_key must be lowercase SHA-256")
        self._raise_if_cancelled()
        self._start_target()
        placeholder = CanonicalTarget(
            canonical_url=("https://www.fotmob.com/_raw/sha256/" + normalized),
            target_key=normalized,
        )
        if self.raw_store is None:
            return self._finish(
                self._result(
                    outcome=FetchOutcome.TERMINAL_FAILURE,
                    target=placeholder,
                    http_status=None,
                    body=None,
                    json_data=None,
                    attempts=0,
                    network_bytes=0,
                    terminal=True,
                    error="raw store is unavailable for target-key replay",
                )
            )
        try:
            body, record = (
                self.raw_store.load_observation(observation)
                if observation is not None else self.raw_store.load_target_key(normalized)
            )
            if record.target_key != normalized:
                raise ValueError("selected observation target key differs")
            target = canonicalize_target(record.canonical_url)
            if target.target_key != normalized:
                raise ValueError("raw target canonical URL digest differs")
            parsed = self._json(body)
        except (RawStoreError, OSError, ValueError, json.JSONDecodeError) as exc:
            return self._finish(
                self._result(
                    outcome=FetchOutcome.TERMINAL_FAILURE,
                    target=placeholder,
                    http_status=None,
                    body=None,
                    json_data=None,
                    attempts=0,
                    network_bytes=0,
                    terminal=True,
                    error=(
                        f"raw target-key replay failed: {type(exc).__name__}: {exc}"
                    ),
                )
            )
        return self._finish(
            self._result(
                outcome=FetchOutcome.SUCCESS,
                target=target,
                http_status=None,
                body=body,
                json_data=parsed,
                attempts=0,
                network_bytes=0,
                cache_hit=True,
                record=record,
                stale=bool(observation and observation.get("stale")),
            )
        )

    def alias_cached_json(
        self,
        source_url_or_endpoint: str,
        target_url_or_endpoint: str,
        *,
        source_params: Optional[Params] = None,
        target_params: Optional[Params] = None,
        observation: Optional[FetchResult] = None,
    ) -> Optional[RawJsonRecord]:
        """Alias one validated cached JSON target without network accounting.

        This is deliberately a transport primitive because it shares the same
        canonical URL rules as fetch/replay.  Returning ``None`` when no raw
        store is configured keeps unit and library use possible, while a
        configured store fails closed on a missing or corrupt source target.
        """

        if self.raw_store is None:
            return None
        source = canonicalize_target(source_url_or_endpoint, source_params)
        target = canonicalize_target(target_url_or_endpoint, target_params)
        selected = None if observation is None else {
            "target_key": observation.target_key, "content_hash": observation.content_hash,
            "raw_uri": observation.raw_uri, "fetched_at": observation.fetched_at,
            "validated_at": observation.validated_at or observation.source_observed_at,
        }
        return self.raw_store.alias(source, target, observation=selected)

    def fetch_document(self, url: str = "https://www.fotmob.com/") -> FetchResult:
        """Fetch a small allowlisted non-JSON discovery document.

        FotMob's rotating Next.js ``buildId`` is exposed in the homepage HTML.
        Resolving it once per player-snapshot batch avoids one HTML request per
        player while retaining the same direct-only, retry and byte-accounting
        invariants as JSON requests.  Documents are not put in the JSON raw
        store; only entity-bearing Next JSON payloads are content-addressed.
        """

        target = canonicalize_target(url)
        self._raise_if_cancelled()
        self._start_target()
        attempts = 0
        network_bytes = 0
        last_status: Optional[int] = None
        last_error: Optional[str] = None
        while attempts < self.max_attempts:
            paused = self._paused_result(target, attempts, network_bytes)
            if paused is not None:
                return paused
            if not self._acquire_rate_limit():
                continue
            paused = self._paused_result(target, attempts, network_bytes)
            if paused is not None:
                return paused
            self._raise_if_cancelled()
            attempts += 1
            response: Optional[requests.Response] = None
            checked_session: Optional[requests.Session] = None
            checked_gen: Optional[int] = None
            recorded = False
            try:
                checked_session, checked_gen = self._acquire_session()
                response = checked_session.get(
                    target.canonical_url,
                    headers={},
                    timeout=self.timeout,
                    stream=True,
                    allow_redirects=False,
                )
                canonicalize_target(
                    getattr(response, "url", None) or target.canonical_url
                )
                last_status = int(response.status_code)
                self._record_attempt(last_status, 0)
                recorded = True
                self._observe_response(target, response)
                encoded = _read_encoded_response(response)
                network_bytes += len(encoded)
                self._record_response_bytes(len(encoded))
                if last_status in {204, 404}:
                    return self._finish(
                        self._result(
                            outcome=FetchOutcome.NOT_AVAILABLE,
                            target=target,
                            http_status=last_status,
                            body=None,
                            json_data=None,
                            expects_json=False,
                            attempts=attempts,
                            network_bytes=network_bytes,
                            terminal=True,
                            error=f"FotMob returned {last_status}",
                        )
                    )
                retryable = (
                    last_status in RETRYABLE_HTTP_STATUSES or 500 <= last_status <= 599
                )
                if retryable:
                    last_error = f"FotMob returned retryable HTTP {last_status}"
                    if self._can_retry_response(response, attempts, self.max_attempts):
                        self._sleep_interruptibly(
                            self._retry_delay(
                                attempts, response.headers.get("Retry-After")
                            )
                        )
                        continue
                    return self._finish(
                        self._result(
                            outcome=FetchOutcome.RETRYABLE_FAILURE,
                            target=target,
                            http_status=last_status,
                            body=None,
                            json_data=None,
                            expects_json=False,
                            attempts=attempts,
                            network_bytes=network_bytes,
                            error=last_error,
                            retry_after=self._retry_after_duration(
                                response.headers.get("Retry-After")
                            ),
                        )
                    )
                if not 200 <= last_status <= 299:
                    return self._finish(
                        self._result(
                            outcome=FetchOutcome.TERMINAL_FAILURE,
                            target=target,
                            http_status=last_status,
                            body=None,
                            json_data=None,
                            expects_json=False,
                            attempts=attempts,
                            network_bytes=network_bytes,
                            terminal=True,
                            error=f"FotMob returned terminal HTTP {last_status}",
                        )
                    )
                try:
                    body = _decode_wire_body(
                        encoded, response.headers.get("Content-Encoding")
                    )
                except (OSError, EOFError, zlib.error, ValueError) as exc:
                    return self._finish(
                        self._result(
                            outcome=FetchOutcome.TERMINAL_FAILURE,
                            target=target,
                            http_status=last_status,
                            body=None,
                            json_data=None,
                            expects_json=False,
                            attempts=attempts,
                            network_bytes=network_bytes,
                            terminal=True,
                            error=(
                                f"document decode failed: {type(exc).__name__}: {exc}"
                            ),
                        )
                    )
                return self._finish(
                    self._result(
                        outcome=FetchOutcome.SUCCESS,
                        target=target,
                        http_status=last_status,
                        body=body,
                        json_data=None,
                        expects_json=False,
                        attempts=attempts,
                        network_bytes=network_bytes,
                    )
                )
            except (requests.RequestException, Urllib3HTTPError, OSError) as exc:
                if not recorded:
                    self._record_attempt("exception", 0)
                self._raise_if_cancelled()
                last_error = f"request failed: {type(exc).__name__}: {exc}"
                if attempts < self.max_attempts:
                    self._sleep_interruptibly(self._retry_delay(attempts, None))
                    continue
                return self._finish(
                    self._result(
                        outcome=FetchOutcome.RETRYABLE_FAILURE,
                        target=target,
                        http_status=last_status,
                        body=None,
                        json_data=None,
                        expects_json=False,
                        attempts=attempts,
                        network_bytes=network_bytes,
                        error=last_error,
                    )
                )
            finally:
                if response is not None:
                    response.close()
                self._release_session(checked_session, checked_gen)
        raise AssertionError("unreachable fetch_document state")  # pragma: no cover

    def fetch_json(
        self,
        url_or_endpoint: str,
        params: Optional[Params] = None,
        *,
        allow_stale_on_error: bool = True,
        max_attempts: Optional[int] = None,
        before_attempt: Optional[Callable[[], None]] = None,
    ) -> FetchResult:
        attempt_limit = self.max_attempts if max_attempts is None else min(self.max_attempts, max(1, max_attempts))
        self._raise_if_cancelled()
        target = canonicalize_target(url_or_endpoint, params)
        self._start_target()
        cached_body, cached_json, cached_record, cache_error = self._load_cache(target)
        headers: dict[str, str] = {}
        if cached_record is not None:
            if cached_record.etag:
                headers["If-None-Match"] = cached_record.etag
            if cached_record.last_modified:
                headers["If-Modified-Since"] = cached_record.last_modified

        attempts = 0
        network_bytes = 0
        last_status: Optional[int] = None
        last_error = cache_error
        signer = self.request_signer
        mas_applicable = signer is not None and mas_applies(target.canonical_url)
        mas_retry_available = mas_applicable
        turnstile_provider = self.turnstile_provider
        turnstile_retry_available = turnstile_provider is not None
        while attempts < attempt_limit:
            paused = self._paused_result(target, attempts, network_bytes)
            if paused is not None:
                return paused
            # Reading the client constants costs document requests, so it
            # happens before this target takes a rate-limit token; the request
            # itself is then signed without any I/O.
            mas_params = signer.prepare() if mas_applicable else None
            # The stored pass is read here for the same reason: the browser runs
            # only once the source has rejected it, and never while this target
            # holds the token.
            turnstile_pass = (
                turnstile_provider.current() if turnstile_provider is not None else None
            )
            if not self._acquire_rate_limit():
                continue
            paused = self._paused_result(target, attempts, network_bytes)
            if paused is not None:
                return paused
            self._raise_if_cancelled()
            if before_attempt is not None:
                before_attempt()
            attempts += 1
            response: Optional[requests.Response] = None
            checked_session: Optional[requests.Session] = None
            checked_gen: Optional[int] = None
            recorded = False
            mas_rejection: Optional[str] = None
            request_headers: Mapping[str, str] = headers
            mas_signed: Optional[MasSignature] = None
            try:
                if turnstile_pass is not None:
                    request_headers = {
                        **headers,
                        "Cookie": turnstile_pass.cookie_header,
                    }
                if mas_params is not None:
                    request_headers, mas_signed = self._sign_request(
                        signer, target, request_headers, mas_params
                    )
                checked_session, checked_gen = self._acquire_session()
                response = checked_session.get(
                    target.canonical_url,
                    headers=request_headers,
                    timeout=self.timeout,
                    stream=True,
                    allow_redirects=False,
                )
                response_url = getattr(response, "url", target.canonical_url)
                if response_url:
                    # Defence in depth for injected/custom sessions. Redirects
                    # are disabled, but an adapter must not silently change host.
                    try:
                        canonicalize_target(response_url)
                    except ValueError as exc:
                        encoded = _read_encoded_response(response)
                        network_bytes += len(encoded)
                        self._record_attempt("invalid_target", len(encoded))
                        return self._finish(
                            self._result(
                                outcome=FetchOutcome.TERMINAL_FAILURE,
                                target=target,
                                http_status=None,
                                body=None,
                                json_data=None,
                                attempts=attempts,
                                network_bytes=network_bytes,
                                terminal=True,
                                record=cached_record,
                                error=f"response URL rejected: {exc}",
                            )
                        )
                last_status = int(response.status_code)
                self._record_attempt(last_status, 0)
                recorded = True
                if last_status != 403:
                    self._observe_response(target, response)
                    encoded = _read_encoded_response(response)
                    network_bytes += len(encoded)
                    self._record_response_bytes(len(encoded))
                else:
                    # A missing pass and a real ban share the status; only the
                    # body tells them apart, and a pass the transport is about
                    # to replace must not count towards the ban series.
                    try:
                        encoded = _read_encoded_response(response)
                    except (requests.RequestException, Urllib3HTTPError, OSError):
                        self._observe_response(target, response)
                        raise
                    network_bytes += len(encoded)
                    self._record_response_bytes(len(encoded))
                    if self._turnstile_rejected(response, encoded) and self._replace_turnstile_pass(
                        turnstile_pass,
                        retry=turnstile_retry_available and attempts < attempt_limit,
                    ):
                        # One corrected attempt per target; a second refusal
                        # takes the ban path below.
                        turnstile_retry_available = False
                        continue
                    self._observe_response(target, response)

                if mas_applicable:
                    mas_rejection = self._mas_rejection(response)
                if (
                    mas_rejection is not None
                    and mas_retry_available
                    and attempts < attempt_limit
                    and signer.rejection_is_retryable(
                        mas_rejection, mas_signed, response.headers.get("Date")
                    )
                ):
                    # One corrected attempt per target; a repeated rejection
                    # takes the terminal path below and names its reason.
                    mas_retry_available = False
                    continue

                if last_status in {204, 404}:
                    return self._finish(
                        self._result(
                            outcome=FetchOutcome.NOT_AVAILABLE,
                            target=target,
                            http_status=last_status,
                            body=None,
                            json_data=None,
                            attempts=attempts,
                            network_bytes=network_bytes,
                            terminal=True,
                            error=f"FotMob returned {last_status}",
                        )
                    )

                if last_status == 304:
                    if cached_body is None or cached_record is None:
                        return self._finish(
                            self._result(
                                outcome=FetchOutcome.TERMINAL_FAILURE,
                                target=target,
                                http_status=last_status,
                                body=None,
                                json_data=None,
                                attempts=attempts,
                                network_bytes=network_bytes,
                                terminal=True,
                                error="FotMob returned 304 without a valid raw body",
                            )
                        )
                    record = cached_record
                    validated_at = datetime.now(timezone.utc).isoformat()
                    if self.raw_store is not None:
                        try:
                            etag = response.headers.get("ETag") or cached_record.etag
                            last_modified = (
                                response.headers.get("Last-Modified")
                                or cached_record.last_modified
                            )
                            touch = getattr(self.raw_store, "touch_validated", None)
                            if callable(touch):
                                record = touch(
                                    target,
                                    cached_record,
                                    validated_at=validated_at,
                                    etag=etag,
                                    last_modified=last_modified,
                                )
                            else:
                                record = self.raw_store.store(
                                    target,
                                    cached_body,
                                    fetched_at=cached_record.fetched_at,
                                    validated_at=validated_at,
                                    etag=etag,
                                    last_modified=last_modified,
                                    source_encoded_bytes=(
                                        cached_record.source_encoded_bytes
                                    ),
                                )
                        except Exception:
                            # The body itself remains durably committed and was
                            # just validated by the source.  A best-effort
                            # freshness timestamp must not turn a valid 304
                            # replay into data loss.
                            record = cached_record
                    return self._finish(
                        self._result(
                            outcome=FetchOutcome.NOT_MODIFIED,
                            source_observed_at=validated_at,
                            target=target,
                            http_status=last_status,
                            body=cached_body,
                            json_data=cached_json,
                            attempts=attempts,
                            network_bytes=network_bytes,
                            cache_hit=True,
                            record=record,
                        )
                    )

                retryable = (
                    last_status in RETRYABLE_HTTP_STATUSES or 500 <= last_status <= 599
                )
                if retryable:
                    last_error = f"FotMob returned retryable HTTP {last_status}"
                    if self._can_retry_response(response, attempts, attempt_limit):
                        self._sleep_interruptibly(
                            self._retry_delay(
                                attempts,
                                response.headers.get("Retry-After"),
                            )
                        )
                        continue
                    return self._stale_or_failure(
                        target=target,
                        http_status=last_status,
                        attempts=attempts,
                        network_bytes=network_bytes,
                        cached_body=cached_body,
                        cached_json=cached_json,
                        cached_record=cached_record,
                        allow_stale_on_error=(
                            allow_stale_on_error
                            and self._can_retry_response(response, 0, 1)
                        ),
                        error=last_error,
                        retry_after=self._retry_after_duration(
                            response.headers.get("Retry-After")
                        ),
                    )

                if not 200 <= last_status <= 299:
                    return self._finish(
                        self._result(
                            outcome=FetchOutcome.TERMINAL_FAILURE,
                            target=target,
                            http_status=last_status,
                            body=None,
                            json_data=None,
                            attempts=attempts,
                            network_bytes=network_bytes,
                            terminal=True,
                            record=cached_record,
                            error=(
                                f"FotMob returned terminal HTTP {last_status}"
                                + (
                                    f" ({MAS_REJECTED_HEADER}: {mas_rejection})"
                                    if mas_rejection is not None
                                    else ""
                                )
                            ),
                        )
                    )

                try:
                    body = _decode_wire_body(
                        encoded,
                        response.headers.get("Content-Encoding"),
                    )
                except (OSError, EOFError, zlib.error, ValueError) as exc:
                    last_error = f"response decode failed: {type(exc).__name__}: {exc}"
                    return self._stale_or_terminal(
                        target=target,
                        http_status=last_status,
                        attempts=attempts,
                        network_bytes=network_bytes,
                        cached_body=cached_body,
                        cached_json=cached_json,
                        cached_record=cached_record,
                        allow_stale_on_error=allow_stale_on_error,
                        error=last_error,
                    )

                try:
                    parsed_json = self._json(body)
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    last_error = f"invalid JSON response: {type(exc).__name__}: {exc}"
                    return self._stale_or_terminal(
                        target=target,
                        http_status=last_status,
                        attempts=attempts,
                        network_bytes=network_bytes,
                        cached_body=cached_body,
                        cached_json=cached_json,
                        cached_record=cached_record,
                        allow_stale_on_error=allow_stale_on_error,
                        error=last_error,
                    )

                fetched_at = datetime.now(timezone.utc).isoformat()
                etag = response.headers.get("ETag")
                last_modified = response.headers.get("Last-Modified")
                if self.raw_store is not None:
                    try:
                        record = self.raw_store.store(
                            target,
                            body,
                            fetched_at=fetched_at,
                            etag=etag,
                            last_modified=last_modified,
                            source_encoded_bytes=len(encoded),
                        )
                    except Exception as exc:
                        return self._stale_or_terminal(
                            target=target,
                            http_status=last_status,
                            attempts=attempts,
                            network_bytes=network_bytes,
                            cached_body=cached_body,
                            cached_json=cached_json,
                            cached_record=cached_record,
                            allow_stale_on_error=allow_stale_on_error,
                            error=(
                                f"raw-first commit failed: {type(exc).__name__}: {exc}"
                            ),
                        )
                else:
                    content_hash = hashlib.sha256(body).hexdigest()
                    record = RawJsonRecord(
                        manifest_version="fotmob-raw-v1",
                        source="fotmob",
                        target_key=target.target_key,
                        canonical_url=target.canonical_url,
                        content_hash=content_hash,
                        hash_algorithm="sha256",
                        blob_key="",
                        raw_uri=None,
                        compression="none",
                        fetched_at=fetched_at,
                        etag=etag,
                        last_modified=last_modified,
                        decoded_bytes=len(body),
                        source_encoded_bytes=len(encoded),
                        stored_bytes=0,
                        validated_at=fetched_at,
                    )
                return self._finish(
                    self._result(
                        outcome=FetchOutcome.SUCCESS,
                        target=target,
                        http_status=last_status,
                        body=body,
                        json_data=parsed_json,
                        attempts=attempts,
                        network_bytes=network_bytes,
                        record=record,
                    )
                )
            except (requests.RequestException, Urllib3HTTPError, OSError) as exc:
                if not recorded:
                    self._record_attempt("exception", 0)
                self._raise_if_cancelled()
                last_error = f"request failed: {type(exc).__name__}: {exc}"
                if attempts < attempt_limit:
                    self._sleep_interruptibly(self._retry_delay(attempts, None))
                    continue
                return self._stale_or_failure(
                    target=target,
                    http_status=last_status,
                    attempts=attempts,
                    network_bytes=network_bytes,
                    cached_body=cached_body,
                    cached_json=cached_json,
                    cached_record=cached_record,
                    allow_stale_on_error=allow_stale_on_error,
                    error=last_error,
                )
            finally:
                if response is not None:
                    response.close()
                self._release_session(checked_session, checked_gen)

        # Defensive: every loop branch above returns or retries.
        return self._stale_or_failure(  # pragma: no cover
            target=target,
            http_status=last_status,
            attempts=attempts,
            network_bytes=network_bytes,
            cached_body=cached_body,
            cached_json=cached_json,
            cached_record=cached_record,
            allow_stale_on_error=allow_stale_on_error,
            error=last_error or "unknown transport failure",
        )
