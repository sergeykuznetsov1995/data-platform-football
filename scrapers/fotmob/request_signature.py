"""Client request signature for FotMob JSON endpoints (the ``x-mas`` header).

Since 2026-12-01 ``www.fotmob.com`` answers ``/api/data/*`` requests that lack
the ``x-mas`` header with HTTP 401 and ``x-mas-rejected: missing`` (#2514).
The site's web client signs every same-origin request:

    body      = {"url": <path and query>, "code": <time in ms>,
                 "foo": <client version>, "buildTime": <build time in ms>}
    signature = MD5(JSON(body) + SECRET), uppercase hex
    x-mas     = base64(JSON({"body": body, "signature": signature}))

``foo``, ``buildTime`` and the secret are constants of the deployed ``_app``
chunk and change with every site release, so :class:`MasRequestSigner` reads
them from the live documents instead of pinning them here.  The transport
retries a rejected request at most once.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
import threading
import time
from dataclasses import dataclass
from datetime import timezone
from email.utils import parsedate_to_datetime
from typing import Callable, Optional
from urllib.parse import parse_qsl, urlsplit

import requests


MAS_HEADER = "x-mas"
MAS_REJECTED_HEADER = "x-mas-rejected"
# Values of ``x-mas-rejected`` that the web client distinguishes.
MAS_REJECT_MISSING = "missing"
MAS_REJECT_CODE_EXPIRED = "code-expired"
MAS_REJECT_BUILD_TOO_OLD = "build-too-old"
MAS_REJECT_BAD_SIGNATURE = "bad-signature"
MAS_REJECT_RELOAD = frozenset({MAS_REJECT_BUILD_TOO_OLD, MAS_REJECT_BAD_SIGNATURE})

# The web client signs same-origin requests, except those carrying ``?user=``.
MAS_SIGNED_HOST = "www.fotmob.com"
MAS_SIGNED_PATH_PREFIX = "/api/"
MAS_UNSIGNED_QUERY_PARAM = "user"
MAS_HOMEPAGE_URL = "https://www.fotmob.com/"
MAS_BUNDLE_ORIGIN = "https://www.fotmob.com"
MAS_BUNDLE_HOSTS = frozenset({"www.fotmob.com", "static.fotmob.com"})

# The response ``Date`` header has one-second resolution.
MAS_SKEW_CHANGE_MS = 1000
# One failed or fruitless discovery must not turn every worker into a loader.
MAS_MIN_REFRESH_SECONDS = 300.0
MAS_MAX_AGE_SECONDS = 6 * 60 * 60.0

_APP_CHUNK_RE = re.compile(
    r'<script[^>]*\ssrc="([^"]*/_next/static/chunks/pages/_app-[0-9a-f]+\.js)"'
)
_PARAMS_RE = re.compile(r'foo:"(production:[0-9a-f]{7,64})",buildTime:"(\d+)"')
_SECRET_RE = re.compile(r"JSON\.stringify\(n\)}([0-9a-f]{64})`")


class MasSourceError(RuntimeError):
    """The live web client documents could not be read or recognised."""


@dataclass(frozen=True)
class MasParams:
    """Signing constants of one deployed web client build."""

    foo: str
    build_time: str
    secret: str


@dataclass(frozen=True)
class MasSignature:
    header: str
    params: MasParams
    # Server clock correction the ``code`` timestamp was computed with.
    offset_ms: int = 0


def _system_now_ms() -> int:
    return time.time_ns() // 1_000_000


def build_mas_signature(
    url: str, params: MasParams, *, code_ms: int, offset_ms: int = 0
) -> MasSignature:
    """Sign one request URL the way the web client's ``fetch`` wrapper does."""
    body = {
        "url": url,
        "code": int(code_ms),
        "foo": params.foo,
        "buildTime": params.build_time,
    }
    # ``separators`` and ``ensure_ascii=False`` reproduce ``JSON.stringify``;
    # the key order above is the client's literal order.
    message = json.dumps(body, separators=(",", ":"), ensure_ascii=False) + params.secret
    signature = hashlib.md5(message.encode("utf-8")).hexdigest().upper()
    packed = json.dumps(
        {"body": body, "signature": signature}, separators=(",", ":"), ensure_ascii=False
    )
    return MasSignature(
        header=base64.b64encode(packed.encode("utf-8")).decode("ascii"),
        params=params,
        offset_ms=int(offset_ms),
    )


def relative_request_url(url: str) -> str:
    """Path and query of ``url`` as ``requests`` writes them on the wire.

    The server compares the signed ``url`` with the request it received, so the
    value has to carry the same percent-encoding as the request line.  Preparing
    a throwaway request runs exactly the normalisation the real request gets.
    """
    prepared = requests.PreparedRequest()
    try:
        prepared.prepare("GET", url)
        return prepared.path_url
    except requests.RequestException:
        parsed = urlsplit(url)
        path = parsed.path or "/"
        return f"{path}?{parsed.query}" if parsed.query else path


def mas_applies(url: str) -> bool:
    """Whether the web client would attach ``x-mas`` to this request."""
    parsed = urlsplit(url)
    return (
        (parsed.hostname or "").lower() == MAS_SIGNED_HOST
        and parsed.path.startswith(MAS_SIGNED_PATH_PREFIX)
        and all(
            key != MAS_UNSIGNED_QUERY_PARAM
            for key, _value in parse_qsl(parsed.query, keep_blank_values=True)
        )
    )


def app_chunk_path(html: str) -> str:
    """Same-origin path of the ``_app`` chunk referenced by the homepage."""
    paths = set()
    for source in _APP_CHUNK_RE.findall(html):
        parsed = urlsplit(source)
        if (
            parsed.scheme not in {"", "https"}
            or parsed.netloc not in {""} | MAS_BUNDLE_HOSTS
            or parsed.query
            or parsed.fragment
        ):
            continue
        paths.add(parsed.path)
    if len(paths) != 1:
        raise MasSourceError(f"homepage references {len(paths)} usable app chunks")
    return paths.pop()


def params_from_bundle(text: str) -> MasParams:
    """Extract the signing constants from the deployed ``_app`` chunk."""
    versions = set(_PARAMS_RE.findall(text))
    secrets = set(_SECRET_RE.findall(text))
    if len(versions) != 1 or len(secrets) != 1:
        raise MasSourceError(
            f"unexpected web client shape: versions={len(versions)} secrets={len(secrets)}"
        )
    foo, build_time = versions.pop()
    return MasParams(foo=foo, build_time=build_time, secret=secrets.pop())


def _http_date_ms(value: Optional[str]) -> Optional[int]:
    if not value:
        return None
    try:
        moment = parsedate_to_datetime(value)
        if moment is None:
            return None
        if moment.tzinfo is None:
            # HTTP dates are GMT; ``-0000`` parses as naive.
            moment = moment.replace(tzinfo=timezone.utc)
        return int(moment.timestamp() * 1000)
    except (TypeError, ValueError, OverflowError, OSError):
        return None


class MasRequestSigner:
    """Thread-safe holder of the live client constants and the request clock."""

    def __init__(
        self,
        *,
        load_params: Callable[[], MasParams],
        now_ms: Callable[[], int] = _system_now_ms,
        min_refresh_seconds: float = MAS_MIN_REFRESH_SECONDS,
        max_age_seconds: float = MAS_MAX_AGE_SECONDS,
    ) -> None:
        self._load_params = load_params
        self._now_ms = now_ms
        self._min_refresh_ms = max(0.0, float(min_refresh_seconds)) * 1000
        self._max_age_ms = max(0.0, float(max_age_seconds)) * 1000
        self._state_lock = threading.Lock()
        self._load_lock = threading.Lock()
        self._params: Optional[MasParams] = None
        self._loaded_at_ms: Optional[int] = None
        self._suppressed_at_ms: Optional[int] = None
        self._offset_ms = 0
        self.failures = 0
        self.last_error: Optional[str] = None

    def prepare(self) -> Optional[MasParams]:
        """Current client constants, read from the live documents when due.

        May wait on document requests, so callers run it before they hold
        anything the discovery itself needs, such as a rate-limit token.
        """
        return self._ensure()

    def sign(
        self, url: str, params: Optional[MasParams] = None
    ) -> Optional[MasSignature]:
        """Header for ``url``, or ``None`` while the client constants are unknown.

        ``params`` is a result of :meth:`prepare`; without it the constants are
        looked up first, which may wait on document requests.
        """
        if params is None:
            params = self._ensure()
        if params is None:
            return None
        with self._state_lock:
            offset_ms = self._offset_ms
            code_ms = self._now_ms() + offset_ms
        return build_mas_signature(url, params, code_ms=code_ms, offset_ms=offset_ms)

    def rejection_is_retryable(
        self,
        reason: str,
        signed: Optional[MasSignature],
        date_header: Optional[str] = None,
    ) -> bool:
        """Record a rejected request; ``True`` when one more attempt can pass."""
        if reason == MAS_REJECT_CODE_EXPIRED:
            return self._resync_clock(signed, date_header)
        if reason in MAS_REJECT_RELOAD:
            fresh = self._ensure(stale=None if signed is None else signed.params)
            return fresh is not None and (signed is None or fresh != signed.params)
        if reason == MAS_REJECT_MISSING:
            # A header that was sent and reported missing will not appear on
            # a second attempt; only an unsigned request is worth repeating.
            return signed is None and self._ensure() is not None
        return False

    def diagnostics(self) -> tuple[int, Optional[str]]:
        """Failed discovery attempts so far and the error of the last one."""
        with self._state_lock:
            return self.failures, self.last_error

    def _resync_clock(
        self, signed: Optional[MasSignature], date_header: Optional[str]
    ) -> bool:
        """Adopt the server clock; ``True`` when that differs from the clock the
        rejected request was signed with."""
        server_ms = _http_date_ms(date_header)
        if server_ms is None:
            return False
        with self._state_lock:
            offset = server_ms - self._now_ms()
            if abs(offset - self._offset_ms) >= MAS_SKEW_CHANGE_MS:
                self._offset_ms = offset
            signed_offset = self._offset_ms if signed is None else signed.offset_ms
            return abs(self._offset_ms - signed_offset) >= MAS_SKEW_CHANGE_MS

    def _ensure(self, *, stale: Optional[MasParams] = None) -> Optional[MasParams]:
        """Current constants; with ``stale``, the server refused those and the
        documents are read again unless they were already replaced."""
        with self._state_lock:
            cached = self._params
            if self._serves_locked(cached, stale):
                return cached
        # One loader at a time; the others wait for its result instead of
        # repeating the same two document requests.  The wait ends with the
        # loader, whose requests are attempt-bounded and stop on cancellation.
        with self._load_lock:
            with self._state_lock:
                cached = self._params
                if self._serves_locked(cached, stale):
                    return cached
                if self._suppressed_locked(self._now_ms()):
                    return cached
            try:
                loaded = self._load_params()
            except (MasSourceError, OSError, ValueError) as exc:
                with self._state_lock:
                    self.failures += 1
                    self.last_error = f"{type(exc).__name__}: {exc}"
                    self._suppressed_at_ms = self._now_ms()
                return cached
            with self._state_lock:
                self._params = loaded
                self._loaded_at_ms = self._now_ms()
                self.last_error = None
                # Documents that still describe the build the server just
                # refused must not be downloaded again for every target.  An
                # unchanged periodic read is not such a case.
                self._suppressed_at_ms = (
                    self._loaded_at_ms if stale is not None and loaded == stale else None
                )
            return loaded

    def _serves_locked(
        self, cached: Optional[MasParams], stale: Optional[MasParams]
    ) -> bool:
        """Whether ``cached`` answers the request without reading the documents."""
        if cached is None:
            return False
        if stale is not None:
            return cached != stale
        return not self._expired_locked()

    def _expired_locked(self) -> bool:
        loaded_at = self._loaded_at_ms
        if loaded_at is None:
            return False
        now = self._now_ms()
        return now < loaded_at or now - loaded_at > self._max_age_ms

    def _suppressed_locked(self, now: int) -> bool:
        suppressed_at = self._suppressed_at_ms
        return (
            suppressed_at is not None
            and 0 <= now - suppressed_at < self._min_refresh_ms
        )
