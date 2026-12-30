"""Proxy-only, traffic-bounded HTTP client for Transfermarkt.

The client owns network policy only.  It deliberately knows nothing about
leagues, pandas, or Iceberg, which keeps retries and proxy accounting testable
without exercising the scraper orchestration.
"""

from __future__ import annotations

import hashlib
import inspect
import json
import logging
import math
import os
import random
import re
import socket
import time
import uuid
from collections import defaultdict
from dataclasses import asdict, replace
from datetime import datetime
from typing import Any, Callable, Dict, Mapping, MutableMapping, Optional
from urllib.parse import quote, urlsplit, urlunsplit

from scrapers.transfermarkt.models import (
    CURRENT_SQUAD_CACHE_TTL_SECONDS,
    PROVIDER_GRANT_ENV_VAR,
    PROVIDER_GRANT_FLOOR_BYTES,
    PROVIDER_GRANT_SOFT_MARGIN_BYTES,
    SCOPE_HARD_PROVIDER_BYTE_CAP,
    FetchOutcome,
    FetchStatus,
    LeaseTrafficSnapshot,
    ProxyLease,
    ProxyRequiredError,
    SharedTrafficLedger,
    TrafficBudgetExceeded,
    TrafficMeterError,
    stable_payload_hash,
)
from scrapers.transfermarkt.raw_store import (
    RawAttemptEnvelopeRecord,
    RawCaptureRecord,
    RawResponseStore,
    RawStoreError,
)
from scrapers.utils.proxy_manager import ErrorType


logger = logging.getLogger(__name__)


DEFAULT_HEADERS: Mapping[str, str] = {
    "Accept": "text/html,application/xhtml+xml,application/json;q=0.9,*/*;q=0.8",
    "Accept-Encoding": "gzip, deflate, br",
    "Accept-Language": "en-US,en;q=0.9",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
    "Sec-CH-UA": '"Google Chrome";v="133", "Chromium";v="133", "Not_A Brand";v="24"',
    "Sec-CH-UA-Mobile": "?0",
    "Sec-CH-UA-Platform": '"Windows"',
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Upgrade-Insecure-Requests": "1",
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/133.0.0.0 Safari/537.36"
    ),
}

_CHALLENGE_MARKERS = (
    "cf-chl-",
    "challenge-platform",
    "just a moment...",
    "cloudflare ray id",
)

# Deep catalogue pagination draws sporadic upstream 502/504s; each retry rotates
# to a fresh exit, so a required page needs more than a couple of exits before a
# whole cycle is abandoned.  The run-wide retry ledger is the real bound.
_MAX_FETCH_ATTEMPTS = 8
# A 403/405/429 is worth another exit, but not the full ladder: a source that means
# it will say so from every exit, and each try burns one.
_MAX_BLOCKED_ATTEMPTS = 4
_CEAPI_JITTER_MAX_SECONDS = 1.5
_WAF_CHALLENGE_BACKOFF_SECONDS = 6.0
_WAF_CHALLENGE_BACKOFF_JITTER_SECONDS = 3.0
_DEFAULT_MAX_WEB_REQUESTS_PER_SESSION = 150

# The proxy promotes an aged backfill ticket after 55 seconds and retains a
# pending ticket for 90 seconds.  Keep the caller's bounded polling window
# strictly between those limits so scheduling jitter can still observe the
# grant without allowing an orphaned ticket to outlive the proxy queue.
TRANSFERMARKT_REQUEST_PERMIT_MAX_WAIT_SECONDS = 65.0
CURRENT_PORTION_SETTLE_SECONDS = 30.0
CURRENT_PORTION_MIN_REQUEST_SECONDS = 5.0


class CurrentPortionDeadlineExceeded(RuntimeError):
    """End a current work portion without treating its tail as a source failure."""


class LeaseConcurrencyLimited(ProxyRequiredError):
    """The gateway kept refusing a lease because the stream slot is busy."""


# #2068: a lease left over from the previous portion frees the slot only when
# it expires; wait briefly, then give the portion back instead of churning.
_LEASE_CONCURRENCY_RETRY_DELAYS = (2.0, 5.0, 10.0, 15.0, 15.0)


class SourceStreamPaused(CurrentPortionDeadlineExceeded):
    """A known site cooldown defers work; it is not a platform incident."""

    def __init__(self, resume_at_epoch):
        self.resume_at_epoch = float(resume_at_epoch)
        super().__init__(f'Transfermarkt stream paused until {self.resume_at_epoch}; retain unfinished work')


# #1389: the gateway names the upstream CONNECT outcome (``<code|timeout|
# dead_exit>``) in this header; an older gateway sends none.
PROXY_UPSTREAM_STATUS_HEADER = "X-Proxy-Upstream-Status"

# #1388: a lease with less than this left is closed and replaced before the
# next request, so the gateway never expires it under an open tunnel.
_LEASE_RENEW_BEFORE_SECONDS = 60.0


def _requests_per_session(counts: Any) -> Dict[str, Any]:
    """Summarise how many requests each keep-alive TLS session carried."""

    values = [int(value) for value in counts]
    return {
        "sessions": len(values),
        "requests": sum(values),
        "multi_request_sessions": sum(1 for value in values if value > 1),
        "max_requests_per_session": max(values, default=0),
    }


class LeaseRotationError(ConnectionError):
    """A planned pre-expiry lease rotation failed; retried like transport (#1388)."""


class TransportStatusError(ConnectionError):
    """A pseudo-response carried no real HTTP status (tls-client quirk)."""

    def __init__(
        self,
        message: str,
        *,
        status_code: Optional[int] = None,
        upstream_status: Optional[str] = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.upstream_status = upstream_status


def _header_value(headers: Any, name: str) -> Optional[str]:
    if not isinstance(headers, Mapping):
        return None
    wanted = name.lower()
    for key, value in headers.items():
        if str(key).lower() == wanted:
            return str(value).strip() or None
    return None

_GATEWAY_UPSTREAM_CLASS_RE = re.compile(r"upstream=([A-Za-z0-9_]+)")


def _gateway_upstream_class(headers: Any, text: Any = None) -> Optional[str]:
    """Upstream class from the gateway: header first, then its reason-phrase.

    tls-client never exposes the CONNECT response headers: a rejected CONNECT
    surfaces as a status-0 pseudo-response (or an exception) whose text is the
    Go transport error carrying the gateway's status text, e.g.
    ``Bad Gateway (upstream=407)`` (tls_requests/models/response.py:116-118).
    """

    header = _header_value(headers, PROXY_UPSTREAM_STATUS_HEADER)
    if header:
        return header
    match = _GATEWAY_UPSTREAM_CLASS_RE.search(str(text or ""))
    return match.group(1) if match else None


_URL_CREDENTIALS_RE = re.compile(
    r"(?P<scheme>(?:https?|socks[45])://)(?P<credentials>[^/@\s]+)@",
    re.IGNORECASE,
)
_AUTH_VALUE_RE = re.compile(
    r"(?i)\b(proxy-authorization|authorization)\s*[:=]\s*"
    r"(?:basic|bearer)?\s*[^\s,;]+"
)
_BEARER_RE = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+")


def redact_sensitive(value: Any) -> str:
    """Remove URL/header/bearer credentials from exception text."""

    rendered = _URL_CREDENTIALS_RE.sub(r"\g<scheme>****:****@", str(value))
    rendered = _AUTH_VALUE_RE.sub(r"\1: [REDACTED]", rendered)
    rendered = _BEARER_RE.sub("Bearer [REDACTED]", rendered)
    for name in ("TM_PROXY_CONTROL_TOKEN", "TM_BACKFILL_PROXY_CONTROL_TOKEN"):
        secret = os.environ.get(name, "")
        if secret:
            rendered = rendered.replace(secret, "[REDACTED]")
    return rendered


def _payload_hash(value: Any) -> str:
    """Stable SHA-256 for checkpoint manifests (never Python's salted hash)."""

    return stable_payload_hash(value)


def _tls_requests_compatible_proxy_url(proxy_url: str) -> str:
    """Return a proxy URL accepted by ``tls_requests``.

    Docker Compose service names commonly contain underscores (for example
    ``proxy_filter``).  They are valid Docker DNS labels, but
    ``tls_requests`` applies strict IDNA validation and rejects such a proxy
    before opening a socket.  Resolve only that incompatible host form to its
    container IP while preserving the percent-encoded Basic-auth userinfo.

    This is still the same mandatory proxy endpoint.  Resolution failure is
    fail-closed; the caller never constructs an unproxied client.
    """

    parsed = urlsplit(str(proxy_url))
    host = parsed.hostname or ""
    if "_" not in host:
        return str(proxy_url)

    try:
        resolved_host = socket.gethostbyname(host)
        port = parsed.port
    except (OSError, ValueError) as exc:
        raise ProxyRequiredError(
            "Transfermarkt metered proxy DNS resolution failed"
        ) from exc

    rendered_host = f"[{resolved_host}]" if ":" in resolved_host else resolved_host
    rendered_port = f":{port}" if port is not None else ""
    raw_userinfo, separator, _ = parsed.netloc.rpartition("@")
    auth = f"{raw_userinfo}@" if separator else ""
    netloc = f"{auth}{rendered_host}{rendered_port}"
    return urlunsplit((parsed.scheme, netloc, parsed.path, parsed.query, parsed.fragment))


def _ledger_from_provider_grant(
    *,
    metered: bool,
    retry_limit: Optional[int],
) -> SharedTrafficLedger:
    """Build the per-entity provider ledger from the parent-issued byte grant.

    The entity runner reserves ``provider_reserve_bytes`` in the shared scope
    ledger and exports the granted amount as ``TM_PROVIDER_BYTE_BUDGET``.
    Sizing this client's ledger to that exact grant closes the hole where one
    entity's client could eat traffic up to the whole scope cap.  A required
    metered run (``TM_REQUIRE_METERED_PROXY``) refuses to start without a
    readable grant; a present-but-unreadable value always fails closed.
    """

    raw = os.environ.get(PROVIDER_GRANT_ENV_VAR)
    text = str(raw).strip() if raw is not None else ''
    if not text:
        if metered:
            # A metered client bills the provider on every request; without a
            # grant it would silently inherit the full per-scope default
            # ledger, which is exactly the escalation the grant exists to
            # prevent.  Refuse before any I/O.
            raise ProxyRequiredError(
                f'{PROVIDER_GRANT_ENV_VAR} is required for metered runs; '
                'refusing paid I/O without a per-entity provider grant'
            )
        return SharedTrafficLedger(retry_limit=retry_limit)
    try:
        grant = int(text)
    except ValueError as exc:
        raise TrafficMeterError(
            f'{PROVIDER_GRANT_ENV_VAR} is unreadable; refusing paid I/O'
        ) from exc
    if grant < PROVIDER_GRANT_FLOOR_BYTES:
        # A grant smaller than one page's worth of provider bytes would be
        # pierced by the very first response; refuse it before any I/O.
        raise TrafficMeterError(
            f'{PROVIDER_GRANT_ENV_VAR} is below the '
            f'{PROVIDER_GRANT_FLOOR_BYTES}-byte floor; refusing paid I/O'
        )
    hard = min(grant, SCOPE_HARD_PROVIDER_BYTE_CAP)
    # Full 1 MiB of soft headroom for normal grants; small grants keep a
    # proportional graceful stop instead of collapsing to a degenerate one.
    soft = min(hard - 1, max(hard - PROVIDER_GRANT_SOFT_MARGIN_BYTES, hard // 2))
    return SharedTrafficLedger(
        hard_provider_bytes=hard,
        soft_provider_bytes=soft,
        retry_limit=retry_limit,
    )


def _control_token_from_environment() -> str:
    """Return the Transfermarkt-only proxy-filter control token."""

    if os.environ.get("TM_DAG_ID", "").strip() in {
        "dag_backfill_transfermarkt",
        "dag_backfill_transfermarkt_referees",
    }:
        return str(os.environ.get("TM_BACKFILL_PROXY_CONTROL_TOKEN", "")).strip()
    return str(os.environ.get("TM_PROXY_CONTROL_TOKEN", "")).strip()


def _gateway_lacks_route(status: int, response: Any) -> bool:
    """Whether a gateway answered a control route as one it does not serve.

    It either says so (404) or, not recognising the path as control at all,
    refuses it as proxy traffic: 403, 405 or 407 with no JSON body.  The
    host-aware permit routes themselves never answer 403, 404, 405 or 407.
    """
    if status == 404:
        return True
    if status not in (403, 405, 407):
        return False
    try:
        return not isinstance(response.json(), Mapping)
    except Exception:  # noqa: BLE001 - adapter boundary
        return True


def _takes_permit_host(acquire: Any) -> bool:
    """Whether a lease provider's ``acquire_request_permit`` names a ``host`` parameter.

    Only an explicit parameter counts.  An adapter taking bare ``**kwargs``
    may merely forward to one with the site-wide signature, where the keyword
    would raise; such an adapter is called exactly as before.
    """
    if not callable(acquire):
        return False
    try:
        return 'host' in inspect.signature(acquire).parameters
    except (TypeError, ValueError):
        return False


class ProxyFilterLeaseProvider:
    """Adapter for production proxy-filter's ``/v1/leases`` control API.

    ``control_client`` is injectable so unit tests never need a socket.  In
    production it may be a ``requests.Session``; the dependency is imported
    lazily only when a lease is actually requested.
    """

    def __init__(
        self,
        control_base_url: str,
        *,
        control_client: Optional[Any] = None,
        control_token: Optional[str] = None,
        timeout_seconds: float = 5.0,
        sleep_fn: Callable[[float], None] = time.sleep,
        time_fn: Callable[[], float] = time.time,
        request_deadline_monotonic: Optional[float] = None,
        settlement_deadline_monotonic: Optional[float] = None,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        base = str(control_base_url).rstrip("/")
        parsed = urlsplit(base)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError("proxy lease control URL must be absolute HTTP(S)")
        if parsed.username is not None or parsed.password is not None:
            raise ValueError("proxy lease control URL must not contain embedded credentials")
        resolved = str(
            control_token
            if control_token is not None
            else _control_token_from_environment()
        )
        if len(resolved) < 32:
            raise ProxyRequiredError(
                "TM_PROXY_CONTROL_TOKEN must contain at least 32 characters: "
                "the proxy filter refuses a lease without its control token"
            )
        self.control_base_url = base
        self._control_client = control_client
        self._control_token = resolved
        self.timeout_seconds = float(timeout_seconds)
        self._sleep = sleep_fn
        self._time = time_fn
        if request_deadline_monotonic is not None and not math.isfinite(float(request_deadline_monotonic)):
            raise ValueError("request_deadline_monotonic must be finite")
        self.request_deadline_monotonic = float(request_deadline_monotonic) if request_deadline_monotonic is not None else None
        if settlement_deadline_monotonic is not None and not math.isfinite(float(settlement_deadline_monotonic)):
            raise ValueError("settlement_deadline_monotonic must be finite")
        self.settlement_deadline_monotonic = settlement_deadline_monotonic
        self._monotonic = monotonic_fn
        self._stream_lease = None
        self._last_permit_request = None
        self.probe_permit_id = None
        # The origin the last permit was asked for when the gateway paces its
        # origins separately; None when the site-wide route was used.
        self._last_permit_host: Optional[str] = None
        # False once the gateway showed it serves no host-aware permit routes.
        self._origin_permits_supported = True

    def _admission_timeout(self) -> float:
        if self.request_deadline_monotonic is None:
            return self.timeout_seconds
        remaining = self.request_deadline_monotonic - self._monotonic() - CURRENT_PORTION_SETTLE_SECONDS
        if remaining <= CURRENT_PORTION_MIN_REQUEST_SECONDS:
            raise CurrentPortionDeadlineExceeded("Transfermarkt control admission reached portion tail")
        return min(self.timeout_seconds, remaining)

    def _settlement_timeout(self) -> float:
        deadline = self.settlement_deadline_monotonic
        if deadline is None:
            deadline = self.request_deadline_monotonic
        if deadline is None:
            return self.timeout_seconds
        remaining = deadline - self._monotonic()
        if remaining <= 0:
            raise TrafficMeterError("Transfermarkt portion deadline exhausted before lease settlement")
        return min(self.timeout_seconds, remaining)

    def _client(self):
        if self._control_client is None:
            import requests

            self._control_client = requests.Session()
            self._control_client.trust_env = False
        return self._control_client

    def close_session(self) -> None:
        if self._control_client is not None:
            try:
                self._control_client.close()
            finally:
                self._control_client = None

    def _send(
        self,
        method: str,
        path: str,
        *,
        token: Optional[str] = None,
        payload: Optional[Mapping[str, Any]] = None,
        timeout: Optional[float] = None,
    ) -> tuple[int, Any]:
        """One control call, answered with its status and the raw response."""
        # The control plane authenticates the caller by its own token; a lease's
        # bearer token only proves which lease the call is about.
        headers = {"X-Proxy-Control-Token": self._control_token}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        if timeout is None:
            timeout = (
                self._admission_timeout()
                if path == "/v1/leases" or path.endswith("/consume")
                or path.endswith("/consume-origin")
                else self._settlement_timeout()
            )
        response = self._client().request(
            method,
            f"{self.control_base_url}{path}",
            json=dict(payload) if payload is not None else None,
            headers=headers,
            allow_redirects=False,
            timeout=timeout,
        )
        return int(getattr(response, "status_code", 0) or 0), response

    def _exchange(
        self,
        method: str,
        path: str,
        *,
        token: Optional[str] = None,
        payload: Optional[Mapping[str, Any]] = None,
    ) -> tuple[int, Any]:
        status, response = self._send(method, path, token=token, payload=payload)
        try:
            body = response.json()
        except Exception as exc:  # noqa: BLE001 - adapter boundary
            raise TrafficMeterError(
                f"proxy lease API returned invalid JSON (HTTP {status})"
            ) from exc
        return status, body

    def _origin_exchange(
        self,
        path: str,
        payload: Mapping[str, Any],
        *,
        timeout: Optional[float] = None,
    ) -> Optional[tuple[int, Any]]:
        """Call a host-aware permit route; (status, body), or None without it.

        None means the gateway serves no such route.  It is remembered: this
        caller asks every later permit the site-wide way.
        """
        status, response = self._send("POST", path, payload=payload, timeout=timeout)
        if _gateway_lacks_route(status, response):
            self._origin_permits_supported = False
            return None
        try:
            body = response.json()
        except Exception as exc:  # noqa: BLE001 - adapter boundary
            raise TrafficMeterError(
                f"request permit API returned invalid JSON (HTTP {status})"
            ) from exc
        return status, body

    def _request(
        self,
        method: str,
        path: str,
        *,
        token: Optional[str] = None,
        payload: Optional[Mapping[str, Any]] = None,
    ) -> Mapping[str, Any]:
        status, body = self._exchange(method, path, token=token, payload=payload)
        return self._accepted(method, path, status, body)

    @staticmethod
    def _accepted(method: str, path: str, status: int, body: Any) -> Mapping[str, Any]:
        if status < 200 or status >= 300 or not isinstance(body, dict):
            error = redact_sensitive(
                body.get("error", "unknown error")
                if isinstance(body, dict)
                else "unknown error"
            )
            raise ProxyRequiredError(
                f"proxy lease API rejected {method} {path} "
                f"(HTTP {status}): {error}"
            )
        return body

    def acquire_request_permit(
        self,
        *,
        metadata: Mapping[str, Any],
        request_id: str,
        max_wait_seconds: float = TRANSFERMARKT_REQUEST_PERMIT_MAX_WAIT_SECONDS,
        host: Optional[str] = None,
    ) -> str:
        """Acquire and consume one source-wide permit immediately pre-I/O.

        ``host`` is the origin about to be asked.  A dedicated gateway paces
        its API origin and its site separately, so it is told which one this
        is; a gateway serving no such route is asked the site-wide way.
        """

        dag_id = str(metadata.get("dag_id") or "").strip()
        run_id = str(metadata.get("run_id") or "").strip()
        request_key = str(request_id or "").strip()
        if not dag_id or not run_id or not request_key:
            raise TrafficMeterError(
                "Transfermarkt request permit requires dag_id/run_id/request_id"
            )
        payload = {
            "dag_id": dag_id,
            "run_id": run_id,
            "request_id": request_key,
        }
        if self._stream_lease is not None and self._stream_lease.stream_id:
            payload.update(lease_id=self._stream_lease.lease_id,
                           lease_token=self._stream_lease.token)
        target_host = str(host or "").strip().lower() or None
        origin_used = bool(self._stream_lease is not None and self._stream_lease.stream_id
                           and target_host and self._origin_permits_supported)
        started = self._time()
        granted: Mapping[str, Any] | None = None
        while granted is None:
            timeout = self._admission_timeout()
            if self.request_deadline_monotonic is not None:
                timeout = min(timeout, max_wait_seconds - (self._time() - started))
                if timeout <= 0:
                    raise CurrentPortionDeadlineExceeded("Transfermarkt permit reached portion tail")
            if origin_used:
                answered = self._origin_exchange(
                    "/v1/transfermarkt/request-permits/origin",
                    {**payload, "host": target_host},
                    timeout=timeout,
                )
                if answered is None:
                    # An older gateway: this attempt, and every later one, is
                    # permitted the site-wide way.
                    origin_used = False
                    continue
                status, body = answered
            else:
                headers = {"X-Proxy-Control-Token": self._control_token}
                response = self._client().request(
                    "POST",
                    f"{self.control_base_url}/v1/transfermarkt/request-permits",
                    json=payload,
                    headers=headers,
                    timeout=timeout,
                )
                status = int(getattr(response, "status_code", 0) or 0)
                try:
                    body = response.json()
                except Exception as exc:  # noqa: BLE001 - adapter boundary
                    raise TrafficMeterError(
                        "request permit API returned invalid JSON"
                    ) from exc
            if not isinstance(body, Mapping):
                raise TrafficMeterError("request permit API response is invalid")
            if status == 200 and body.get("granted") is True:
                granted = body
                break
            if status != 429 or body.get("code") != "request_permit_pending":
                raise TrafficMeterError(
                    f"request permit API rejected acquisition (HTTP {status})"
                )
            pause = body.get('paused_until_epoch', 0)
            if (self._stream_lease is not None and self._stream_lease.stream_id
                    and isinstance(pause, (int, float)) and not isinstance(pause, bool)
                    and math.isfinite(pause) and pause > self._time()):
                raise SourceStreamPaused(pause)
            elapsed = self._time() - started
            server_wait = float(body.get('retry_after_seconds', 0.05))
            if not math.isfinite(server_wait) or server_wait < 0:
                raise TrafficMeterError('request permit retry deadline is invalid')
            if (self._stream_lease is not None and self._stream_lease.stream_id
                    and elapsed + server_wait > float(max_wait_seconds)):
                # Slow configured streams can have an interval longer than
                # this caller's poll budget. Preserve work for another portion
                # instead of misclassifying a known rate wait as an outage.
                raise SourceStreamPaused(self._time() + server_wait)
            retry_after = max(
                0.05,
                min(5.0, server_wait),
            )
            if elapsed + retry_after > float(max_wait_seconds):
                if self.request_deadline_monotonic is not None:
                    raise CurrentPortionDeadlineExceeded("Transfermarkt permit cannot complete within portion")
                raise TrafficMeterError("request permit wait exceeded its bound")
            self._sleep(retry_after)

        permit_id = str(granted.get("permit_id") or "").strip()
        permit_token = str(granted.get("permit_token") or "").strip()
        if (
            len(permit_id) != 64
            or any(character not in "0123456789abcdef" for character in permit_id)
            or len(permit_token) < 32
        ):
            raise TrafficMeterError("request permit grant schema mismatch")
        consume_payload = {
            **payload,
            "permit_id": permit_id,
            "permit_token": permit_token,
        }
        if origin_used:
            origin_path = "/v1/transfermarkt/request-permits/consume-origin"
            answered = self._origin_exchange(origin_path, {**consume_payload, "host": target_host})
            if answered is None:
                origin_used = False
                consumed = self._request(
                    "POST", "/v1/transfermarkt/request-permits/consume",
                    payload=consume_payload,
                )
            else:
                consumed = self._accepted("POST", origin_path, answered[0], answered[1])
        else:
            consumed = self._request(
                "POST",
                "/v1/transfermarkt/request-permits/consume",
                payload=consume_payload,
            )
        if consumed.get("consumed") is not True or consumed.get("permit_id") != permit_id:
            raise TrafficMeterError("request permit was not consumed")
        self._last_permit_request = {**payload, 'permit_id': permit_id}
        self._last_permit_host = target_host if origin_used else None
        # A gateway that held the source admits this request as its one probe.
        self.probe_permit_id = permit_id if granted.get('probe') is True else None
        return permit_id

    def _post_legacy_site_block(self, *, status: int, challenge: bool) -> None:
        if self._stream_lease is None or not self._stream_lease.stream_id:
            return
        if self._last_permit_request is None:
            raise TrafficMeterError('site feedback has no consumed request permit')
        proof = dict(self._last_permit_request)
        proof.update(lease_id=self._stream_lease.lease_id,
                     lease_token=self._stream_lease.token,
                     status=status, challenge=challenge)
        body = self._request('POST', '/v1/transfermarkt/request-permits/site-block', payload=proof)
        if body.get('recorded') is not True:
            raise TrafficMeterError('site feedback was not durably recorded')

    def report_site_block(self, *, status: int, challenge: bool):
        if self._stream_lease is None or not self._stream_lease.stream_id:
            return
        if self._last_permit_request is None:
            raise TrafficMeterError('site feedback has no consumed request permit')
        if self._last_permit_host and self._origin_permits_supported:
            # Origin-acquired permits live on their host controller; routing them
            # to /site-block without host would fail with 409 binding mismatch.
            self.report_exit_refusal(
                status=status, challenge=challenge, host=self._last_permit_host,
            )
            return
        self._post_legacy_site_block(status=status, challenge=challenge)

    def report_exit_refusal(
        self, *, status: int, challenge: bool, host: Optional[str] = None,
    ) -> Mapping[str, Any]:
        """Tell the gateway which exit drew this refusal; learn if the source is held.

        One challenged exit is quarantined by the gateway while the source keeps
        serving through another.  ``source_stopped`` in the answer says whether
        another attempt is worth a permit.  Without a stream lease, or on a
        gateway without exit reports, this is the ordinary site feedback.
        """
        if self._stream_lease is None or not self._stream_lease.stream_id:
            return {'recorded': True, 'quarantined': False, 'source_stopped': False}
        if self._last_permit_request is None:
            raise TrafficMeterError('site feedback has no consumed request permit')
        target_host = str(host or self._last_permit_host or '').strip().lower()
        if target_host and self._origin_permits_supported:
            proof = {
                **self._last_permit_request,
                'lease_id': self._stream_lease.lease_id,
                'lease_token': self._stream_lease.token,
                'status': status,
                'challenge': challenge,
            }
            answered = self._origin_exchange(
                '/v1/transfermarkt/request-permits/exit-refusal',
                {**proof, 'host': target_host},
            )
            if answered is not None:
                code, body = answered
                body = self._accepted(
                    'POST', '/v1/transfermarkt/request-permits/exit-refusal', code, body)
                if body.get('recorded') is not True:
                    raise TrafficMeterError('site feedback was not durably recorded')
                return body
        # Such a gateway holds the whole source on a challenge, as it always did.
        self._post_legacy_site_block(status=status, challenge=challenge)
        return {'recorded': True, 'quarantined': False, 'source_stopped': bool(challenge)}

    def report_probe_passed(self):
        """Tell the gateway its one probe reached the source and was heard.

        A gateway without source stops answers 404; the probe then counts as
        heard once that gateway's own wait runs out.
        """
        if self._stream_lease is None or not self._stream_lease.stream_id:
            return
        if self._last_permit_request is None:
            raise TrafficMeterError('site feedback has no consumed request permit')
        proof = dict(self._last_permit_request)
        proof.update(lease_id=self._stream_lease.lease_id,
                     lease_token=self._stream_lease.token)
        path = '/v1/transfermarkt/request-permits/probe-ok'
        answered = None
        if self._last_permit_host and self._origin_permits_supported:
            # The probe is answered where its permit was granted: that origin's
            # own controller holds the source.
            path = '/v1/transfermarkt/request-permits/origin-probe-ok'
            answered = self._origin_exchange(path, {**proof, 'host': self._last_permit_host})
        if answered is None:
            path = '/v1/transfermarkt/request-permits/probe-ok'
            answered = self._exchange('POST', path, payload=proof)
        status, body = answered
        if status == 404:
            return
        body = self._accepted('POST', path, status, body)
        if body.get('recorded') is not True:
            raise TrafficMeterError('probe feedback was not durably recorded')

    def acquire(
        self,
        *,
        max_bytes: int,
        ttl_seconds: int,
        metadata: Mapping[str, Any],
    ) -> ProxyLease:
        required = ("dag_id", "run_id", "task_id", "canonical_url")
        if not all(str(metadata.get(key) or "").strip() for key in required):
            raise ProxyRequiredError(
                "paid proxy lease requires dag_id, run_id, task_id and canonical_url"
            )
        request = dict(metadata)
        request.update({"max_bytes": int(max_bytes), "ttl_seconds": int(ttl_seconds)})
        for delay in (*_LEASE_CONCURRENCY_RETRY_DELAYS, None):
            status, body = self._exchange("POST", "/v1/leases", payload=request)
            if not (status == 429 and isinstance(body, dict) and body.get("code") == "concurrency_limited"):
                break
            if delay is None or (
                self.request_deadline_monotonic is not None
                and delay >= self.request_deadline_monotonic - self._monotonic()
                - CURRENT_PORTION_SETTLE_SECONDS - CURRENT_PORTION_MIN_REQUEST_SECONDS
            ):
                raise LeaseConcurrencyLimited(
                    "proxy lease API rejected POST /v1/leases (HTTP 429): "
                    f"{redact_sensitive(body.get('error', 'concurrency_limited'))}"
                )
            self._sleep(delay)
        body = self._accepted("POST", "/v1/leases", status, body)
        try:
            lease = ProxyLease(
                lease_id=str(body["id"]),
                token=str(body["token"]),
                proxy_url=str(body["proxy_url"]),
                max_bytes=int(body["max_bytes"]),
                expires_at=float(body["expires_at"]),
                stream_id=str(body.get('stream_id') or ''),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise TrafficMeterError("proxy lease API response schema mismatch") from exc
        parsed = urlsplit(lease.proxy_url)
        if (
            not lease.lease_id
            or not lease.token
            or parsed.scheme not in ("http", "https")
            or not parsed.hostname
            or lease.max_bytes <= 0
        ):
            raise TrafficMeterError("proxy lease API returned an unusable lease")
        try:
            if lease.stream_id:
                from .streams import browser_profile
                browser_profile(lease.stream_id)
        except Exception:
            self.close(lease)
            raise
        self._stream_lease = lease
        return lease

    def stats(self, lease: ProxyLease) -> LeaseTrafficSnapshot:
        body = self._request(
            "GET", f"/v1/leases/{lease.lease_id}/stats", token=lease.token,
        )
        try:
            return LeaseTrafficSnapshot.from_mapping(body)
        except (TypeError, ValueError) as exc:
            raise TrafficMeterError("invalid proxy lease traffic counters") from exc

    def close(self, lease: ProxyLease) -> LeaseTrafficSnapshot:
        """Close the lease, absorbing both shapes of ``lease_close_pending``.

        proxy-filter answers ``409 lease_close_pending`` while
        ``close_complete`` is false.  That covers two distinct situations:

        * a teardown race — the filter waits at most 2 s for its own tunnels
          to drain, so a close issued right after the transport was discarded
          can arrive early; a short retry turns it into a clean 200;
        * a permanent uncertainty latch — one mid-response abort marks the
          lease ``accounting_uncertain`` forever, the filter retains the
          unproven byte tail as durable escrow and by design never reports
          ``close_complete``.  The counters in the 409 body are the final
          client-visible ledger, so failing the whole sub-cycle here would
          discard finished work without protecting any budget (#1096).
        """
        path = f"/v1/leases/{lease.lease_id}/close"
        body: Any = {}
        for delay in (0.2, 0.5, 1.0, 2.0, None):
            status, body = self._exchange("DELETE", path, token=lease.token)
            if 200 <= status < 300 and isinstance(body, dict):
                break
            pending = (
                status == 409
                and isinstance(body, dict)
                and body.get("code") == "lease_close_pending"
            )
            if not pending:
                error = redact_sensitive(
                    body.get("error", "unknown error")
                    if isinstance(body, dict)
                    else "unknown error"
                )
                raise ProxyRequiredError(
                    f"proxy lease API rejected DELETE {path} "
                    f"(HTTP {status}): {error}"
                )
            close_error = str(body.get("close_error", ""))
            if close_error.startswith("provider byte accounting is uncertain"):
                logger.warning(
                    "lease %s closed with uncertain provider accounting; "
                    "filter retains the unproven tail as durable escrow",
                    lease.lease_id,
                )
                break
            if delay is None:
                raise ProxyRequiredError(
                    f"proxy lease API rejected DELETE {path} (HTTP 409): "
                    "lease close stayed pending after drain retries"
                )
            close_deadline = self.settlement_deadline_monotonic
            if close_deadline is None:
                close_deadline = self.request_deadline_monotonic
            if close_deadline is not None and delay >= close_deadline - self._monotonic():
                raise TrafficMeterError("Transfermarkt portion has no time for lease close retry")
            self._sleep(delay)
        try:
            return LeaseTrafficSnapshot.from_mapping(body)
        except (TypeError, ValueError) as exc:
            raise TrafficMeterError("invalid final proxy lease traffic counters") from exc

    @staticmethod
    def authenticated_proxy_url(lease: ProxyLease) -> str:
        """Build the proxy URL expected by proxy-filter's Basic auth path."""

        parsed = urlsplit(lease.proxy_url)
        host = parsed.hostname or ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        port = f":{parsed.port}" if parsed.port is not None else ""
        netloc = f"lease:{quote(lease.token, safe='')}@{host}{port}"
        return urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))


class TransfermarktHttpClient:
    """Lazy sticky ``tls_requests`` client with fail-closed proxy policy.

    One client/proxy is reused across a successful series.  A blocked,
    transport, schema, or 5xx attempt is recorded through
    :class:`ProxyManager`, the client is discarded, and the next retry rotates
    to another available proxy.  No unproxied client is ever constructed.
    """

    def __init__(
        self,
        *,
        proxy_manager=None,
        proxy: Optional[str] = None,
        lease_provider: Optional[Any] = None,
        traffic_ledger: Optional[SharedTrafficLedger] = None,
        retry_budget: Optional[int] = None,
        lease_metadata: Optional[Mapping[str, Any]] = None,
        lease_ttl_seconds: int = 300,
        cache: Optional[MutableMapping[str, Mapping[str, Any]]] = None,
        resume_squad_cache: bool = False,
        raw_store: Optional[RawResponseStore] = None,
        require_raw_store: Optional[bool] = None,
        rate_limiter=None,
        timeout_seconds: float = 12.0,
        circuit_failures: int = 5,
        circuit_reset_seconds: float = 120.0,
        client_factory: Optional[Callable[..., Any]] = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        random_fn: Callable[[], float] = random.random,
        time_fn: Callable[[], float] = time.time,
        monotonic_fn: Callable[[], float] = time.monotonic,
        request_deadline_monotonic: Optional[float] = None,
        attempt_ordinal_base: int = 0,
        max_web_requests_per_session: int = _DEFAULT_MAX_WEB_REQUESTS_PER_SESSION,
    ) -> None:
        if lease_provider is not None and (proxy_manager is not None or proxy):
            raise ValueError(
                "lease_provider is exclusive with unmanaged proxy configuration"
            )
        self._proxy_manager = proxy_manager
        self._explicit_proxy = proxy
        self._lease_provider = lease_provider
        if traffic_ledger is None:
            traffic_ledger = _ledger_from_provider_grant(
                metered=lease_provider is not None,
                retry_limit=retry_budget,
            )
        elif (
            retry_budget is not None
            and traffic_ledger.retry_limit != int(retry_budget)
        ):
            raise ValueError(
                "retry_budget differs from the shared traffic ledger limit"
            )
        self._traffic_ledger = traffic_ledger
        self._lease_metadata = dict(lease_metadata or {})
        if type(attempt_ordinal_base) is not int or attempt_ordinal_base < 0:
            raise ValueError("attempt_ordinal_base must be a non-negative int")
        self._attempt_ordinal_base = attempt_ordinal_base
        self._lease_ttl_seconds = max(1, int(lease_ttl_seconds))
        self._lease: Optional[ProxyLease] = None
        self._lease_provider_bytes = 0
        self._lease_acquired_at: Optional[float] = None
        self._cache = cache
        self._resume_squad_cache = bool(resume_squad_cache)
        if require_raw_store is None:
            require_raw_store = os.environ.get(
                "TRANSFERMARKT_REQUIRE_RAW_STORE", "false"
            ).strip().lower() in {"1", "true", "yes", "on"}
        if raw_store is None:
            raw_store = RawResponseStore.from_env(optional=not require_raw_store)
        self._raw_store = raw_store
        self._require_raw_store = bool(require_raw_store)
        if self._require_raw_store and self._raw_store is None:
            raise RawStoreError("Transfermarkt raw store is required")
        self._raw_captures: dict[str, RawCaptureRecord] = {}
        self._raw_attempt_envelopes: dict[str, RawAttemptEnvelopeRecord] = {}
        self._recent_verified_bodies: dict[str, bytes] = {}
        self._cache_sources: dict[str, RawAttemptEnvelopeRecord] = {}
        self._rate_limiter = rate_limiter
        self.timeout_seconds = float(timeout_seconds)
        self._circuit_failures = int(circuit_failures)
        self._circuit_reset_seconds = max(0.0, float(circuit_reset_seconds))
        self._client_factory = client_factory
        self._sleep = sleep_fn
        self._random = random_fn
        self._time = time_fn
        self._monotonic = monotonic_fn
        if request_deadline_monotonic is not None and not math.isfinite(float(request_deadline_monotonic)):
            raise ValueError("request_deadline_monotonic must be finite")
        self._request_deadline_monotonic = float(request_deadline_monotonic) if request_deadline_monotonic is not None else None
        if isinstance(self._lease_provider, ProxyFilterLeaseProvider) and request_deadline_monotonic is not None:
            existing = self._lease_provider.request_deadline_monotonic
            self._lease_provider.request_deadline_monotonic = min(existing, request_deadline_monotonic) if existing is not None else request_deadline_monotonic
            self._lease_provider._monotonic = monotonic_fn

        self._client = None
        self._session_id: Optional[str] = None
        self._session_headers: Optional[Dict[str, str]] = None
        self._max_web_requests_per_session = max(1, int(max_web_requests_per_session))
        self._requests_by_session: Dict[str, int] = {}
        self._proxy_obj = None
        self._avoid_proxy_key: Optional[str] = None
        self._avoid_explicit_proxy = False
        self._consecutive_endpoint_failures = 0
        self._circuit_open = False
        self._circuit_opened_at: Optional[float] = None

        self._request_attempt_budget: Optional[int] = None
        self._decoded_body_budget: Optional[int] = None
        self._cycle_decoded_body_budget: Optional[int] = None
        self._budget_exhausted = False

        self._attempts = 0
        self._successful_attempts = 0
        self._failed_attempts = 0
        self._retries = 0
        self._decoded_body_bytes = 0
        self._estimated_wire_bytes = 0
        self._wire_known_responses = 0
        self._wire_unknown_responses = 0
        self._provider_up_bytes = 0
        self._provider_down_bytes = 0
        self._provider_metering_available = lease_provider is not None
        self._cache_hits = 0
        self._duration_seconds = 0.0
        self._status_counts: Dict[str, int] = defaultdict(int)
        self._by_label: Dict[str, Dict[str, Any]] = {}
        self._bytes_by_host: Dict[str, int] = defaultdict(int)

    # ------------------------------------------------------------------
    # Budget lifecycle
    # ------------------------------------------------------------------

    def set_decoded_body_budget(self, decoded_body_bytes: int) -> None:
        """Set an operation byte ceiling relative to traffic already consumed."""

        self._decoded_body_budget = self._decoded_body_bytes + max(
            0, int(decoded_body_bytes),
        )

    def set_cycle_decoded_body_budget(self, decoded_body_bytes: int) -> None:
        """Set an independent run-wide byte ceiling.

        Operation scopes are reset by the scraper before each phase.  The
        cycle ceiling deliberately is not, so a sequence of individually
        valid phases cannot exceed the shared paid-traffic budget.
        """

        self._cycle_decoded_body_budget = self._decoded_body_bytes + max(
            0, int(decoded_body_bytes),
        )

    @property
    def traffic_ledger(self) -> SharedTrafficLedger:
        """Read-only access to the run traffic ledger for run summaries."""
        return self._traffic_ledger

    def begin_request_scope(
        self,
        *,
        request_attempt_budget: int,
    ) -> None:
        """Set a hard attempt ceiling relative to traffic already consumed."""

        self._request_attempt_budget = self._attempts + max(
            0, int(request_attempt_budget),
        )

    def _check_request_budget(self) -> None:
        if (
            self._request_attempt_budget is not None
            and self._attempts >= self._request_attempt_budget
        ):
            self._budget_exhausted = True
            self.close()
            raise TrafficBudgetExceeded(
                "Transfermarkt request-attempt budget exhausted "
                f"({self._attempts}/{self._request_attempt_budget})"
            )

    def _check_decoded_budget(self, *, before_request: bool = False) -> None:
        limits = [
            ("operation", self._decoded_body_budget),
            ("cycle", self._cycle_decoded_body_budget),
        ]
        for scope, limit in limits:
            if limit is None:
                continue
            # A response is accounted only after it arrives, so cap+1 is
            # detected immediately post-response.  Once the counter is
            # exactly at the cap, the next request is rejected before I/O;
            # this is the no-N+1 guarantee.
            exhausted = (
                self._decoded_body_bytes >= limit
                if before_request
                else self._decoded_body_bytes > limit
            )
            if not exhausted:
                continue
            self._budget_exhausted = True
            self.close()
            raise TrafficBudgetExceeded(
                "Transfermarkt decoded-body budget exhausted "
                f"(scope={scope}; {self._decoded_body_bytes}/{limit} bytes)"
            )

    def _check_provider_budget(self, *, retry: bool) -> None:
        if self._lease_provider is None:
            return
        try:
            self._traffic_ledger.ensure_request_allowed(retry=retry)
        except TrafficBudgetExceeded:
            self._budget_exhausted = True
            self.close()
            raise

    def _consume_source_request_permit(
        self,
        *,
        url: str,
        label: str,
        context: Mapping[str, Any],
    ) -> None:
        if self._lease_provider is None:
            return
        metadata = dict(self._lease_metadata)
        ordinal = self._capture_attempt_ordinal()
        request_id = hashlib.sha256(
            json.dumps(
                {
                    "cycle_id": context.get("cycle_id") or metadata.get("run_id"),
                    "scope_id": context.get("scope_id")
                    or context.get("scope")
                    or metadata.get("scope"),
                    "label": label,
                    "url": url,
                    "lease_id": (
                        self._lease.lease_id if self._lease is not None else None
                    ),
                    "attempt_ordinal": ordinal,
                },
                sort_keys=True,
                separators=(",", ":"),
                default=str,
            ).encode("utf-8")
        ).hexdigest()
        try:
            options = {}
            if self._request_deadline_monotonic is not None:
                self._request_timeout()
                options["max_wait_seconds"] = min(
                    TRANSFERMARKT_REQUEST_PERMIT_MAX_WAIT_SECONDS,
                    self._request_deadline_monotonic - self._monotonic()
                    - CURRENT_PORTION_SETTLE_SECONDS - CURRENT_PORTION_MIN_REQUEST_SECONDS,
                )
            # A gateway that paces its API origin and its site apart is told
            # which one this is; an adapter with the site-wide signature is
            # called exactly as before.
            permit_host = self._permit_host(url)
            if permit_host is not None and _takes_permit_host(
                getattr(self._lease_provider, 'acquire_request_permit', None)
            ):
                options["host"] = permit_host
            while True:
                try:
                    self._lease_provider.acquire_request_permit(
                        metadata=metadata,
                        request_id=request_id,
                        **options,
                    )
                    break
                except SourceStreamPaused as exc:
                    if self._request_deadline_monotonic is None:
                        raise
                    delay = max(0.0, exc.resume_at_epoch - self._time()) + 0.1
                    remaining = (
                        self._request_deadline_monotonic - self._monotonic()
                        - CURRENT_PORTION_SETTLE_SECONDS - CURRENT_PORTION_MIN_REQUEST_SECONDS
                    )
                    if not math.isfinite(delay) or delay >= remaining:
                        raise
                    self._sleep(delay)
                    try:
                        self._request_timeout()
                    except CurrentPortionDeadlineExceeded:
                        raise exc
                    if self._lease_expiring() or (
                        self._lease is not None and self._lease.expires_at <= self._time()
                    ):
                        self._discard_client()
                        self._close_lease(label=label)
                        self._ensure_client(
                            url=url, label=label, context=context, retry=False,
                        )
                    options["max_wait_seconds"] = min(
                        TRANSFERMARKT_REQUEST_PERMIT_MAX_WAIT_SECONDS,
                        self._request_deadline_monotonic - self._monotonic()
                        - CURRENT_PORTION_SETTLE_SECONDS - CURRENT_PORTION_MIN_REQUEST_SECONDS,
                    )
        except (CurrentPortionDeadlineExceeded, LeaseConcurrencyLimited):
            raise
        except TrafficMeterError:
            raise
        except Exception as exc:  # provider adapters vary
            raise TrafficMeterError(
                "Transfermarkt request permit failed closed"
            ) from exc

    # ------------------------------------------------------------------
    # Client/proxy lifecycle
    # ------------------------------------------------------------------

    def _settle_probe(self):
        """Tell the gateway that its one probe reached the source and was heard.

        A refusal never comes here: the ordinary site feedback reports it and
        holds the source again.  The gateway's own wait ends the probe anyway,
        so a failed report costs time, never a request.
        """
        provider = self._lease_provider
        permit_id = getattr(provider, 'probe_permit_id', None)
        if not permit_id:
            return
        provider.probe_permit_id = None
        try:
            provider.report_probe_passed()
        except Exception as exc:  # noqa: BLE001 - control-plane feedback only
            logger.warning("could not report the source probe: %s", redact_sensitive(exc))

    def _report_site_block(self, status: int, *, challenge: bool):
        report = getattr(self._lease_provider, 'report_site_block', None)
        if callable(report):
            report(status=status, challenge=challenge)

    def _report_waf_refusal(self, status: int, *, challenge: bool, host: Optional[str]) -> bool:
        """Report an answer the WAF gave this exit; True when the source itself is held.

        One challenged exit is quarantined by the gateway while the source
        keeps serving through another, so another attempt may be worth its
        permit.  A provider without exit reports says nothing about the
        source, and the caller keeps its ordinary bounded ladder.
        """
        report = getattr(self._lease_provider, 'report_exit_refusal', None)
        if not callable(report):
            self._report_site_block(status, challenge=challenge)
            return False
        result = report(status=status, challenge=challenge, host=host)
        return bool(result.get('source_stopped', challenge))

    def _new_tls_client(self, proxy_url: str):
        # wrapper-tls-requests 1.2.5 overwrites its per-client uuid with
        # ``session_id=None`` unless one is passed, so every request opened
        # a fresh TLS tunnel (#1388).  One explicit id per client keeps the
        # connection alive for the life of the lease; a new client (new
        # exit/lease) gets a new id and ``close()`` destroys exactly it.
        self._session_id = uuid.uuid4().hex
        headers = dict(DEFAULT_HEADERS)
        identifier = 'chrome_133'
        if self._lease is not None and self._lease.stream_id:
            from .streams import browser_profile
            identifier, version = browser_profile(self._lease.stream_id)
            headers['User-Agent'] = headers['User-Agent'].replace('Chrome/133.', f'Chrome/{version}.')
            headers['Sec-CH-UA'] = headers['Sec-CH-UA'].replace('v="133"', f'v="{version}"')
        self._session_headers = dict(headers)
        if self._client_factory is not None:
            return self._client_factory(
                proxy=proxy_url,
                headers=headers,
                client_identifier=identifier,
                session_id=self._session_id,
            )
        import tls_requests

        return tls_requests.Client(
            proxy=_tls_requests_compatible_proxy_url(proxy_url),
            headers=headers,
            client_identifier=identifier,
            session_id=self._session_id,
        )

    def _ensure_client(
        self,
        *,
        url: str,
        label: str,
        context: Mapping[str, Any],
        retry: bool,
    ):
        if self._client is not None:
            return self._client, self._proxy_obj

        proxy_obj = None
        proxy_url = None
        if self._lease_provider is not None:
            self._check_provider_budget(retry=retry)
            metadata = dict(self._lease_metadata)
            metadata.setdefault("canonical_url", url)
            metadata.setdefault("entity", label)
            metadata.update({
                key: value for key, value in context.items()
                if key in ("scope", "map_index", "try_number")
                and value is not None
            })
            remaining = self._traffic_ledger.remaining_hard_bytes
            if remaining <= 0:
                raise TrafficBudgetExceeded(
                    "Transfermarkt provider hard byte budget exhausted"
                )
            if self._request_deadline_monotonic is not None:
                # #2068: a lease that outlives the portion holds the single
                # current stream until the gateway reaper expires it.
                portion_left = self._request_deadline_monotonic - self._monotonic()
                if portion_left - CURRENT_PORTION_SETTLE_SECONDS <= CURRENT_PORTION_MIN_REQUEST_SECONDS:
                    raise CurrentPortionDeadlineExceeded("Transfermarkt lease acquire reached portion tail")
                ttl_seconds = min(self._lease_ttl_seconds, max(1, int(portion_left)))
            else:
                ttl_seconds = self._lease_ttl_seconds
            self._lease_acquired_at = self._time()
            self._lease_provider_bytes = 0
            self._lease = self._lease_provider.acquire(
                max_bytes=min(remaining, SCOPE_HARD_PROVIDER_BYTE_CAP),
                ttl_seconds=ttl_seconds,
                metadata=metadata,
            )
            if self._lease.stream_id:
                self._lease_metadata['stream_id'] = self._lease.stream_id
            self._lease_metadata['scope'] = str(metadata.get('scope') or metadata.get('scope_id') or '')
            if self._lease.max_bytes > min(remaining, SCOPE_HARD_PROVIDER_BYTE_CAP):
                lease = self._lease
                self._lease = None
                try:
                    self._lease_provider.close(lease)
                finally:
                    raise TrafficMeterError(
                        "proxy lease exceeds the shared remaining byte budget or per-lease cap"
                    )
            proxy_url = self._lease_provider.authenticated_proxy_url(self._lease)
        elif self._proxy_manager is not None:
            # Random pools may hand back the just-blocked proxy.  Probe a
            # bounded number of selections so a retry really rotates when an
            # alternative exists.
            selections = max(1, int(self._proxy_manager.total_count) * 2)
            for _ in range(selections):
                candidate = self._proxy_manager.get_proxy()
                if candidate is None:
                    break
                key = f"{candidate.host}:{candidate.port}"
                proxy_obj = candidate
                if key != self._avoid_proxy_key:
                    break
            if (
                proxy_obj is not None
                and f"{proxy_obj.host}:{proxy_obj.port}" == self._avoid_proxy_key
            ):
                # Guarantee avoidance even when a random/custom selector keeps
                # returning the same failed proxy.
                best_getter = getattr(self._proxy_manager, 'get_best_proxies', None)
                alternatives = (
                    best_getter(limit=int(self._proxy_manager.total_count))
                    if callable(best_getter) else []
                )
                proxy_obj = next(
                    (
                        candidate for candidate in alternatives
                        if f"{candidate.host}:{candidate.port}" != self._avoid_proxy_key
                    ),
                    None,
                )
            if proxy_obj is not None:
                proxy_url = proxy_obj.url
        elif self._explicit_proxy:
            if not self._avoid_explicit_proxy:
                proxy_url = self._explicit_proxy

        if not proxy_url:
            raise ProxyRequiredError(
                "Transfermarkt requires a residential proxy; the configured "
                "pool is missing, empty, or all proxies are banned"
            )

        # Preserve the selected proxy when TLS client construction itself
        # fails so the caller can account/penalise/avoid it safely.
        self._proxy_obj = proxy_obj
        self._client = self._new_tls_client(proxy_url)
        return self._client, self._proxy_obj

    def _lease_expiring(self) -> bool:
        # A lease granted shorter than twice the margin (the gateway clamps
        # expiry to the approval window; the DAG allows 60..119 s TTLs) is
        # never rotated early: its replacement would be no longer, so every
        # request would cost an extra acquire + close for nothing.
        if self._lease is None or self._lease_acquired_at is None:
            return False
        granted = self._lease.expires_at - self._lease_acquired_at
        remaining = self._lease.expires_at - self._time()
        return (
            granted >= 2 * _LEASE_RENEW_BEFORE_SECONDS
            and remaining < _LEASE_RENEW_BEFORE_SECONDS
        )

    def _lease_near_byte_cap(self) -> bool:
        # Discovery's run budget can span several gateway leases. Rotate
        # before a bounded lease runs dry, keeping the run ledger intact.
        # Do not rotate the final lease when it already covers the remaining
        # run budget: that cannot buy additional headroom.
        if self._lease is None:
            return False
        remaining = self._lease.max_bytes - self._lease_provider_bytes
        return (
            remaining <= PROVIDER_GRANT_SOFT_MARGIN_BYTES
            and self._traffic_ledger.remaining_hard_bytes > remaining
        )

    @staticmethod
    def _is_ceapi_xhr_url(url: str) -> bool:
        parsed = urlsplit(url)
        host = (parsed.hostname or "").lower()
        return (
            bool(host)
            and host != "tmapi.transfermarkt.technology"
            and parsed.path.startswith("/ceapi/")
        )

    def _request_headers(self, url: str) -> Optional[Dict[str, str]]:
        if not self._is_ceapi_xhr_url(url):
            return None
        parsed = urlsplit(url)
        headers = dict(self._session_headers or DEFAULT_HEADERS)
        headers.pop("Upgrade-Insecure-Requests", None)
        scheme = parsed.scheme or "https"
        netloc = parsed.netloc or "www.transfermarkt.com"
        headers.update({
            "Accept": "application/json, text/plain, */*",
            "Referer": f"{scheme}://{netloc}/",
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-origin",
        })
        return headers

    def _web_session_near_request_cap(self, url: str) -> bool:
        if self._lease is None or self._session_id is None:
            return False
        host = (urlsplit(url).hostname or "").lower()
        if host == "tmapi.transfermarkt.technology":
            return False
        if self._traffic_ledger.remaining_hard_bytes <= 0:
            return False
        return (
            self._requests_by_session.get(self._session_id, 0)
            >= self._max_web_requests_per_session
        )

    def _has_alternate_proxy(self, proxy_obj) -> bool:
        if self._lease_provider is not None:
            return self._traffic_ledger.remaining_hard_bytes > 0
        return (
            proxy_obj is not None
            and self._proxy_manager is not None
            and self._proxy_manager.available_count >= 2
        )

    def _avoid_on_next_client(self, proxy_obj) -> None:
        if proxy_obj is None:
            if self._explicit_proxy:
                self._avoid_explicit_proxy = True
        else:
            self._avoid_proxy_key = f"{proxy_obj.host}:{proxy_obj.port}"

    def _clear_failed_proxy_avoidance(self) -> None:
        self._avoid_proxy_key = None
        self._avoid_explicit_proxy = False

    def _discard_client(self) -> None:
        client = self._client
        self._client = None
        self._session_id = None
        self._session_headers = None
        self._proxy_obj = None
        if client is not None:
            try:
                client.close()
            except Exception:  # noqa: BLE001 - cleanup must not mask outcome
                pass

    def _observe_lease_snapshot(
        self,
        snapshot: LeaseTrafficSnapshot,
    ) -> tuple[int, int]:
        if self._lease is None:
            return 0, 0
        delta_up, delta_down = self._traffic_ledger.observe_lease(
            self._lease.lease_id, snapshot,
        )
        self._lease_provider_bytes = snapshot.provider_bytes
        self._provider_up_bytes += delta_up
        self._provider_down_bytes += delta_down
        return delta_up, delta_down

    def _read_lease_delta(self) -> tuple[int, int]:
        if self._lease_provider is None or self._lease is None:
            return 0, 0
        try:
            snapshot = self._lease_provider.stats(self._lease)
            return self._observe_lease_snapshot(snapshot)
        except (TrafficBudgetExceeded, TrafficMeterError):
            raise
        except Exception as exc:  # noqa: BLE001 - injected adapter boundary
            raise TrafficMeterError(
                f"could not read paid proxy counters: {redact_sensitive(exc)}"
            ) from exc

    def _close_lease(self, *, label: str) -> None:
        lease = self._lease
        if self._lease_provider is None or lease is None:
            return
        try:
            snapshot = self._lease_provider.close(lease)
            delta_up, delta_down = self._observe_lease_snapshot(snapshot)
            if delta_up or delta_down:
                self._traffic_ledger.record_unattributed_provider(
                    entity=label,
                    provider_up_bytes=delta_up,
                    provider_down_bytes=delta_down,
                )
        finally:
            self._lease = None

    def _discard_failed_transport(self, *, label: str) -> None:
        self._discard_client()
        if self._lease_provider is not None:
            self._close_lease(label=label)

    def close(self) -> None:
        self._discard_client()
        self._recent_verified_bodies.clear()
        try:
            self._close_lease(label="lease_close")
        finally:
            if self._lease_provider is not None and hasattr(self._lease_provider, "close_session"):
                self._lease_provider.close_session()

    def _record_proxy(
        self,
        *,
        proxy_obj,
        success: bool,
        error_type: Optional[str],
        elapsed: float,
    ) -> None:
        if self._proxy_manager is not None and proxy_obj is not None:
            self._proxy_manager.record_result(
                proxy_obj,
                success=success,
                error_type=error_type,
                response_time=elapsed,
            )

    # ------------------------------------------------------------------
    # Traffic telemetry
    # ------------------------------------------------------------------

    def _label_stats(self, label: str) -> Dict[str, Any]:
        if label not in self._by_label:
            self._by_label[label] = {
                "attempts": 0,
                "requests": 0,
                "successes": 0,
                "failures": 0,
                "retries": 0,
                "cache_hits": 0,
                "duration_seconds": 0.0,
                "decoded_response_body_bytes": 0,
                "wire_response_bytes": 0,
                "provider_up_bytes": 0,
                "provider_down_bytes": 0,
                "provider_metered_bytes": 0,
                "status_counts": {},
            }
        return self._by_label[label]

    def _record_attempt(
        self,
        *,
        label: str,
        status_code: int,
        decoded_bytes: int,
        wire_bytes: Optional[int],
        provider_up_bytes: int,
        provider_down_bytes: int,
        host: str,
        success: bool,
        retry: bool,
        duration_seconds: float,
    ) -> None:
        self._attempts += 1
        self._decoded_body_bytes += decoded_bytes
        self._bytes_by_host[host] += decoded_bytes
        key = str(status_code)
        self._status_counts[key] += 1
        if success:
            self._successful_attempts += 1
        else:
            self._failed_attempts += 1
        if retry:
            self._retries += 1
        self._duration_seconds += max(0.0, float(duration_seconds))
        if wire_bytes is None:
            self._wire_unknown_responses += 1
        else:
            self._wire_known_responses += 1
            self._estimated_wire_bytes += wire_bytes

        stats = self._label_stats(label)
        stats["attempts"] += 1
        stats["requests"] += 1
        stats["decoded_response_body_bytes"] += decoded_bytes
        stats["wire_response_bytes"] += max(0, int(provider_down_bytes))
        stats["provider_up_bytes"] += max(0, int(provider_up_bytes))
        stats["provider_down_bytes"] += max(0, int(provider_down_bytes))
        stats["provider_metered_bytes"] += max(
            0, int(provider_up_bytes) + int(provider_down_bytes),
        )
        stats["duration_seconds"] += max(0.0, float(duration_seconds))
        stats["successes" if success else "failures"] += 1
        if retry:
            stats["retries"] += 1
        label_statuses = stats["status_counts"]
        label_statuses[key] = label_statuses.get(key, 0) + 1

        self._traffic_ledger.record_attempt(
            entity=label,
            decoded_bytes=decoded_bytes,
            provider_up_bytes=provider_up_bytes,
            provider_down_bytes=provider_down_bytes,
            retry=retry,
            duration_seconds=duration_seconds,
        )

        self._check_decoded_budget()

    def _record_cache_hit(self, *, label: str, duration_seconds: float) -> None:
        self._cache_hits += 1
        self._duration_seconds += max(0.0, float(duration_seconds))
        stats = self._label_stats(label)
        stats["cache_hits"] += 1
        stats["duration_seconds"] += max(0.0, float(duration_seconds))
        self._traffic_ledger.record_cache_hit(
            entity=label, duration_seconds=duration_seconds,
        )

    def _record_duration_overhead(
        self,
        *,
        label: str,
        duration_seconds: float,
    ) -> None:
        duration = max(0.0, float(duration_seconds))
        if not duration:
            return
        self._duration_seconds += duration
        self._label_stats(label)["duration_seconds"] += duration
        self._traffic_ledger.record_duration_overhead(
            entity=label, duration_seconds=duration,
        )

    @staticmethod
    def _response_bytes(resp) -> bytes:
        try:
            content = resp.content
            if isinstance(content, bytes):
                return content
            if isinstance(content, bytearray):
                return bytes(content)
        except Exception:  # noqa: BLE001 - telemetry fallback below
            pass
        try:
            return str(resp.text or "").encode("utf-8", errors="replace")
        except Exception:  # noqa: BLE001
            return b""

    @staticmethod
    def _content_length(resp) -> Optional[int]:
        try:
            raw = resp.headers.get("Content-Length")
            value = int(raw)
            return value if value >= 0 else None
        except (AttributeError, TypeError, ValueError):
            return None

    @staticmethod
    def _decode_body(body: bytes, *, as_json: bool) -> Any:
        """Parse only bytes that have passed raw-store verification."""

        if as_json:
            from scrapers.transfermarkt.sections import parse_json_integer

            return json.loads(body.decode("utf-8-sig", errors="strict"), parse_int=parse_json_integer)
        return body.decode("utf-8", errors="replace")

    def _capture_attempt_ordinal(self) -> int:
        # #2403: the Airflow try number is supplied explicitly by the portion
        # runner instead of AIRFLOW_CTX_TRY_NUMBER; the base keeps ordinal
        # spaces of separate task tries disjoint.
        return self._attempt_ordinal_base + self._attempts + 1

    def _raw_attempt_identity(
        self,
        *,
        label: str,
        context: Mapping[str, Any],
    ) -> tuple[str, str]:
        # #2403: portion identity is explicit context, never the environment.
        # The donor runners already pass cycle_id in context and run_id in
        # lease_metadata, so behaviour is unchanged for them.
        cycle_id = str(
            context.get("cycle_id")
            or self._lease_metadata.get("run_id")
            or "manual"
        )
        scope_id = str(
            context.get("scope_id")
            or context.get("scope")
            or self._lease_metadata.get("scope")
            or "global"
        )
        return cycle_id, scope_id

    def pop_verified_capture(
        self, capture_id: str
    ) -> Optional[tuple[bytes, RawCaptureRecord]]:
        """Return and evict a just-committed verified capture body to avoid re-reading S3."""
        body = self._recent_verified_bodies.pop(capture_id, None)
        record = self._raw_captures.get(capture_id)
        if body is None or record is None:
            return None
        return body, record

    def _commit_raw_response(
        self,
        *,
        url: str,
        body: bytes,
        status_code: int,
        headers: Mapping[str, Any],
        label: str,
        context: Mapping[str, Any],
    ) -> tuple[
        bytes,
        RawCaptureRecord | None,
        RawAttemptEnvelopeRecord | None,
    ]:
        """Commit capture and response envelope before parser-visible bytes."""

        if self._raw_store is None:
            if self._require_raw_store:
                raise RawStoreError("Transfermarkt raw store is required")
            return body, None, None
        cycle_id, scope_id = self._raw_attempt_identity(
            label=label, context=context,
        )
        try:
            record = self._raw_store.store_attempt(
                url=url,
                body=body,
                status_code=status_code,
                headers=headers,
                fetched_at=None,
                cycle_id=cycle_id,
                scope_id=scope_id,
                endpoint=label,
                attempt=self._capture_attempt_ordinal(),
            )
            if isinstance(self._raw_store, RawResponseStore):
                # store_attempt and store_response_envelope already verified
                # read-after-write bytes for each immutable object exactly once.
                verified = body
                envelope = self._raw_store.store_response_envelope(
                    record, verified_capture=True
                )
            else:
                verified, loaded = self._raw_store.load_capture(record.capture_id)
                if loaded != record or verified != body:
                    raise RawStoreError(
                        "Transfermarkt raw capture read-after-write drift"
                    )
                envelope = self._raw_store.store_response_envelope(record)
                verified_envelope = self._raw_store.load_attempt_envelope(
                    envelope.envelope_id
                )
                if verified_envelope != envelope:
                    raise RawStoreError(
                        "Transfermarkt response envelope read-after-write drift"
                    )
        except RawStoreError:
            raise
        except Exception as exc:  # object-store implementations vary
            raise RawStoreError(
                "Transfermarkt raw response commit failed closed"
            ) from exc
        self._raw_captures[record.capture_id] = record
        self._raw_attempt_envelopes[envelope.envelope_id] = envelope
        self._recent_verified_bodies[record.capture_id] = verified
        if len(self._recent_verified_bodies) > 32:
            self._recent_verified_bodies.pop(next(iter(self._recent_verified_bodies)))
        return verified, record, envelope

    def _commit_transport_error(
        self,
        *,
        url: str,
        label: str,
        context: Mapping[str, Any],
        error_kind: str,
        exception: Exception,
    ) -> RawAttemptEnvelopeRecord | None:
        """Persist a safe body-free envelope before any paid retry."""

        if self._raw_store is None:
            if self._require_raw_store:
                raise RawStoreError("Transfermarkt raw store is required")
            return None
        cycle_id, scope_id = self._raw_attempt_identity(
            label=label, context=context,
        )
        error_type = type(exception).__name__
        if re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,127}", error_type) is None:
            error_type = "Exception"
        try:
            envelope = self._raw_store.store_transport_error(
                url=url,
                fetched_at=None,
                cycle_id=cycle_id,
                scope_id=scope_id,
                endpoint=label,
                attempt=self._capture_attempt_ordinal(),
                error_kind=error_kind,
                error_type=error_type,
            )
            verified = self._raw_store.load_attempt_envelope(
                envelope.envelope_id
            )
            if verified != envelope:
                raise RawStoreError(
                    "Transfermarkt transport envelope read-after-write drift"
                )
        except RawStoreError:
            raise
        except Exception as exc:  # object-store implementations vary
            raise RawStoreError(
                "Transfermarkt raw transport commit failed closed"
            ) from exc
        self._raw_attempt_envelopes[envelope.envelope_id] = envelope
        return envelope

    @staticmethod
    def _transport_error_kind(exc: Exception) -> str:
        rendered = f"{type(exc).__name__} {exc}".lower()
        if "timeout" in rendered or "timed out" in rendered:
            return "timeout"
        if any(token in rendered for token in ("dns", "gaierror", "name resolution")):
            return "dns"
        if any(token in rendered for token in ("ssl", "tls", "certificate")):
            return "tls"
        if isinstance(exc, ProxyRequiredError):
            return "proxy"
        return "connection"

    def _raw_lineage(
        self,
        record: RawCaptureRecord | None,
        *,
        final_envelope: RawAttemptEnvelopeRecord | None = None,
        envelopes: tuple[RawAttemptEnvelopeRecord, ...] = (),
    ) -> dict[str, Any]:
        envelope_ids = tuple(item.envelope_id for item in envelopes)
        final_envelope_id = (
            final_envelope.envelope_id if final_envelope is not None else None
        )
        if record is None:
            return {
                "raw_capture_id": None,
                "raw_body_hash": None,
                "raw_uri": None,
                "raw_fetched_at": None,
                "raw_attempt_envelope_id": final_envelope_id,
                "raw_attempt_envelope_ids": envelope_ids,
            }
        assert self._raw_store is not None
        return {
            "raw_capture_id": record.capture_id,
            "raw_body_hash": record.content_hash,
            "raw_uri": record.raw_uri,
            "raw_fetched_at": record.fetched_at,
            "raw_attempt_envelope_id": final_envelope_id,
            "raw_attempt_envelope_ids": envelope_ids,
        }

    def get_raw_capture_records(self) -> tuple[dict[str, Any], ...]:
        """Return deterministic metadata for every response seen this run."""

        response_envelopes = {
            record.capture_id: record
            for record in (*self._cache_sources.values(), *self._raw_attempt_envelopes.values())
            if record.capture_id is not None
        }
        return tuple(
            {
                **asdict(record),
                **self._raw_lineage(
                    record,
                    final_envelope=response_envelopes.get(record.capture_id),
                    envelopes=(response_envelopes[record.capture_id],)
                    if record.capture_id in response_envelopes else (),
                ),
            }
            for _, record in sorted(self._raw_captures.items())
        )

    def get_raw_attempt_records(self) -> tuple[dict[str, Any], ...]:
        """Return verified response and transport envelopes for run evidence."""

        return tuple(
            asdict(record)
            for _, record in sorted(self._raw_attempt_envelopes.items())
        )

    def get_cache_source_records(self) -> tuple[dict[str, Any], ...]:
        """Prior-cycle evidence used as input, never a new physical attempt."""
        return tuple(asdict(record) for _, record in sorted(self._cache_sources.items()))

    @staticmethod
    def _host(url: str) -> str:
        from urllib.parse import urlsplit

        return urlsplit(url).netloc or url

    @staticmethod
    def _permit_host(url: str) -> Optional[str]:
        """The origin a permit is asked for; None when the URL names none."""
        try:
            return (urlsplit(url).hostname or '').strip().lower() or None
        except ValueError:
            return None

    def get_traffic_stats(self) -> Dict[str, Any]:
        """Return decoded bytes plus explicitly labelled wire estimate."""

        if self._wire_unknown_responses:
            estimated_wire: Optional[int] = None
        else:
            estimated_wire = self._estimated_wire_bytes
        by_host = sorted(self._bytes_by_host.items(), key=lambda item: -item[1])
        circuit_state = "open" if self._circuit_open else "closed"
        by_label: Dict[str, Dict[str, Any]] = {}
        for label, raw in self._by_label.items():
            item = dict(raw)
            denominator = item["requests"] + item["cache_hits"]
            item["cache_hit_rate"] = (
                item["cache_hits"] / denominator if denominator else 0.0
            )
            item["duration_seconds"] = round(item["duration_seconds"], 6)
            if not self._provider_metering_available:
                item["wire_response_bytes"] = None
                item["provider_up_bytes"] = None
                item["provider_down_bytes"] = None
                item["provider_metered_bytes"] = None
            by_label[label] = item
        total_operations = self._attempts + self._cache_hits
        provider_total = self._provider_up_bytes + self._provider_down_bytes
        shared_ledger = self._traffic_ledger.snapshot()
        return {
            "decoded_response_body_bytes": self._decoded_body_bytes,
            "decoded_response_body_mb": round(
                self._decoded_body_bytes / 1024 / 1024, 4,
            ),
            # Compatibility alias used by the existing traffic guard.  It is
            # decoded response-body traffic, not claimed provider billing.
            "proxy_response_bytes": self._decoded_body_bytes,
            "proxy_response_mb": round(self._decoded_body_bytes / 1024 / 1024, 4),
            "estimated_wire_response_bytes": estimated_wire,
            "estimated_wire_response_mb": (
                round(estimated_wire / 1024 / 1024, 4)
                if estimated_wire is not None else None
            ),
            "estimated_wire_known_responses": self._wire_known_responses,
            "estimated_wire_unknown_responses": self._wire_unknown_responses,
            "wire_response_bytes": (
                self._provider_down_bytes
                if self._provider_metering_available else None
            ),
            "provider_up_bytes": (
                self._provider_up_bytes
                if self._provider_metering_available else None
            ),
            "provider_down_bytes": (
                self._provider_down_bytes
                if self._provider_metering_available else None
            ),
            "provider_metered_bytes": (
                provider_total if self._provider_metering_available else None
            ),
            "provider_metering_available": self._provider_metering_available,
            "requests_per_session": _requests_per_session(
                self._requests_by_session.values()
            ),
            "network_fetches": self._attempts,
            "request_attempts": self._attempts,
            "requests": self._attempts,
            "successful_attempts": self._successful_attempts,
            "failed_attempts": self._failed_attempts,
            "retries": self._retries,
            "cache_hits": self._cache_hits,
            "cache_hit_rate": (
                self._cache_hits / total_operations if total_operations else 0.0
            ),
            "duration_seconds": round(self._duration_seconds, 6),
            "status_counts": dict(sorted(self._status_counts.items())),
            "by_label": by_label,
            "budget_exhausted": self._budget_exhausted,
            "request_attempt_budget": self._request_attempt_budget,
            "decoded_body_budget_bytes": self._decoded_body_budget,
            "cycle_decoded_body_budget_bytes": self._cycle_decoded_body_budget,
            "hard_provider_byte_budget": shared_ledger[
                "hard_provider_byte_budget"
            ],
            "soft_provider_byte_stop": shared_ledger[
                "soft_provider_byte_stop"
            ],
            "shared_traffic_ledger": shared_ledger,
            "circuit_state": circuit_state,
            "circuit_breaker_state": circuit_state,
            "top_traffic_urls": [
                {
                    "url": host,
                    "bytes": nbytes,
                    "mb": round(nbytes / 1024 / 1024, 4),
                }
                for host, nbytes in by_host[:10]
            ],
        }

    # ------------------------------------------------------------------
    # Fetch policy
    # ------------------------------------------------------------------

    @staticmethod
    def _looks_like_html_challenge(text: str) -> bool:
        lower = text.lower()
        return any(marker in lower for marker in _CHALLENGE_MARKERS)

    @staticmethod
    def _looks_like_aws_waf_challenge(text: str) -> bool:
        lower = text.lower()
        return "awswaf.com" in lower and "challenge.js" in lower

    @staticmethod
    def _looks_like_json_challenge(payload: Any) -> bool:
        if not isinstance(payload, dict):
            return False
        error = payload.get("error")
        if not error:
            return False
        try:
            rendered = json.dumps(error, ensure_ascii=False).lower()
        except (TypeError, ValueError):
            rendered = str(error).lower()
        return "challenge" in rendered or "cloudflare" in rendered

    @staticmethod
    def _validator_problem(
        validator: Optional[Callable[[Any], Optional[str]]],
        value: Any,
    ) -> Optional[str]:
        """Run source validation without turning its bugs into proxy failures."""

        if validator is None:
            return None
        try:
            problem = validator(value)
        except Exception as exc:  # noqa: BLE001 - validator is caller supplied
            return redact_sensitive(
                f"validator raised {type(exc).__name__}: {exc}"
            )
        return redact_sensitive(problem) if problem else None

    def _backoff(self, attempt: int, *, waf_challenge: bool = False) -> None:
        if waf_challenge:
            delay = (
                _WAF_CHALLENGE_BACKOFF_SECONDS * (2 ** max(0, attempt - 1))
            ) + (_WAF_CHALLENGE_BACKOFF_JITTER_SECONDS * float(self._random()))
        else:
            delay = (0.5 * (2 ** max(0, attempt - 1))) + (0.25 * self._random())
        self._request_timeout(extra_seconds=delay)
        self._sleep(delay)

    def _request_timeout(self, *, extra_seconds: float = 0.0) -> float:
        if self._request_deadline_monotonic is None:
            return self.timeout_seconds
        remaining = self._request_deadline_monotonic - self._monotonic() - CURRENT_PORTION_SETTLE_SECONDS - extra_seconds
        if remaining <= CURRENT_PORTION_MIN_REQUEST_SECONDS:
            raise CurrentPortionDeadlineExceeded("Transfermarkt request reached portion tail; retain unfinished work")
        return min(self.timeout_seconds, remaining)

    def _finish(self, outcome: FetchOutcome[Any]) -> FetchOutcome[Any]:
        if outcome.is_success:
            self._consecutive_endpoint_failures = 0
        else:
            self._consecutive_endpoint_failures += 1
            if self._consecutive_endpoint_failures >= self._circuit_failures:
                self._circuit_open = True
                self._circuit_opened_at = self._time()
                self.close()
        return outcome

    def _circuit_admits_a_probe(self) -> bool:
        """Let one request through once the source has had time to recover.

        The source fails in waves.  A breaker that never reopens turns a wave
        into the end of the entity: every later page is refused without being
        tried, and a run that had paid for hundreds of pages dies holding them.
        A failed probe re-opens the breaker on its own, so a source that is
        still down costs one request per cooldown, not a retry storm.
        """
        if self._circuit_opened_at is None:
            return False
        if self._time() - self._circuit_opened_at < self._circuit_reset_seconds:
            return False
        self._circuit_open = False
        self._circuit_opened_at = None
        self._consecutive_endpoint_failures = self._circuit_failures - 1
        return True

    def _load_cached_outcome(
        self,
        cache_key: Optional[str],
        *,
        as_json: bool,
        label: str = 'endpoint',
        context: Optional[Mapping[str, Any]] = None,
        url: Optional[str] = None,
        cache_generation: Optional[str] = None,
    ) -> Optional[FetchOutcome[Any]]:
        if self._cache is None or not cache_key:
            return None
        raw = self._cache.get(cache_key)
        if not isinstance(raw, Mapping):
            return None
        # Check before raw replay or the verified 48-hour squad migration.
        if cache_generation is not None and raw.get("cache_generation") != cache_generation:
            return None
        try:
            expires_at = float(raw["expires_at"])
            resume_squad = self._resume_squad_cache and label == 'squad' and not as_json
            # Existing 24h entries migrate by their immutable response age.
            # No cache hit extends that age or rewrites a raw record.
            if expires_at <= self._time() and not resume_squad:
                self._cache.pop(cache_key, None)
                return None
            outcome_raw = raw["outcome"]
            if not isinstance(outcome_raw, Mapping):
                raise ValueError("cached outcome is not an object")
            checkpoint_version = int(outcome_raw.get("version", -1))
            outcome = FetchOutcome.from_checkpoint(outcome_raw)
            if (self._require_raw_store or resume_squad) and (
                not outcome.raw_capture_id or self._raw_store is None
            ):
                # Pre-raw caches are deliberately retired.  They cannot prove
                # where their decoded value came from.
                self._cache.pop(cache_key, None)
                return None
            if outcome.raw_capture_id and self._raw_store is not None:
                try:
                    body, record = self._raw_store.load_capture(
                        outcome.raw_capture_id
                    )
                    replayed = self._decode_body(body, as_json=as_json)
                    replay_hash = _payload_hash(replayed)
                    if replay_hash != outcome.payload_hash:
                        raise RawStoreError(
                            "cached Transfermarkt value differs from raw replay"
                        )
                    loaded_envelopes: list[RawAttemptEnvelopeRecord] = []
                    for envelope_id in outcome.raw_attempt_envelope_ids:
                        envelope = self._raw_store.load_attempt_envelope(envelope_id)
                        loaded_envelopes.append(envelope)
                    if not loaded_envelopes:
                        # #2403: v3 checkpoints retired with the demolished
                        # warehouse; a v4 outcome always carries its chain, so
                        # an empty chain is corruption, not a migration.
                        raise RawStoreError(
                            "cached outcome carries no raw attempt evidence"
                        )
                    if checkpoint_version == 4:
                        if len(loaded_envelopes) != outcome.attempts:
                            raise RawStoreError(
                                "cached raw attempt count differs from checkpoint"
                            )
                        first = loaded_envelopes[0]
                        previous_ordinal = -1
                        for envelope in loaded_envelopes:
                            if (
                                envelope.cycle_id != first.cycle_id
                                or envelope.scope_id != first.scope_id
                                or envelope.endpoint != first.endpoint
                                or envelope.url != first.url
                                or envelope.attempt <= previous_ordinal
                            ):
                                raise RawStoreError(
                                    "cached raw attempt chain identity/order drift"
                                )
                            previous_ordinal = envelope.attempt
                    expected_child_cycle, expected_scope = (
                        self._raw_attempt_identity(
                            label=label, context=context or {},
                        )
                    )
                    # DeepSeek round-1 review: identity is (cycle, scope). A
                    # run-shared lease_metadata run_id must not let one
                    # scope's capture serve as another scope's same-cycle
                    # evidence; the donor env encoded a per-scope child id.
                    prior_cycle = any(
                        envelope.cycle_id != expected_child_cycle
                        or envelope.scope_id != expected_scope
                        for envelope in loaded_envelopes
                    )
                    if resume_squad:
                        fetched_at = datetime.fromisoformat(record.fetched_at.replace('Z', '+00:00'))
                        age = self._time() - fetched_at.timestamp()
                        if (
                            expected_scope == 'global'
                            or fetched_at.utcoffset() is None
                            or not 0 <= age < CURRENT_SQUAD_CACHE_TTL_SECONDS
                            or record.scope_id != expected_scope
                            or record.url != cache_key
                            or record.url != url
                            or record.endpoint != 'squad'
                            or outcome.label != 'squad'
                            or record.status_code != 200
                            or any(
                                envelope.scope_id != record.scope_id
                                or envelope.url != record.url
                                or envelope.endpoint != record.endpoint
                                or envelope.cycle_id != record.cycle_id
                                for envelope in loaded_envelopes
                            )
                        ):
                            self._cache.pop(cache_key, None)
                            return None
                    if prior_cycle and not resume_squad and cache_generation is None:
                        # The URL-keyed cache may outlive one daily/backfill
                        # cycle.  Its bytes remain valid raw history, but they
                        # are not evidence for this exact physical attempt.
                        self._cache.pop(cache_key, None)
                        return None
                    final_envelope = loaded_envelopes[-1]
                    if (
                        final_envelope.outcome_kind != "response"
                        or final_envelope.capture_id != record.capture_id
                    ):
                        raise RawStoreError(
                            "cached final attempt envelope differs from raw capture"
                        )
                    self._raw_captures[record.capture_id] = record
                    evidence = self._cache_sources if prior_cycle else self._raw_attempt_envelopes
                    for envelope in loaded_envelopes:
                        evidence[envelope.envelope_id] = envelope
                    outcome = replace(
                        outcome,
                        value=replayed,
                        **self._raw_lineage(
                            record,
                            final_envelope=final_envelope,
                            envelopes=tuple(loaded_envelopes),
                        ),
                    )
                except RawStoreError:
                    raise
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise RawStoreError(
                        "cached Transfermarkt raw capture cannot be replayed"
                    ) from exc
                except Exception as exc:
                    raise RawStoreError(
                        "cached Transfermarkt raw evidence failed closed"
                    ) from exc
            return outcome
        except (KeyError, TypeError, ValueError):
            # A corrupt cache is an ordinary miss; it is never returned as an
            # authoritative source result or allowed to poison a checkpoint.
            self._cache.pop(cache_key, None)
            return None

    def _store_cached_outcome(
        self,
        *,
        cache_key: Optional[str],
        cache_ttl_seconds: Optional[float],
        outcome: FetchOutcome[Any],
        cache_generation: Optional[str] = None,
    ) -> None:
        if (
            self._cache is None
            or not cache_key
            or cache_ttl_seconds is None
            or float(cache_ttl_seconds) <= 0
            or not outcome.is_success
        ):
            return
        self._cache[cache_key] = {
            "cache_version": 1,
            "expires_at": self._time() + float(cache_ttl_seconds),
            "outcome": outcome.as_checkpoint(),
            **({"cache_generation": cache_generation} if cache_generation is not None else {}),
        }

    def fetch(
        self, url: str, *, as_json: bool, max_attempts: int = 6,
        label: str = "endpoint", context: Optional[Mapping[str, Any]] = None,
        validator: Optional[Callable[[Any], Optional[str]]] = None,
        cache_key: Optional[str] = None, cache_ttl_seconds: Optional[float] = None,
        max_405_attempts: Optional[int] = None, cache_generation: Optional[str] = None,
    ) -> FetchOutcome[Any]:
        """Fetch using optional portion admission and exact cache generation.

        A generation miss is checked before raw replay and 48-hour squad reuse.
        Callers supply a fresh signal generation or stable club generation for
        unfinished collection; omitting it preserves legacy cache behavior.
        """
        if cache_generation is not None and (not isinstance(cache_generation, str) or not cache_generation.strip()):
            raise ValueError("cache_generation must be a nonempty string")
        completed = False
        deadline_stop = False
        try:
            self._request_timeout()
            outcome = self._fetch(
                url, as_json=as_json, max_attempts=max_attempts, label=label,
                context=context, validator=validator, cache_key=cache_key,
                cache_ttl_seconds=cache_ttl_seconds, max_405_attempts=max_405_attempts,
                cache_generation=cache_generation,
            )
            completed = True
            return outcome
        except CurrentPortionDeadlineExceeded:
            deadline_stop = True
            raise
        finally:
            # Settle even if raw/control processing fails inside a bounded
            # portion. Keep legacy successful-fetch connection reuse intact.
            if deadline_stop or (self._request_deadline_monotonic is not None and not completed):
                self.close()

    def _fetch(
        self,
        url: str,
        *,
        as_json: bool,
        # Residential exits and the source itself answer 502/504 for a large
        # share of attempts; three tries lose a page outright often enough that
        # a scope dies without fetching anything. The run-wide retry ledger,
        # not this cap, is what actually bounds the paid traffic.
        max_attempts: int = 6,
        label: str = "endpoint",
        context: Optional[Mapping[str, Any]] = None,
        validator: Optional[Callable[[Any], Optional[str]]] = None,
        cache_key: Optional[str] = None,
        cache_ttl_seconds: Optional[float] = None,
        max_405_attempts: Optional[int] = None,
        cache_generation: Optional[str] = None,
    ) -> FetchOutcome[Any]:
        """Fetch one logical endpoint with bounded status-aware retries.

        ``max_405_attempts`` lowers the blocked-exit ladder for HTTP 405 only:
        discovery gives a 405 one more exit and then reports the page as
        unavailable instead of spending minutes on it (#1391).
        """

        context = dict(context or {})
        cache_started = self._monotonic()
        # The origin every permit and WAF answer of this endpoint belongs to.
        permit_host = self._permit_host(url)
        cached = self._load_cached_outcome(
            cache_key, as_json=as_json, label=label, context=context, url=url,
            cache_generation=cache_generation,
        )
        if cached is not None:
            duration = self._monotonic() - cache_started
            self._record_cache_hit(label=label, duration_seconds=duration)
            return cached.as_cache_hit(duration_seconds=duration)
        if self._circuit_open and not self._circuit_admits_a_probe():
            return FetchOutcome(
                status=FetchStatus.RETRY_EXHAUSTED,
                error=(
                    'in-run endpoint circuit is open after '
                    f'{self._circuit_failures} failures; it admits a probe '
                    f'after {self._circuit_reset_seconds:.0f}s'
                ),
                label=label,
                context=context,
            )

        attempts_cap = max(1, min(_MAX_FETCH_ATTEMPTS, int(max_attempts)))
        endpoint_started = self._monotonic()
        decoded_for_endpoint = 0
        wire_for_endpoint = 0
        provider_for_endpoint = 0
        attempt_duration_for_endpoint = 0.0
        endpoint_attempt_start = self._attempts
        last_status: Optional[int] = None
        last_error: Optional[str] = None
        terminal_status = FetchStatus.RETRY_EXHAUSTED
        last_raw_record: RawCaptureRecord | None = None
        last_attempt_envelope: RawAttemptEnvelopeRecord | None = None
        attempt_envelopes: list[RawAttemptEnvelopeRecord] = []

        for attempt in range(1, attempts_cap + 1):
            self._request_timeout()
            proxy_status = ""
            proxy_upstream_status = None
            waf_challenge_retry = False
            self._check_request_budget()
            self._check_decoded_budget(before_request=True)
            self._check_provider_budget(retry=attempt > 1)
            started = self._monotonic()
            proxy_obj = self._proxy_obj
            try:
                client, proxy_obj = self._ensure_client(
                    url=url, label=label, context=context, retry=attempt > 1,
                )
                if self._rate_limiter is not None:
                    if self._request_deadline_monotonic is None:
                        self._rate_limiter.acquire()
                    else:
                        remaining = self._request_deadline_monotonic - self._monotonic() - CURRENT_PORTION_SETTLE_SECONDS - CURRENT_PORTION_MIN_REQUEST_SECONDS
                        if not self._rate_limiter.acquire(timeout=max(0.0, remaining)):
                            raise CurrentPortionDeadlineExceeded("Transfermarkt limiter reached portion tail")
                self._request_timeout()
                self._consume_source_request_permit(
                    url=url,
                    label=label,
                    context=context,
                )
                client, proxy_obj = self._ensure_client(
                    url=url, label=label, context=context, retry=attempt > 1,
                )
                if (
                    self._lease_expiring()
                    or self._lease_near_byte_cap()
                    or self._web_session_near_request_cap(url)
                ):
                    # Planned rotation right before I/O: rate-limit and
                    # permit waits (up to 65 s) can outlast the lease
                    # remainder.  Permits are bound to the run and request,
                    # not to the lease.  A failed close/acquire here is
                    # retried like a transport failure, not a hard abort.
                    try:
                        self._discard_client()
                        self._close_lease(label=label)
                        client, proxy_obj = self._ensure_client(
                            url=url, label=label, context=context,
                            retry=attempt > 1,
                        )
                    except (TrafficBudgetExceeded, TrafficMeterError, CurrentPortionDeadlineExceeded,
                            LeaseConcurrencyLimited):
                        raise
                    except Exception as exc:  # noqa: BLE001 - adapter errors vary
                        raise LeaseRotationError(
                            "planned lease rotation failed: "
                            f"{redact_sensitive(exc)}"
                        ) from exc
                req_headers = self._request_headers(url)
                if (
                    req_headers is not None
                    and attempt == 1
                    and (self._rate_limiter is not None or self._lease_provider is not None)
                ):
                    jitter = _CEAPI_JITTER_MAX_SECONDS * float(self._random())
                    if jitter > 0.0:
                        self._request_timeout(extra_seconds=jitter)
                        self._sleep(jitter)
                request_kwargs: Dict[str, Any] = {"timeout": self._request_timeout()}
                if req_headers is not None:
                    request_kwargs["headers"] = req_headers
                resp = client.get(
                    url,
                    **request_kwargs,
                )
                elapsed = self._monotonic() - started
                attempt_duration_for_endpoint += elapsed
                status_code = int(getattr(resp, "status_code", 0) or 0)
                last_status = status_code
                if not 100 <= status_code <= 599:
                    # tls-client reports some transport-level failures as a
                    # pseudo-response with status 0 instead of raising.  The
                    # raw store only accepts real HTTP statuses (100..599), so
                    # committing such a response fails the whole cycle closed
                    # (#1092).  Route it through the transport-error path,
                    # which retries on a fresh exit like any other
                    # connection failure.
                    raise TransportStatusError(
                        f"transport failure: pseudo HTTP status {status_code}",
                        status_code=status_code,
                        upstream_status=_gateway_upstream_class(
                            getattr(resp, "headers", None),
                            getattr(resp, "text", None),
                        ),
                    )
                # Keep-alive evidence counts only requests that came back
                # with a real HTTP status, so failed fresh clients do not
                # read as "one request per session".
                if self._session_id is not None:
                    self._requests_by_session[self._session_id] = (
                        self._requests_by_session.get(self._session_id, 0) + 1
                    )
                body = self._response_bytes(resp)
                body_n = len(body)
                decoded_for_endpoint += body_n
                wire_n = self._content_length(resp)
                provider_up = 0
                provider_down = 0
                response_headers = getattr(resp, "headers", {})
                if not isinstance(response_headers, Mapping):
                    response_headers = {}
                if status_code >= 500 or status_code == 407:
                    proxy_upstream_status = _header_value(response_headers, PROXY_UPSTREAM_STATUS_HEADER) or None
                try:
                    body, raw_record, attempt_envelope = self._commit_raw_response(
                        url=url,
                        body=body,
                        status_code=status_code,
                        headers=response_headers,
                        label=label,
                        context=context,
                    )
                except RawStoreError:
                    # The source answered and provider traffic was consumed;
                    # storage failure is not a proxy failure and must not be
                    # retried as another paid source request.
                    try:
                        provider_up, provider_down = self._read_lease_delta()
                    except Exception as meter_exc:  # preserve storage failure
                        logger.error(
                            "could not meter raw-storage failure: %s",
                            redact_sensitive(meter_exc),
                        )
                    self._record_proxy(
                        proxy_obj=proxy_obj,
                        success=True,
                        error_type=None,
                        elapsed=elapsed,
                    )
                    self._record_attempt(
                        label=label,
                        status_code=status_code,
                        decoded_bytes=body_n,
                        wire_bytes=wire_n,
                        provider_up_bytes=provider_up,
                        provider_down_bytes=provider_down,
                        host=self._host(url),
                        success=False,
                        retry=attempt > 1,
                        duration_seconds=elapsed,
                    )
                    raise
                last_raw_record = raw_record
                if attempt_envelope is not None:
                    last_attempt_envelope = attempt_envelope
                    attempt_envelopes.append(attempt_envelope)
                # Raw evidence wins publication before a fallible control-plane
                # meter read, so a received response can never disappear from
                # the attempt ledger merely because telemetry is unavailable.
                provider_up, provider_down = self._read_lease_delta()
                if self._provider_metering_available:
                    wire_for_endpoint += provider_down
                    provider_for_endpoint += provider_up + provider_down

                if status_code == 200:
                    if as_json:
                        try:
                            value = self._decode_body(body, as_json=True)
                        except Exception as exc:  # noqa: BLE001
                            value = None
                            body_text = body.decode("utf-8", errors="replace")
                            if self._looks_like_html_challenge(body_text):
                                last_error = "Cloudflare invalid-JSON challenge"
                                terminal_status = FetchStatus.BLOCKED
                            else:
                                last_error = redact_sensitive(
                                    f"json_decode: {type(exc).__name__}: {exc}"
                                )
                                terminal_status = FetchStatus.SCHEMA_ERROR
                        else:
                            if not isinstance(value, dict):
                                last_error = (
                                    "schema: expected JSON object, got "
                                    f"{type(value).__name__}"
                                )
                                terminal_status = FetchStatus.SCHEMA_ERROR
                            elif self._looks_like_json_challenge(value):
                                last_error = "Cloudflare JSON challenge"
                                terminal_status = FetchStatus.BLOCKED
                            elif problem := self._validator_problem(validator, value):
                                last_error = f"schema: {problem}"
                                terminal_status = FetchStatus.SCHEMA_ERROR
                            else:
                                self._record_proxy(
                                    proxy_obj=proxy_obj,
                                    success=True,
                                    error_type=None,
                                    elapsed=elapsed,
                                )
                                self._record_attempt(
                                    label=label,
                                    status_code=200,
                                    decoded_bytes=body_n,
                                    wire_bytes=wire_n,
                                    provider_up_bytes=provider_up,
                                    provider_down_bytes=provider_down,
                                    host=self._host(url),
                                    success=True,
                                    retry=attempt > 1,
                                    duration_seconds=elapsed,
                                )
                                self._clear_failed_proxy_avoidance()
                                total_duration = (
                                    self._monotonic() - endpoint_started
                                )
                                self._record_duration_overhead(
                                    label=label,
                                    duration_seconds=(
                                        total_duration
                                        - attempt_duration_for_endpoint
                                    ),
                                )
                                outcome = self._finish(FetchOutcome(
                                    status=FetchStatus.OK,
                                    value=value,
                                    status_code=200,
                                    attempts=self._attempts - endpoint_attempt_start,
                                    label=label,
                                    context=context,
                                    decoded_body_bytes=decoded_for_endpoint,
                                    wire_body_bytes=(
                                        wire_for_endpoint
                                        if self._provider_metering_available else None
                                    ),
                                    provider_metered_bytes=(
                                        provider_for_endpoint
                                        if self._provider_metering_available else None
                                    ),
                                    duration_seconds=total_duration,
                                    payload_hash=_payload_hash(value),
                                    **self._raw_lineage(
                                        raw_record,
                                        final_envelope=last_attempt_envelope,
                                        envelopes=tuple(attempt_envelopes),
                                    ),
                                ))
                                self._store_cached_outcome(
                                    cache_key=cache_key,
                                    cache_ttl_seconds=cache_ttl_seconds,
                                    cache_generation=cache_generation,
                                    outcome=outcome,
                                )
                                self._settle_probe()
                                return outcome
                    else:
                        value = self._decode_body(body, as_json=False)
                        if self._looks_like_html_challenge(value):
                            last_error = "Cloudflare HTML challenge"
                            terminal_status = FetchStatus.BLOCKED
                        elif problem := self._validator_problem(validator, value):
                            last_error = f"schema: {problem}"
                            terminal_status = FetchStatus.SCHEMA_ERROR
                        else:
                            self._record_proxy(
                                proxy_obj=proxy_obj,
                                success=True,
                                error_type=None,
                                elapsed=elapsed,
                            )
                            self._record_attempt(
                                label=label,
                                status_code=200,
                                decoded_bytes=body_n,
                                wire_bytes=wire_n,
                                provider_up_bytes=provider_up,
                                provider_down_bytes=provider_down,
                                host=self._host(url),
                                success=True,
                                retry=attempt > 1,
                                duration_seconds=elapsed,
                            )
                            self._clear_failed_proxy_avoidance()
                            total_duration = self._monotonic() - endpoint_started
                            self._record_duration_overhead(
                                label=label,
                                duration_seconds=(
                                    total_duration - attempt_duration_for_endpoint
                                ),
                            )
                            outcome = self._finish(FetchOutcome(
                                status=FetchStatus.OK,
                                value=value,
                                status_code=200,
                                attempts=self._attempts - endpoint_attempt_start,
                                label=label,
                                context=context,
                                decoded_body_bytes=decoded_for_endpoint,
                                wire_body_bytes=(
                                    wire_for_endpoint
                                    if self._provider_metering_available else None
                                ),
                                provider_metered_bytes=(
                                    provider_for_endpoint
                                    if self._provider_metering_available else None
                                ),
                                duration_seconds=total_duration,
                                payload_hash=_payload_hash(value),
                                **self._raw_lineage(
                                    raw_record,
                                    final_envelope=last_attempt_envelope,
                                    envelopes=tuple(attempt_envelopes),
                                ),
                            ))
                            self._store_cached_outcome(
                                cache_key=cache_key,
                                cache_ttl_seconds=cache_ttl_seconds,
                                cache_generation=cache_generation,
                                outcome=outcome,
                            )
                            self._settle_probe()
                            return outcome

                    # Only an actual challenge merits another paid attempt on
                    # a different proxy.  Plain schema drift is authoritative
                    # source breakage and fails immediately without blaming or
                    # burning the proxy.
                    is_challenge = terminal_status == FetchStatus.BLOCKED
                    # The gateway quarantines this exit; it holds the whole
                    # source only once a second exit is challenged too.
                    source_stopped = (
                        self._report_waf_refusal(status_code, challenge=True, host=permit_host)
                        if is_challenge else False
                    )
                    retry_allowed = (
                        is_challenge
                        and not source_stopped
                        and self._has_alternate_proxy(proxy_obj)
                        and attempt < min(attempts_cap, 2)
                    )
                    waf_challenge_retry = is_challenge and retry_allowed
                    error_type = (
                        ErrorType.CLOUDFLARE.value
                        if is_challenge else ErrorType.UNKNOWN.value
                    )
                elif status_code == 202 and self._looks_like_aws_waf_challenge(
                    body.decode("utf-8", errors="replace")
                ):
                    terminal_status = FetchStatus.BLOCKED
                    last_error = "HTTP 202 AWS WAF challenge"
                    error_type = ErrorType.CLOUDFLARE.value
                    source_stopped = self._report_waf_refusal(
                        status_code, challenge=True, host=permit_host)
                    retry_allowed = (
                        not source_stopped
                        and self._has_alternate_proxy(proxy_obj)
                        and attempt < min(attempts_cap, 2)
                    )
                    waf_challenge_retry = retry_allowed
                elif status_code == 404:
                    # A missing route/player is not proof that an existing
                    # career/history collection is authoritatively empty.
                    # Only a schema-valid HTTP 200 empty collection may drive
                    # negative caching/deletion.
                    terminal_status = FetchStatus.RETRY_EXHAUSTED
                    last_error = "HTTP 404 is not an authoritative empty payload"
                    error_type = ErrorType.UNKNOWN.value
                    retry_allowed = False
                    self._record_proxy(
                        proxy_obj=proxy_obj,
                        success=True,
                        error_type=None,
                        elapsed=elapsed,
                    )
                    self._record_attempt(
                        label=label,
                        status_code=404,
                        decoded_bytes=body_n,
                        wire_bytes=wire_n,
                        provider_up_bytes=provider_up,
                        provider_down_bytes=provider_down,
                        host=self._host(url),
                        success=False,
                        retry=attempt > 1,
                        duration_seconds=elapsed,
                    )
                    break
                elif status_code in (403, 405, 429):
                    source_stopped = (
                        self._report_waf_refusal(status_code, challenge=False, host=permit_host)
                        if status_code in (403, 429) else False
                    )
                    # 405 is Transfermarkt's block of one exit, not a
                    # method error: the same page answered 405 from one
                    # residential exit and 200 from the next (25.09).
                    terminal_status = FetchStatus.BLOCKED
                    last_error = f"HTTP {status_code}"
                    error_type = (
                        ErrorType.RATE_LIMIT.value
                        if status_code == 429 else ErrorType.FORBIDDEN.value
                    )
                    # A block is a statement about the exit, not the page.  Two
                    # attempts meant one alternate exit, and a third of the
                    # residential pool cannot reach the source at any moment —
                    # so a good page was routinely abandoned as blocked.
                    blocked_cap = min(attempts_cap, _MAX_BLOCKED_ATTEMPTS)
                    if status_code == 405 and max_405_attempts is not None:
                        blocked_cap = min(blocked_cap, max(1, int(max_405_attempts)))
                    retry_allowed = (
                        not source_stopped
                        and self._has_alternate_proxy(proxy_obj)
                        and attempt < blocked_cap
                    )
                elif status_code >= 500 or status_code == 0:
                    terminal_status = FetchStatus.RETRY_EXHAUSTED
                    last_error = f"HTTP {status_code}"
                    error_type = ErrorType.UNKNOWN.value
                    retry_allowed = attempt < attempts_cap
                else:
                    terminal_status = FetchStatus.RETRY_EXHAUSTED
                    last_error = f"HTTP {status_code}"
                    error_type = ErrorType.UNKNOWN.value
                    retry_allowed = False
                if status_code >= 500 or status_code == 407:
                    # #1389: a gateway-generated 502/407 carries its upstream
                    # class on the real HTTP response, not on a pseudo status.
                    proxy_status = (
                        f" proxy_status={status_code} upstream_class="
                        f"{_header_value(response_headers, PROXY_UPSTREAM_STATUS_HEADER) or 'нет класса от шлюза'}"
                    )

                proxy_success = terminal_status == FetchStatus.SCHEMA_ERROR
                self._record_proxy(
                    proxy_obj=proxy_obj,
                    success=proxy_success,
                    error_type=None if proxy_success else error_type,
                    elapsed=elapsed,
                )
                self._record_attempt(
                    label=label,
                    status_code=status_code,
                    decoded_bytes=body_n,
                    wire_bytes=wire_n,
                    provider_up_bytes=provider_up,
                    provider_down_bytes=provider_down,
                    host=self._host(url),
                    success=False,
                    retry=attempt > 1,
                    duration_seconds=elapsed,
                )
                if status_code == 405:
                    # AWS WAF uses 405 for CAPTCHA. A plain method error must
                    # not slow the source; identify the header or saved HTML.
                    text = body.decode('utf-8', errors='replace').lower()
                    is_aws_captcha = (
                        (_header_value(response_headers, 'x-amzn-waf-action') or '').lower() == 'captcha'
                        or ('<title>human verification</title>' in text
                            and '.captcha.awswaf.com/' in text)
                    )
                    if is_aws_captcha:
                        # Account the actual source reply before fallible feedback.
                        # A control failure is not another source/transport attempt.
                        try:
                            source_stopped = self._report_waf_refusal(
                                status_code, challenge=True, host=permit_host)
                        except Exception as exc:
                            raise TrafficMeterError('CAPTCHA site feedback unavailable') from exc
                        if source_stopped:
                            # The source is held, not just this exit: another
                            # exit would only spend its permit on the hold.
                            retry_allowed = False
                        elif retry_allowed:
                            waf_challenge_retry = True
                if not proxy_success:
                    self._avoid_on_next_client(proxy_obj)
                    self._discard_failed_transport(label=label)
                if not retry_allowed:
                    if proxy_status:
                        logger.warning(
                            "%s attempt %d/%d failed (%s): %s%s",
                            label,
                            attempt,
                            attempts_cap,
                            context or url,
                            last_error,
                            proxy_status,
                        )
                    break
            except CurrentPortionDeadlineExceeded:
                raise
            except TrafficBudgetExceeded:
                self._budget_exhausted = True
                self._discard_client()
                try:
                    self._close_lease(label=label)
                except Exception as close_exc:  # noqa: BLE001 - preserve budget error
                    logger.error(
                        "could not close exhausted paid proxy lease: %s",
                        redact_sensitive(close_exc),
                    )
                raise
            except RawStoreError:
                raise
            except ProxyRequiredError as exc:
                safe_kind = self._transport_error_kind(exc)
                transport_envelope = self._commit_transport_error(
                    url=url,
                    label=label,
                    context=context,
                    error_kind=safe_kind,
                    exception=exc,
                )
                if transport_envelope is not None:
                    last_attempt_envelope = transport_envelope
                    attempt_envelopes.append(transport_envelope)
                if self._attempts == endpoint_attempt_start:
                    raise
                last_status = 0
                last_error = f"transport:{safe_kind}:{type(exc).__name__}"
                terminal_status = FetchStatus.RETRY_EXHAUSTED
                break
            except TrafficMeterError:
                self._budget_exhausted = True
                self._discard_client()
                self._close_lease(label=label)
                raise
            except Exception as exc:  # noqa: BLE001 - tls package exceptions vary
                elapsed = self._monotonic() - started
                attempt_duration_for_endpoint += elapsed
                proxy_obj = self._proxy_obj or proxy_obj
                last_status = 0
                safe_kind = self._transport_error_kind(exc)
                last_error = f"transport:{safe_kind}:{type(exc).__name__}"
                proxy_status = (
                    f" proxy_status={getattr(exc, 'status_code', None)}"
                    " upstream_class="
                    f"{getattr(exc, 'upstream_status', None) or _gateway_upstream_class(None, exc) or 'нет класса от шлюза'}"
                )
                terminal_status = FetchStatus.RETRY_EXHAUSTED
                error_name = type(exc).__name__.lower()
                error_type = (
                    ErrorType.TIMEOUT.value
                    if safe_kind == "timeout" or "timeout" in error_name
                    else ErrorType.CONNECTION.value
                )
                transport_envelope = self._commit_transport_error(
                    url=url,
                    label=label,
                    context=context,
                    error_kind=safe_kind,
                    exception=exc,
                )
                if transport_envelope is not None:
                    last_attempt_envelope = transport_envelope
                    attempt_envelopes.append(transport_envelope)
                provider_up, provider_down = self._read_lease_delta()
                if self._provider_metering_available:
                    wire_for_endpoint += provider_down
                    provider_for_endpoint += provider_up + provider_down
                self._record_proxy(
                    proxy_obj=proxy_obj,
                    success=False,
                    error_type=error_type,
                    elapsed=elapsed,
                )
                self._record_attempt(
                    label=label,
                    status_code=0,
                    decoded_bytes=0,
                    wire_bytes=None,
                    provider_up_bytes=provider_up,
                    provider_down_bytes=provider_down,
                    host=self._host(url),
                    success=False,
                    retry=attempt > 1,
                    duration_seconds=elapsed,
                )
                self._avoid_on_next_client(proxy_obj)
                self._discard_failed_transport(label=label)
                if attempt >= attempts_cap:
                    # #1389: the last (or only) attempt still names the
                    # gateway's answer — the loop exits before the shared
                    # warning below.
                    logger.warning(
                        "%s attempt %d/%d failed (%s): %s%s",
                        label,
                        attempt,
                        attempts_cap,
                        context or url,
                        last_error,
                        proxy_status,
                    )
                    break

            logger.warning(
                "%s attempt %d/%d failed (%s): %s%s",
                label,
                attempt,
                attempts_cap,
                context or url,
                last_error,
                proxy_status,
            )
            if waf_challenge_retry:
                self._backoff(attempt, waf_challenge=True)
            else:
                self._backoff(attempt)

        total_duration = self._monotonic() - endpoint_started
        self._record_duration_overhead(
            label=label,
            duration_seconds=total_duration - attempt_duration_for_endpoint,
        )
        return self._finish(FetchOutcome(
            status=terminal_status,
            status_code=last_status,
            proxy_upstream_status=proxy_upstream_status,
            error=last_error,
            attempts=self._attempts - endpoint_attempt_start,
            label=label,
            context=context,
            decoded_body_bytes=decoded_for_endpoint,
            wire_body_bytes=(
                wire_for_endpoint if self._provider_metering_available else None
            ),
            provider_metered_bytes=(
                provider_for_endpoint if self._provider_metering_available else None
            ),
            duration_seconds=total_duration,
            **self._raw_lineage(
                last_raw_record,
                final_envelope=last_attempt_envelope,
                envelopes=tuple(attempt_envelopes),
            ),
        ))
