"""Light ``curl_cffi`` (``safari184``) transport with instant Camoufox fallback.

Replaces cold Xvfb/Firefox warm-up on the common path with a direct TLS
impersonated GET inside the same metered proxy lease.  On the first HTTP 403
or SofaScore challenge response, the adapter marks Safari challenged for the
rest of the process, steps pacing down to ``20/60``, opens one warmed Camoufox
session on the same proxy credentials, and retries the endpoint transparently.
"""

from __future__ import annotations

import json
import logging
import os
import threading
from typing import Any, Callable, Mapping, Optional
from urllib.parse import quote, urlsplit

from scrapers.sofascore.camoufox_capture import (
    BASE,
    is_challenge,
    response_path,
)
from scrapers.utils.rate_limiter import RATE_LIMITS, RateLimiter, RateLimiterConfig

logger = logging.getLogger(__name__)

DEFAULT_SAFARI_IMPERSONATE = "safari184"
DEFAULT_SAFARI_RATE_LIMIT_PER_MINUTE = 120
MAX_SAFARI_RATE_LIMIT_PER_MINUTE = 240
SAFARI_RATE_LIMIT_ENV = "SOFASCORE_SAFARI_RATE_LIMIT_PER_MINUTE"
CAPTURE_TRANSPORT_ENV = "SOFASCORE_CAPTURE_TRANSPORT"
DISCOVERY_TRANSPORT_ENV = "SOFASCORE_DISCOVERY_TRANSPORT"
VALID_TRANSPORTS = frozenset({"safari_with_fallback", "camoufox"})
_ALLOWED_HOSTS = frozenset({"www.sofascore.com", "api.sofascore.com"})

SAFARI_HEADERS: dict[str, str] = {
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Origin": "https://www.sofascore.com",
    "Referer": "https://www.sofascore.com/",
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.4 Safari/605.1.15"
    ),
}

SAFARI_PROCESS_LATCH_STREAK = 3

_PROCESS_SAFARI_LOCK = threading.Lock()
_PROCESS_SAFARI_CHALLENGED = False
_PROCESS_SAFARI_CHALLENGE_STREAK = 0


def is_safari_challenged() -> bool:
    """True once Safari received enough consecutive challenged leases in this process."""
    with _PROCESS_SAFARI_LOCK:
        return _PROCESS_SAFARI_CHALLENGED


def safari_challenge_streak() -> int:
    """Return the current consecutive challenged-lease streak for this process."""
    with _PROCESS_SAFARI_LOCK:
        return _PROCESS_SAFARI_CHALLENGE_STREAK


def mark_safari_challenged() -> None:
    """Latch Safari fallback to Camoufox for the rest of this process."""
    global _PROCESS_SAFARI_CHALLENGED, _PROCESS_SAFARI_CHALLENGE_STREAK
    with _PROCESS_SAFARI_LOCK:
        _PROCESS_SAFARI_CHALLENGED = True
        _PROCESS_SAFARI_CHALLENGE_STREAK = max(
            _PROCESS_SAFARI_CHALLENGE_STREAK,
            SAFARI_PROCESS_LATCH_STREAK,
        )


def record_safari_challenge(*, threshold: int = SAFARI_PROCESS_LATCH_STREAK) -> bool:
    """Record one challenged lease; latch process-wide after ``threshold`` in a row."""
    global _PROCESS_SAFARI_CHALLENGED, _PROCESS_SAFARI_CHALLENGE_STREAK
    with _PROCESS_SAFARI_LOCK:
        _PROCESS_SAFARI_CHALLENGE_STREAK += 1
        if _PROCESS_SAFARI_CHALLENGE_STREAK >= max(1, int(threshold)):
            _PROCESS_SAFARI_CHALLENGED = True
        return _PROCESS_SAFARI_CHALLENGED


def record_safari_clean_response() -> None:
    """Reset the consecutive challenged-lease streak after a clean Safari response."""
    global _PROCESS_SAFARI_CHALLENGE_STREAK
    with _PROCESS_SAFARI_LOCK:
        if not _PROCESS_SAFARI_CHALLENGED:
            _PROCESS_SAFARI_CHALLENGE_STREAK = 0


def reset_safari_challenged_for_tests() -> None:
    """Reset the process-sticky latch and streak (unit tests only)."""
    global _PROCESS_SAFARI_CHALLENGED, _PROCESS_SAFARI_CHALLENGE_STREAK
    with _PROCESS_SAFARI_LOCK:
        _PROCESS_SAFARI_CHALLENGED = False
        _PROCESS_SAFARI_CHALLENGE_STREAK = 0


def _transport_mode(env_var: str, environ: Mapping[str, str]) -> str:
    raw = str(environ.get(env_var, "") or "").strip().lower()
    if not raw:
        return "safari_with_fallback"
    if raw not in VALID_TRANSPORTS:
        raise ValueError(
            f"{env_var} must be one of {sorted(VALID_TRANSPORTS)}, got {raw!r}"
        )
    return raw


def capture_transport_mode(environ: Mapping[str, str] = os.environ) -> str:
    return _transport_mode(CAPTURE_TRANSPORT_ENV, environ)


def discovery_transport_mode(environ: Mapping[str, str] = os.environ) -> str:
    return _transport_mode(DISCOVERY_TRANSPORT_ENV, environ)


class SafariAdaptiveRateLimiter(RateLimiter):
    """Token bucket starting fast for Safari with one-way step-down to 20/min."""

    def __init__(
        self,
        max_requests: int = DEFAULT_SAFARI_RATE_LIMIT_PER_MINUTE,
        window_seconds: float = 60.0,
        burst_size: int = 1,
        *,
        fallback_config: RateLimiterConfig = RATE_LIMITS["sofascore"],
    ) -> None:
        if (
            isinstance(max_requests, bool)
            or not isinstance(max_requests, int)
            or not 1 <= max_requests <= MAX_SAFARI_RATE_LIMIT_PER_MINUTE
        ):
            raise ValueError(
                f"{SAFARI_RATE_LIMIT_ENV} must be an integer in "
                f"1..{MAX_SAFARI_RATE_LIMIT_PER_MINUTE}, got {max_requests!r}"
            )
        super().__init__(max_requests, window_seconds, burst_size)
        self._fallback_config = fallback_config
        self.fell_back = False

    def fallback(self) -> bool:
        """Step down one-way to the conservative SofaScore pace on 429/403."""
        with self._lock:
            if self.fell_back:
                return False
            self._refill()
            previous = self.config
            self.config = RateLimiterConfig(
                max_requests=self._fallback_config.max_requests,
                window_seconds=self._fallback_config.window_seconds,
                burst_size=self._fallback_config.burst_size,
            )
            self._refill_rate = self.config.max_requests / self.config.window_seconds
            self._tokens = min(self._tokens, float(self.config.burst_size))
            self.fell_back = True
        logger.warning(
            "SofaScore Safari pacing %s/%ss stepped down to %s/%ss for this process",
            previous.max_requests,
            previous.window_seconds,
            self.config.max_requests,
            self.config.window_seconds,
        )
        return True


def safari_rate_limiter(
    environ: Mapping[str, str] = os.environ,
) -> SafariAdaptiveRateLimiter:
    """Build the adaptive Safari rate limiter from ``SOFASCORE_SAFARI_RATE_LIMIT_PER_MINUTE``."""
    raw = str(environ.get(SAFARI_RATE_LIMIT_ENV, "") or "").strip()
    if not raw:
        return SafariAdaptiveRateLimiter(DEFAULT_SAFARI_RATE_LIMIT_PER_MINUTE)
    try:
        per_minute = int(raw)
    except ValueError as exc:
        raise ValueError(
            f"{SAFARI_RATE_LIMIT_ENV} must be an integer in "
            f"1..{MAX_SAFARI_RATE_LIMIT_PER_MINUTE}, got {raw!r}"
        ) from exc
    return SafariAdaptiveRateLimiter(per_minute)


def _build_proxy_url(proxy: Any) -> Optional[str]:
    if proxy is None:
        return None
    if isinstance(proxy, str):
        return proxy.strip() or None
    if isinstance(proxy, Mapping):
        server = str(proxy.get("server") or "").strip()
        if not server:
            return None
        username = proxy.get("username")
        password = proxy.get("password")
        if username is None and password is None:
            return server
        parsed = urlsplit(server)
        if not parsed.scheme or not parsed.hostname:
            raise ValueError("proxy server must include scheme and host")
        host = parsed.hostname
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        port = f":{parsed.port}" if parsed.port is not None else ""
        auth = f"{quote(str(username or ''), safe='')}:{quote(str(password or ''), safe='')}@"
        return f"{parsed.scheme}://{auth}{host}{port}"
    raise ValueError(f"unsupported proxy specification type: {type(proxy).__name__}")


def _is_tls_verify_error(exc: BaseException) -> bool:
    """True when a transport exception indicates a TLS certificate verification failure."""
    seen: set[int] = set()
    link: BaseException | None = exc
    while link is not None and id(link) not in seen:
        seen.add(id(link))
        names = {cls.__name__ for cls in type(link).__mro__}
        if "CertificateVerifyError" in names or "SSLError" in names:
            return True
        text = str(link)
        if "CertificateVerifyError" in text or "SSL certificate problem" in text:
            return True
        link = link.__cause__ or link.__context__
    return False


def _default_session_factory(impersonate: str, _timeout_seconds: float) -> Any:
    from curl_cffi import requests as cfreq

    session = cfreq.Session(impersonate=impersonate)
    session.trust_env = False
    return session


def _extract_bytes(response: Any) -> bytes:
    content = getattr(response, "content", b"")
    if isinstance(content, bytearray):
        return bytes(content)
    if isinstance(content, str):
        return content.encode("utf-8")
    if isinstance(content, bytes):
        return content
    return bytes(content or b"")


def _default_camoufox_factory(**kwargs: Any) -> Any:
    from scrapers.sofascore.camoufox_capture import SofascoreCamoufoxCapture

    return SofascoreCamoufoxCapture(**kwargs)


class SofascoreSafariCapture:
    """Zero-browser ``curl_cffi`` data plane matching ``SofascoreCamoufoxCapture``."""

    used_browser = False

    def __init__(
        self,
        *,
        proxy: Any = None,
        request_limiter: Optional[Callable[[], Any]] = None,
        impersonate: str = DEFAULT_SAFARI_IMPERSONATE,
        timeout_seconds: float = 20.0,
        session_factory: Optional[Callable[[str, float], Any]] = None,
    ) -> None:
        self._proxy = proxy
        self._proxy_url = _build_proxy_url(proxy)
        self._request_limiter = request_limiter
        self._impersonate = str(impersonate)
        self._timeout_seconds = float(timeout_seconds)
        self._session_factory = session_factory or _default_session_factory
        self._session: Any = None
        self._source_request_count = 0
        self._navigation_count = 0
        self._api_fetch_count = 0
        self._last_tls_error: Optional[str] = None

    def _open_session(self) -> Any:
        session = self._session_factory(self._impersonate, self._timeout_seconds)
        try:
            session.trust_env = False
        except Exception:
            pass
        self._session = session
        return session

    def _reset_session(self) -> None:
        session = self._session
        self._session = None
        if session is not None:
            close = getattr(session, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:
                    pass

    def __enter__(self) -> "SofascoreSafariCapture":
        self._open_session()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self._reset_session()
        return False

    def warm_exact_json(self, nav_url: str) -> None:
        """Validate official HTTPS origin; Safari needs zero warm-up bytes."""
        parsed = urlsplit(str(nav_url))
        if parsed.scheme != "https" or parsed.hostname not in _ALLOWED_HOSTS:
            raise ValueError("SofaScore warm URL must be an official HTTPS URL")

    def fetch_api_json(self, path: str) -> Optional[dict]:
        """Fetch one exact ``/api/v1/...`` JSON response through Safari TLS."""
        clean_path = response_path(str(path))
        if not clean_path.startswith("/api/v1/"):
            raise ValueError("SofaScore API path must start with /api/v1/")
        limiter = self._request_limiter
        if limiter is not None and limiter() is False:
            raise RuntimeError("SofaScore request rate limiter refused a request")
        self._source_request_count += 1
        self._api_fetch_count += 1
        proxies = (
            {"http": self._proxy_url, "https": self._proxy_url}
            if self._proxy_url
            else {}
        )
        self._last_tls_error = None
        if self._session is None:
            self._open_session()
        try:
            response = self._session.get(
                f"{BASE}{clean_path}",
                headers=dict(SAFARI_HEADERS),
                proxies=proxies,
                timeout=self._timeout_seconds,
                allow_redirects=False,
            )
        except Exception as exc:
            self._reset_session()
            if _is_tls_verify_error(exc):
                self._last_tls_error = type(exc).__name__
            logger.info(
                "sofascore safari fetch_api_json %s failed: %s",
                clean_path,
                type(exc).__name__,
            )
            return None
        if response is None:
            return None
        try:
            status = int(response.status_code)
            body = _extract_bytes(response)
            headers = dict(getattr(response, "headers", None) or {})
        except Exception as exc:
            logger.info(
                "sofascore safari fetch_api_json %s response failed: %s",
                clean_path,
                type(exc).__name__,
            )
            return None
        rec = {
            "status": status,
            "json": None,
            "challenge": None,
            "body": body,
            "headers": headers,
        }
        try:
            obj = json.loads(body.decode("utf-8"))
            rec["json"] = obj
            rec["challenge"] = is_challenge(obj)
        except Exception:
            pass
        return rec

    def probe_proxy_exit(self) -> str:
        raise RuntimeError("proxy exit probe requires Camoufox browser mode")


class SofascoreAdaptiveCapture:
    """Safari ``curl_cffi`` fast path with automatic sticky fallback to Camoufox."""

    def __init__(
        self,
        *,
        proxy: Any = None,
        request_limiter: Optional[Callable[[], Any]] = None,
        rate_limiter_obj: Optional[Any] = None,
        impersonate: str = DEFAULT_SAFARI_IMPERSONATE,
        timeout_seconds: float = 20.0,
        safari_factory: Optional[Callable[..., Any]] = None,
        camoufox_factory: Optional[Callable[..., Any]] = None,
        allow_process_latch: bool = True,
        process_latch_streak: int = SAFARI_PROCESS_LATCH_STREAK,
    ) -> None:
        if (
            isinstance(process_latch_streak, bool)
            or not isinstance(process_latch_streak, int)
            or process_latch_streak < 1
        ):
            raise ValueError(
                f"process_latch_streak must be a positive integer, got {process_latch_streak!r}"
            )
        self._proxy = proxy
        self._rate_limiter_obj = rate_limiter_obj
        self._request_limiter = (
            request_limiter
            if request_limiter is not None
            else (
                rate_limiter_obj.acquire
                if rate_limiter_obj is not None
                else None
            )
        )
        self._impersonate = impersonate
        self._timeout_seconds = timeout_seconds
        self._safari_factory = safari_factory
        self._camoufox_factory = camoufox_factory or _default_camoufox_factory
        self._allow_process_latch = bool(allow_process_latch)
        self._process_latch_streak = process_latch_streak
        self._recorded_lease_challenge = False
        self._recorded_lease_clean = False
        self._safari_cm: Any = None
        self._safari: Any = None
        self._camoufox_cm: Any = None
        self._camoufox: Any = None
        self._warm_url: Optional[str] = None
        self._base_source_requests = 0
        self._base_navigations = 0
        self._browser_session_count = 0
        self._consecutive_safari_tls_errors = 0
        self.used_browser = False

    @property
    def _source_request_count(self) -> int:
        safari_n = int(getattr(self._safari, "_source_request_count", 0) or 0)
        cam_n = int(getattr(self._camoufox, "_source_request_count", 0) or 0)
        return self._base_source_requests + safari_n + cam_n

    @property
    def _navigation_count(self) -> int:
        safari_n = int(getattr(self._safari, "_navigation_count", 0) or 0)
        cam_n = int(getattr(self._camoufox, "_navigation_count", 0) or 0)
        return self._base_navigations + safari_n + cam_n

    def _close_safari(self) -> None:
        if self._safari is not None:
            self._base_source_requests += int(
                getattr(self._safari, "_source_request_count", 0) or 0
            )
            self._base_navigations += int(
                getattr(self._safari, "_navigation_count", 0) or 0
            )
        cm = self._safari_cm
        self._safari = None
        self._safari_cm = None
        if cm is not None:
            try:
                cm.__exit__(None, None, None)
            except Exception:
                pass

    def _step_down_limiter(self) -> None:
        fallback = getattr(self._rate_limiter_obj, "fallback", None)
        if callable(fallback):
            fallback()

    def _ensure_camoufox(self, *, warm: bool) -> Any:
        if self._camoufox is None:
            self._close_safari()
            self._step_down_limiter()
            cm = self._camoufox_factory(
                proxy=self._proxy,
                request_limiter=self._request_limiter,
            )
            self._camoufox_cm = cm
            self.used_browser = True
            self._browser_session_count += 1
            try:
                self._camoufox = cm.__enter__()
                if warm and self._warm_url:
                    self._camoufox.warm_exact_json(self._warm_url)
            except BaseException:
                self._base_source_requests += int(
                    getattr(self._camoufox, "_source_request_count", 0) or 0
                )
                self._base_navigations += int(
                    getattr(self._camoufox, "_navigation_count", 0) or 0
                )
                self._camoufox = None
                self._camoufox_cm = None
                try:
                    cm.__exit__(None, None, None)
                except Exception:
                    pass
                raise
        elif warm and self._warm_url:
            self._camoufox.warm_exact_json(self._warm_url)
        return self._camoufox

    def __enter__(self) -> "SofascoreAdaptiveCapture":
        if self._allow_process_latch and is_safari_challenged():
            self._ensure_camoufox(warm=False)
            return self
        if self._safari_factory is not None:
            cm = self._safari_factory(
                proxy=self._proxy,
                request_limiter=self._request_limiter,
            )
        else:
            cm = SofascoreSafariCapture(
                proxy=self._proxy,
                request_limiter=self._request_limiter,
                impersonate=self._impersonate,
                timeout_seconds=self._timeout_seconds,
            )
        self._safari_cm = cm
        self._safari = cm.__enter__()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        self._close_safari()
        cam_cm = self._camoufox_cm
        self._camoufox = None
        self._camoufox_cm = None
        if cam_cm is not None:
            try:
                cam_cm.__exit__(exc_type, exc_val, exc_tb)
            except Exception:
                logger.warning("Camoufox fallback teardown failed", exc_info=True)
        return False

    def warm_exact_json(self, nav_url: str) -> None:
        self._warm_url = str(nav_url)
        if self._camoufox is not None:
            self._camoufox.warm_exact_json(self._warm_url)
        elif self._safari is not None:
            self._safari.warm_exact_json(self._warm_url)
        else:
            self._ensure_camoufox(warm=True)

    def fetch_api_json(self, path: str) -> Optional[dict]:
        if self._camoufox is not None or self._safari is None:
            camoufox = self._ensure_camoufox(warm=self._camoufox is None)
            rec = camoufox.fetch_api_json(path)
            if isinstance(rec, Mapping) and rec.get("status") == 429:
                self._step_down_limiter()
            return rec
        rec = self._safari.fetch_api_json(path)
        if rec is None:
            if getattr(self._safari, "_last_tls_error", None):
                self._consecutive_safari_tls_errors += 1
                if self._consecutive_safari_tls_errors >= 2:
                    logger.warning(
                        "SofaScore Safari hit %d consecutive TLS verify errors (%s) on %s; "
                        "switching this lease only to Camoufox fallback",
                        self._consecutive_safari_tls_errors,
                        self._safari._last_tls_error,
                        path,
                    )
                    camoufox = self._ensure_camoufox(warm=True)
                    return camoufox.fetch_api_json(path)
            else:
                self._consecutive_safari_tls_errors = 0
            return None
        self._consecutive_safari_tls_errors = 0
        status = rec.get("status")
        if status == 429:
            self._step_down_limiter()
            return rec
        headers = rec.get("headers") or {}
        location = str(
            next(
                (v for k, v in headers.items() if str(k).lower() == "location"),
                "",
            )
        )
        captcha_redirect = status in (301, 302, 303, 307, 308) and "/captcha.html" in location
        challenged = status == 403 or bool(rec.get("challenge")) or captcha_redirect
        if not challenged:
            if (
                self._allow_process_latch
                and not self._recorded_lease_challenge
                and not self._recorded_lease_clean
                and status in (200, 204, 404)
            ):
                record_safari_clean_response()
                self._recorded_lease_clean = True
            return rec
        latched = False
        if self._allow_process_latch and not self._recorded_lease_challenge:
            self._recorded_lease_challenge = True
            latched = record_safari_challenge(threshold=self._process_latch_streak)
        if latched:
            logger.warning(
                "SofaScore Safari hit status=%s challenge=%s on %s; "
                "switching to Camoufox fallback and latching process (streak=%d/%d)",
                status,
                bool(rec.get("challenge")),
                path,
                safari_challenge_streak(),
                self._process_latch_streak,
            )
        else:
            logger.warning(
                "SofaScore Safari hit status=%s challenge=%s on %s; "
                "switching this lease only to Camoufox fallback (streak=%d/%d)",
                status,
                bool(rec.get("challenge")),
                path,
                safari_challenge_streak(),
                self._process_latch_streak,
            )
        camoufox = self._ensure_camoufox(warm=True)
        return camoufox.fetch_api_json(path)

    def probe_proxy_exit(self) -> str:
        camoufox = self._ensure_camoufox(warm=True)
        return camoufox.probe_proxy_exit()


__all__ = [
    "CAPTURE_TRANSPORT_ENV",
    "DEFAULT_SAFARI_IMPERSONATE",
    "DEFAULT_SAFARI_RATE_LIMIT_PER_MINUTE",
    "DISCOVERY_TRANSPORT_ENV",
    "MAX_SAFARI_RATE_LIMIT_PER_MINUTE",
    "SAFARI_HEADERS",
    "SAFARI_PROCESS_LATCH_STREAK",
    "SAFARI_RATE_LIMIT_ENV",
    "SafariAdaptiveRateLimiter",
    "SofascoreAdaptiveCapture",
    "SofascoreSafariCapture",
    "capture_transport_mode",
    "discovery_transport_mode",
    "is_safari_challenged",
    "mark_safari_challenged",
    "record_safari_challenge",
    "record_safari_clean_response",
    "reset_safari_challenged_for_tests",
    "safari_challenge_streak",
    "safari_rate_limiter",
]
