"""Small, injectable HTTP client for Understat's JSON endpoints."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import json
import errno
import logging
import math
import os
from pathlib import Path
import random
import tempfile
import time
from typing import Any, Optional
from urllib.parse import quote, urljoin

from .cache_state import CacheState, _reject_nonfinite_constant, atomic_json


UNDERSTAT_URL = "https://understat.com"
API_HEADERS = {"X-Requested-With": "XMLHttpRequest"}
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0 Safari/537.36"
)
RETRYABLE_STATUSES = frozenset({408, 425, 429, 500, 502, 503, 504})
MAX_REDIRECTS = 5

logger = logging.getLogger(__name__)


class UnderstatHTTPError(RuntimeError):
    def __init__(self, url: str, status_code: int):
        super().__init__(f"Understat request failed: HTTP {status_code} for {url}")
        self.url = url
        self.status_code = status_code


class UnderstatPayloadError(RuntimeError):
    pass


def is_retryable_error(exc: BaseException) -> bool:
    """Only known temporary transport/storage errors authorize a scope retry."""
    if isinstance(exc, UnderstatHTTPError):
        return exc.status_code in RETRYABLE_STATUSES
    from requests.exceptions import (
        ChunkedEncodingError, ConnectionError as RequestsConnectionError,
        SSLError, Timeout,
    )

    if isinstance(exc, SSLError):
        return False
    if isinstance(exc, (TimeoutError, ConnectionError, RequestsConnectionError,
                        Timeout, ChunkedEncodingError)):
        return True
    return isinstance(exc, OSError) and exc.errno in {
        errno.EAGAIN, errno.EINTR, errno.ETIMEDOUT, errno.ECONNABORTED,
        errno.ECONNREFUSED, errno.ECONNRESET, errno.ENETDOWN, errno.ENETRESET,
        errno.ENETUNREACH, errno.EHOSTUNREACH, errno.EPIPE,
    }


def league_cache_name(source_league: str, source_season_id: int) -> str:
    return f"league_{quote(source_league, safe='_-')}_{source_season_id}.json"


def match_cache_name(match_id: int | str) -> str:
    return f"match_{quote(str(match_id), safe='')}.json"


def team_cache_name(team_name: str, source_season_id: int) -> str:
    slug = quote(team_name.replace(" ", "_"), safe="_-")
    return f"team_{slug}_{source_season_id}.json"


def save_schema_drift_payload(
    cache_dir: Optional[Path | str], cache_name: str, payload: Any
) -> Optional[Path]:
    """#1428 (R-02): keep a rejected source response for later repair.

    The regular cache file is overwritten by the next run, so the response
    goes to ``<cache_dir>/schema_drift/<UTC ts>_<cache name>``; a ``str``
    payload is the raw response text, anything else is written as JSON.
    Best-effort:
    without a cache or on any write error nothing is saved and the caller's
    drift exception stays the verdict.
    """

    if cache_dir is None:
        return None
    try:
        folder = Path(cache_dir) / "schema_drift"
        folder.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        target = folder / f"{stamp}_{cache_name}"
        text = (
            payload
            if isinstance(payload, str)
            else json.dumps(
                payload,
                ensure_ascii=False,
                separators=(",", ":"),
                default=str,
            )
        )
        fd, temp_raw = tempfile.mkstemp(
            prefix=f".{target.name}.", suffix=".tmp", dir=folder
        )
        temp_path = Path(temp_raw)
        fd_open = True
        replaced = False
        try:
            handle = os.fdopen(fd, "w", encoding="utf-8")
            fd_open = False
            with handle:
                handle.write(text)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_path, target)
            replaced = True
        finally:
            if fd_open:
                try:
                    os.close(fd)
                except OSError:
                    pass
            if not replaced:
                try:
                    temp_path.unlink(missing_ok=True)
                except OSError:
                    pass
    except Exception:
        logger.warning(
            "Unable to save Understat schema-drift payload %s",
            cache_name,
            exc_info=True,
        )
        return None
    logger.warning("Understat schema-drift payload saved to %s", target)
    return target


class _EvenPacer:
    """Evenly space requests so bursts cannot exceed the configured RPM."""

    def __init__(
        self,
        requests_per_minute: int,
        *,
        monotonic: Callable[[], float],
        sleep: Callable[[float], None],
    ):
        if requests_per_minute <= 0:
            raise ValueError("requests_per_minute must be positive")
        self.interval = 60.0 / requests_per_minute
        self.monotonic = monotonic
        self.sleep = sleep
        self._last_request: Optional[float] = None

    def acquire(self) -> None:
        now = self.monotonic()
        if self._last_request is not None:
            delay = self.interval - (now - self._last_request)
            if delay > 0:
                self.sleep(delay)
                now = self.monotonic()
        self._last_request = now


class UnderstatClient:
    """Requests-shaped client with cookie bootstrap, pacing, retry and cache.

    ``session`` only needs a ``get`` method, which keeps the source fully
    deterministic in unit tests. ``sleep`` and clocks are injectable for the
    same reason.
    """

    def __init__(
        self,
        *,
        session: Any = None,
        base_url: str = UNDERSTAT_URL,
        requests_per_minute: int = 30,
        max_attempts: int = 5,
        timeout_seconds: float = 30.0,
        backoff_base_seconds: float = 1.0,
        cache_dir: Optional[Path | str] = None,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
        now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        jitter: Callable[[float, float], float] = random.uniform,
    ):
        if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        pacer = _EvenPacer(
            requests_per_minute,
            monotonic=monotonic,
            sleep=sleep,
        )
        normalized_base_url = base_url.rstrip("/")
        normalized_cache_dir = Path(cache_dir) if cache_dir is not None else None
        owns_session = session is None
        if session is None:
            import requests

            session = requests.Session()
            session.trust_env = False
        try:
            self.session = session
            self.base_url = normalized_base_url
            self.max_attempts = max_attempts
            self.timeout_seconds = timeout_seconds
            self.backoff_base_seconds = backoff_base_seconds
            self.cache_dir = normalized_cache_dir
            self.sleep = sleep
            self.now = now
            self.jitter = jitter
            self._pacer = pacer
            self._cookies_initialized = False
            self.request_count = 0
            self.retry_count = 0

            headers = getattr(self.session, "headers", None)
            if headers is not None and hasattr(headers, "update"):
                headers.update(
                    {
                        "User-Agent": DEFAULT_USER_AGENT,
                        "Accept": "application/json, text/javascript, */*; q=0.01",
                    }
                )
        except BaseException:
            if owns_session:
                close = getattr(session, "close", None)
                if callable(close):
                    try:
                        close()
                    except Exception:
                        pass
            raise

    def get_stat_data(self, *, force_refresh: bool = True) -> dict[str, Any]:
        return self._get_json("/getStatData", "stat.json", force_refresh=force_refresh)

    def close(self) -> None:
        close = getattr(self.session, "close", None)
        if callable(close):
            close()

    def __enter__(self) -> "UnderstatClient":
        return self

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None:
        if exc_type is None:
            self.close()
        else:
            try:
                self.close()
            except Exception:
                logger.warning(
                    "Ignoring UnderstatClient close error while unwinding exception",
                    exc_info=True,
                )

    def get_league_data(
        self,
        source_league: str,
        source_season_id: int,
        *,
        force_refresh: bool = False,
    ) -> dict[str, Any]:
        slug = quote(source_league, safe="_-")
        return self._get_json(
            f"/getLeagueData/{slug}/{source_season_id}",
            league_cache_name(source_league, source_season_id),
            force_refresh=force_refresh,
        )

    def get_match_data(
        self, match_id: int | str, *, force_refresh: bool = False
    ) -> dict[str, Any]:
        match = quote(str(match_id), safe="")
        return self._get_json(
            f"/getMatchData/{match}",
            match_cache_name(match_id),
            force_refresh=force_refresh,
        )

    @staticmethod
    def _close_response(response: Any) -> None:
        close = getattr(response, "close", None)
        if callable(close):
            try:
                close()
            except Exception:
                pass

    def _utc_now(self) -> datetime:
        current = self.now()
        if current.tzinfo is None:
            return current.replace(tzinfo=timezone.utc)
        return current.astimezone(timezone.utc)

    def get_match_html(self, match_id: int | str) -> str | None:
        """One budgeted GET, without cookie bootstrap, redirects or retries."""
        self._pacer.acquire()
        if not CacheState(self.cache_dir).claim_html(self._utc_now().date(), match_id):
            return None
        self.request_count += 1
        url = self.base_url + f"/match/{quote(str(match_id), safe='')}"
        response = self.session.get(url, headers={"Accept": "text/html"},
                                    timeout=self.timeout_seconds, allow_redirects=False)
        try:
            if int(response.status_code) != 200:
                raise UnderstatHTTPError(url, int(response.status_code))
            return response.text
        finally:
            self._close_response(response)

    def get_team_data(
        self,
        team_name: str,
        source_season_id: int,
        *,
        force_refresh: bool = False,
    ) -> dict[str, Any]:
        slug = quote(team_name.replace(" ", "_"), safe="_-")
        return self._get_json(
            f"/getTeamData/{slug}/{source_season_id}",
            team_cache_name(team_name, source_season_id),
            force_refresh=force_refresh,
        )

    def _get_json(
        self, path: str, cache_name: str, *, force_refresh: bool
    ) -> dict[str, Any]:
        cache_path = self.cache_dir / cache_name if self.cache_dir is not None else None
        if cache_path is not None and cache_path.exists() and not force_refresh:
            try:
                payload = json.loads(
                    cache_path.read_text(encoding="utf-8"),
                    parse_constant=_reject_nonfinite_constant,
                )
            except (OSError, ValueError):
                logger.warning(
                    "Discarding unreadable Understat cache file %s; refetching",
                    cache_path,
                )
                try:
                    cache_path.unlink(missing_ok=True)
                except OSError:
                    pass
            else:
                if not isinstance(payload, dict):
                    raise UnderstatPayloadError(
                        f"Cached payload is not an object: {cache_path}"
                    )
                return payload

        self._ensure_cookies()
        url = self.base_url + path
        response = self._get_with_retry(url, headers=API_HEADERS)
        try:
            try:
                payload = response.json()
            except Exception as exc:
                self._save_rejected(response, cache_name)
                raise UnderstatPayloadError(f"Invalid JSON from {url}") from exc
            if not isinstance(payload, dict):
                self._save_rejected(response, cache_name, payload)
                raise UnderstatPayloadError(f"Expected an object from {url}")
            try:
                json.dumps(payload, allow_nan=False)
            except (TypeError, ValueError) as exc:
                self._save_rejected(response, cache_name, payload)
                raise UnderstatPayloadError(
                    f"Non-finite JSON value from {url}"
                ) from exc
        finally:
            self._close_response(response)

        if cache_path is not None:
            cache_path.parent.mkdir(parents=True, exist_ok=True)
            atomic_json(cache_path, payload)
        return payload

    def _save_rejected(
        self, response: Any, cache_name: str, payload: Any = None
    ) -> None:
        text = getattr(response, "text", None)
        save_schema_drift_payload(
            self.cache_dir, cache_name, text if isinstance(text, str) else payload
        )

    def _ensure_cookies(self) -> None:
        if self._cookies_initialized:
            return
        response = self._get_with_retry(self.base_url, headers={})
        self._close_response(response)
        self._cookies_initialized = True

    def _get_following_redirects(self, url: str, *, headers: Mapping[str, str]) -> Any:
        """Count and pace every GET in a chain capped at MAX_REDIRECTS requests."""
        status = 0
        for _ in range(MAX_REDIRECTS):
            self._pacer.acquire()
            CacheState(self.cache_dir).count_request(self._utc_now().date())
            self.request_count += 1
            response = self.session.get(
                url,
                headers=dict(headers),
                timeout=self.timeout_seconds,
                allow_redirects=False,
            )
            status = int(getattr(response, "status_code", 0))
            if 300 <= status < 400:
                location = (getattr(response, "headers", {}) or {}).get("Location")
                if location:
                    self._close_response(response)
                    url = urljoin(url, location)
                    continue
            return response
        raise UnderstatHTTPError(url, status)

    def _get_with_retry(self, url: str, *, headers: Mapping[str, str]) -> Any:
        last_error: Optional[BaseException] = None
        for attempt in range(1, self.max_attempts + 1):
            if attempt > 1:
                self.retry_count += 1
            try:
                response = self._get_following_redirects(url, headers=headers)
                status = int(getattr(response, "status_code", 0))
                if 200 <= status < 300:
                    return response
                error = UnderstatHTTPError(url, status)
                if status not in RETRYABLE_STATUSES or attempt == self.max_attempts:
                    self._close_response(response)
                    raise error
                last_error = error
                delay = self._retry_delay(response, attempt)
                self._close_response(response)
                logger.warning("Understat retry: reason=HTTP %s attempt=%s/%s delay=%s",
                               status, attempt + 1, self.max_attempts, delay)
                self.sleep(delay)
            except UnderstatHTTPError:
                raise
            except (KeyboardInterrupt, SystemExit):
                raise
            except Exception as exc:
                last_error = exc
                if not is_retryable_error(exc) or attempt == self.max_attempts:
                    raise
                delay = self._backoff_delay(attempt)
                logger.warning("Understat retry: reason=%s attempt=%s/%s delay=%s",
                               type(exc).__name__, attempt + 1, self.max_attempts, delay)
                self.sleep(delay)
        if last_error is not None:  # defensive; loop always returns or raises
            raise last_error
        raise RuntimeError("Understat retry loop terminated unexpectedly")

    def _retry_delay(self, response: Any, attempt: int) -> float:
        headers = getattr(response, "headers", {}) or {}
        retry_after = headers.get("Retry-After") if isinstance(headers, Mapping) else None
        parsed = self._parse_retry_after(retry_after)
        return max(parsed or 0.0, self._backoff_delay(attempt))

    def _backoff_delay(self, attempt: int) -> float:
        base = self.backoff_base_seconds * (2 ** (attempt - 1))
        return base + self.jitter(0.0, self.backoff_base_seconds)

    def _parse_retry_after(self, value: Any) -> Optional[float]:
        if value is None or isinstance(value, bool):
            return None
        try:
            numeric = float(value)
            if not math.isfinite(numeric):
                return None
            return min(120.0, max(0.0, numeric))
        except (TypeError, ValueError):
            pass
        try:
            parsed = parsedate_to_datetime(str(value))
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return min(120.0, max(0.0, (parsed - self._utc_now()).total_seconds()))
        except (TypeError, ValueError, OverflowError):
            return None


__all__ = [
    "API_HEADERS",
    "UNDERSTAT_URL",
    "UnderstatClient",
    "UnderstatHTTPError",
    "UnderstatPayloadError",
    "save_schema_drift_payload",
]
