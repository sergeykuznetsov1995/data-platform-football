"""Shared control-plane validation and session helpers for proxy lease clients."""

from __future__ import annotations

import time
from typing import Any, Callable, Mapping, Optional
from urllib.parse import quote, urlsplit, urlunsplit


def new_control_session() -> Any:
    """Return a ``requests.Session`` isolated from ambient proxy env vars."""
    import requests

    session = requests.Session()
    session.trust_env = False
    return session


def validate_control_url(
    control_url: str,
    *,
    error_message: str = "proxy lease control URL must be credential-free HTTP(S)",
) -> tuple[str, str, str]:
    """Validate and normalize an HTTP(S) control-plane base URL.

    Returns ``(normalized_base_url, lower_scheme, lower_hostname)``.
    """
    base = str(control_url).rstrip("/")
    parsed = urlsplit(base)
    try:
        _ = parsed.port
    except ValueError as exc:
        raise ValueError(error_message) from exc
    if (
        parsed.scheme not in ("http", "https")
        or not parsed.netloc
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(error_message)
    return base, str(parsed.scheme).lower(), str(parsed.hostname).lower()


def validate_lease_proxy_url(
    proxy_url: str,
    *,
    allowed_schemes: tuple[str, ...] = ("http", "https"),
    require_port: bool = False,
    require_clean_path: bool = False,
    error_cls: type[Exception] = ValueError,
    error_message: str = "invalid lease proxy URL",
) -> tuple[str, str, str]:
    """Validate a leased gateway proxy URL without embedded credentials.

    Returns ``(lower_scheme, normalized_netloc, path)``.
    """
    parsed = urlsplit(str(proxy_url))
    try:
        port = parsed.port
    except ValueError as exc:
        raise error_cls(error_message) from exc
    hostname = parsed.hostname
    if (
        parsed.scheme not in allowed_schemes
        or not hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or (require_port and port is None)
        or (require_clean_path and parsed.path not in ("", "/"))
    ):
        raise error_cls(error_message)
    formatted_host = f"[{hostname}]" if ":" in hostname and not hostname.startswith("[") else hostname
    netloc = f"{formatted_host}:{port}" if port is not None else formatted_host
    return str(parsed.scheme).lower(), netloc, parsed.path


def build_authenticated_proxy_url(
    proxy_url: str,
    token: str,
    *,
    allowed_schemes: tuple[str, ...] = ("http", "https"),
    require_port: bool = False,
    require_clean_path: bool = False,
    preserve_path: bool = True,
    error_cls: type[Exception] = ValueError,
    error_message: str = "invalid lease proxy URL",
) -> str:
    """Validate ``proxy_url`` and embed ``lease:<quoted_token>`` credentials."""
    if not isinstance(token, str) or not token:
        raise error_cls(error_message)
    scheme, netloc, path = validate_lease_proxy_url(
        proxy_url,
        allowed_schemes=allowed_schemes,
        require_port=require_port,
        require_clean_path=require_clean_path,
        error_cls=error_cls,
        error_message=error_message,
    )
    auth_netloc = f"lease:{quote(token, safe='')}@{netloc}"
    return urlunsplit((scheme, auth_netloc, path if preserve_path else "", "", ""))


def close_lease_with_polling(
    session: Any,
    target_url: str,
    *,
    headers: Mapping[str, str],
    timeout_seconds: float = 15.0,
    close_timeout_seconds: float = 15.0,
    poll_interval_seconds: float = 0.25,
    sleep: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
    payload: Optional[Mapping[str, Any]] = None,
) -> int:
    """Close a metered proxy lease, retrying HTTP 409 drains until deadline."""
    deadline = monotonic() + max(0.0, float(close_timeout_seconds))
    interval = max(0.01, float(poll_interval_seconds))
    while True:
        kwargs: dict[str, Any] = {
            "headers": dict(headers),
            "timeout": timeout_seconds,
            "allow_redirects": False,
        }
        if payload is not None:
            kwargs["json"] = dict(payload)
        with session.delete(target_url, **kwargs) as response:
            if response.status_code == 409:
                remaining = deadline - monotonic()
                if remaining > 0:
                    sleep(min(interval, remaining))
                    continue
            response.raise_for_status()
            return int(response.status_code)


class BaseLeaseClient:
    """Reusable HTTP control-plane adapter owning a ``trust_env=False`` session."""

    def __init__(
        self,
        control_url: str,
        *,
        timeout_seconds: float = 5.0,
        session: Optional[Any] = None,
        control_url_error: str = "proxy lease control URL must be credential-free HTTP(S)",
    ) -> None:
        base, scheme, hostname = validate_control_url(
            control_url,
            error_message=control_url_error,
        )
        timeout = float(timeout_seconds)
        if timeout <= 0:
            raise ValueError("proxy lease timeout must be positive")
        self.control_url = base
        self._control_scheme = scheme
        self._control_hostname = hostname
        self.timeout_seconds = timeout
        self._session = session
        self._owns_session = False
        if self._session is not None:
            self._session.trust_env = False

    def _http(self) -> Any:
        if self._session is None:
            self._session = new_control_session()
            self._owns_session = True
        return self._session

    def close_session(self) -> None:
        """Close an internally owned HTTP session without touching injected doubles."""
        if self._owns_session and self._session is not None:
            close = getattr(self._session, "close", None)
            self._session = None
            self._owns_session = False
            if callable(close):
                try:
                    close()
                except Exception:  # noqa: BLE001 - best-effort pool teardown
                    pass

    def __enter__(self) -> "BaseLeaseClient":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> bool:
        self.close_session()
        return False

    def request_control(
        self,
        method: str,
        path: str,
        *,
        headers: Mapping[str, str],
        payload: Optional[Mapping[str, Any]] = None,
    ) -> Any:
        """Issue one non-redirecting control request to ``self.control_url``."""
        return self._http().request(
            method,
            f"{self.control_url}{path}",
            json=None if payload is None else dict(payload),
            headers=dict(headers),
            timeout=self.timeout_seconds,
            allow_redirects=False,
        )


__all__ = [
    "BaseLeaseClient",
    "build_authenticated_proxy_url",
    "close_lease_with_polling",
    "new_control_session",
    "validate_control_url",
    "validate_lease_proxy_url",
]
