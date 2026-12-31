#!/usr/bin/env python3
"""Read-only CLI report for Decodo (formerly Smartproxy) residential proxy traffic.

Queries official Decodo Public API v2 endpoints:
  - GET  /v2/subscriptions
  - GET  /v2/sub-users
  - POST /api/v2/statistics/traffic (groupBy=day|hour and groupBy=target)

Optionally appends read-only daily totals from local proxy-filter ``bytes.json``
state files on this host for quick side-by-side comparison.

Stdlib-only (Python 3.12). Never prints or logs API keys, passwords, or tokens.
"""

from __future__ import annotations

import argparse
import json
import os
import stat
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Mapping

DEFAULT_BASE_URL = "https://api.decodo.com"
DEFAULT_API_KEY_FILE = Path("/root/.config/decodo/api_key")
DEFAULT_PROXY_TYPE = "residential_proxies"
DEFAULT_TIMEOUT_SECONDS = 20.0
MAX_DAYS = 180
DECIMAL_GB = 1_000_000_000.0
MSK_TZ = timezone(timedelta(hours=3))

def _path_exists_safe(path: Path) -> bool:
    try:
        return path.exists()
    except OSError:
        return False


def _resolve_gateway_bytes(preferred: str, legacy: str) -> Path:
    pref = Path(preferred)
    if _path_exists_safe(pref):
        return pref
    leg = Path(legacy)
    return leg if _path_exists_safe(leg) else pref


def _resolve_shared_dp_gateway_bytes(preferred: str, legacy: str) -> Path:
    active = Path("/var/lib/dpf/data-platform/active")
    pref = Path(preferred)
    if _path_exists_safe(active) and _path_exists_safe(pref):
        return pref
    leg = Path(legacy)
    return leg if _path_exists_safe(leg) else pref


DEFAULT_LOCAL_GATEWAYS: dict[str, Path] = {
    "SofaScore (актуалка)": _resolve_gateway_bytes(
        "/var/lib/dpf/sofascore/gateway-state/bytes.json",
        "/root/sofascore-runtime/gateway-state/bytes.json",
    ),
    "SofaScore (история)": _resolve_gateway_bytes(
        "/var/lib/dpf/sofascore/gateway-state-history/bytes.json",
        "/root/sofascore-runtime/gateway-state-history/bytes.json",
    ),
    "SofaScore (игроки/тепл.)": _resolve_gateway_bytes(
        "/var/lib/dpf/sofascore/gateway-state-players/bytes.json",
        "/root/sofascore-runtime/gateway-state-players/bytes.json",
    ),
    "Transfermarkt": _resolve_gateway_bytes(
        "/var/lib/dpf/transfermarkt/gateway-state/bytes.json",
        "/root/transfermarkt-runtime/gateway-state/bytes.json",
    ),
    "FBref": _resolve_shared_dp_gateway_bytes(
        "/var/lib/dpf/data-platform/logs/fbref/proxy_filter/bytes.json",
        "/root/dpf-whoscored-merge/logs/fbref/proxy_filter/bytes.json",
    ),
    "ClubElo": _resolve_gateway_bytes(
        "/var/lib/dpf/clubelo/gateway-state/bytes.json",
        "/root/clubelo-runtime/gateway/state/bytes.json",
    ),
    "Общий proxy_filter": _resolve_shared_dp_gateway_bytes(
        "/var/lib/dpf/data-platform/logs/proxy_filter/bytes.json",
        "/root/dpf-whoscored-merge/logs/proxy_filter/bytes.json",
    ),
}

_WRAPPER_KEYS = (
    "data",
    "results",
    "items",
    "rows",
    "targets",
    "sub_users",
    "subUsers",
    "subscriptions",
)

_GB_KEYS = ("traffic_gb", "total_gb", "used_gb", "gb", "traffic")
_BYTE_KEYS = ("rx_tx_bytes", "total_bytes", "traffic_bytes", "bytes")
_RX_BYTE_KEYS = ("download_bytes", "rx_bytes", "bytes_down", "down_bytes")
_TX_BYTE_KEYS = ("upload_bytes", "tx_bytes", "bytes_up", "up_bytes")
_REQUEST_KEYS = ("requests", "request_count", "total_requests", "count")
_PERIOD_KEYS = ("key", "date", "period", "timestamp", "day", "hour", "time", "bucket")
_TARGET_KEYS = ("key", "target", "domain", "host", "url", "name")


class DecodoConfigError(RuntimeError):
    """Raised when configuration or API key loading fails."""


@dataclass(frozen=True)
class DecodoApiError(RuntimeError):
    """Sanitized error from a Decodo API call."""

    endpoint: str
    status: int | None
    message: str

    def __str__(self) -> str:
        prefix = f"HTTP {self.status}" if self.status is not None else "network/parse error"
        return f"{self.endpoint}: {prefix}: {self.message}"


def scrub_secret(text: str, secret: str) -> str:
    """Replace any occurrence of ``secret`` inside ``text`` with ``[REDACTED]``."""
    if not text or not secret:
        return text
    return text.replace(secret, "[REDACTED]")


def _strip_matching_quotes(value: str) -> str:
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        return value[1:-1].strip()
    return value


def _parse_api_key_text(text: str) -> str:
    candidates: list[str] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if line.startswith("DECODO_API_KEY="):
            value = line.split("=", 1)[1].strip()
            candidates.append(_strip_matching_quotes(value))
        else:
            candidates.append(_strip_matching_quotes(line))
    non_empty = [c for c in candidates if c]
    if not non_empty:
        raise DecodoConfigError("Файл ключа Decodo пуст или содержит только комментарии.")
    if len(non_empty) > 1:
        raise DecodoConfigError(
            "В файле ключа Decodo найдено несколько строк со значениями; "
            "оставьте один ключ."
        )
    return non_empty[0]


def _read_api_key_file(path: Path, *, strict_perms: bool) -> tuple[str, list[str]]:
    if not path.exists():
        raise DecodoConfigError(f"Файл ключа Decodo не найден: {path}")
    if not path.is_file():
        raise DecodoConfigError(f"Путь к ключу Decodo не является обычным файлом: {path}")

    warnings: list[str] = []
    st = os.stat(path)
    if st.st_mode & 0o077:
        mode_oct = oct(stat.S_IMODE(st.st_mode))
        msg = (
            f"Слишком широкие права на файл ключа {path} ({mode_oct}); "
            "рекомендуется chmod 600."
        )
        if strict_perms:
            raise DecodoConfigError(msg)
        warnings.append(msg)

    try:
        content = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise DecodoConfigError(f"Не удалось прочитать файл ключа {path}: {exc}") from exc
    return _parse_api_key_text(content), warnings


def load_api_key(
    api_key_file: Path | None = None,
    env: Mapping[str, str] | None = None,
    *,
    strict_perms: bool = False,
) -> tuple[str, list[str]]:
    """Load the Decodo API key without ever exposing it via CLI arguments.

    Resolution order:
      1. Explicit ``api_key_file`` argument (must exist and be a regular file).
      2. ``DECODO_API_KEY_FILE`` environment variable (if set).
      3. ``DEFAULT_API_KEY_FILE`` if it exists.
      4. ``DECODO_API_KEY`` environment variable fallback.
    """
    env_map = os.environ if env is None else env

    if api_key_file is not None:
        return _read_api_key_file(Path(api_key_file), strict_perms=strict_perms)

    env_file = (env_map.get("DECODO_API_KEY_FILE") or "").strip()
    if env_file:
        return _read_api_key_file(Path(env_file), strict_perms=strict_perms)

    if DEFAULT_API_KEY_FILE.exists():
        return _read_api_key_file(DEFAULT_API_KEY_FILE, strict_perms=strict_perms)

    env_key = _strip_matching_quotes((env_map.get("DECODO_API_KEY") or "").strip())
    if env_key:
        return env_key, []

    raise DecodoConfigError(
        f"Ключ Decodo API не найден. Сохраните его в {DEFAULT_API_KEY_FILE} "
        "(права chmod 600) или укажите --api-key-file / DECODO_API_KEY_FILE / "
        "DECODO_API_KEY."
    )


OpenerFunc = Callable[[urllib.request.Request, float], Any]


def _default_opener(req: urllib.request.Request, timeout: float) -> Any:
    return urllib.request.urlopen(req, timeout=timeout)  # noqa: S310


class DecodoApiClient:
    """Minimal read-only HTTP client for Decodo Public API v2."""

    def __init__(
        self,
        api_key: str,
        *,
        base_url: str = DEFAULT_BASE_URL,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        opener: OpenerFunc | None = None,
    ) -> None:
        if not api_key or not api_key.strip():
            raise DecodoConfigError("Пустой API-ключ Decodo.")
        self._api_key = api_key.strip()
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._opener = opener if opener is not None else _default_opener

    def _request_json(
        self,
        method: str,
        endpoint: str,
        body: Mapping[str, Any] | None = None,
    ) -> Any:
        url = f"{self.base_url}{endpoint}"
        headers = {
            "Authorization": self._api_key,
            "Accept": "application/json",
            "User-Agent": "data-platform-football-decodo-report/1.0",
        }
        data: bytes | None = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body).encode("utf-8")

        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self._opener(req, self.timeout) as resp:
                raw_bytes = resp.read()
        except urllib.error.HTTPError as exc:
            status = getattr(exc, "code", None)
            detail = ""
            try:
                with exc:
                    body_bytes = exc.read()
                    if isinstance(body_bytes, (bytes, bytearray)):
                        detail = body_bytes.decode("utf-8", errors="replace").strip()
            except Exception:
                detail = str(getattr(exc, "reason", "") or "")
            if not detail:
                detail = str(getattr(exc, "reason", "") or "HTTP error")
            sanitized = scrub_secret(detail, self._api_key)[:300]
            raise DecodoApiError(endpoint=endpoint, status=status, message=sanitized) from None
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            sanitized = scrub_secret(str(exc), self._api_key)[:300]
            raise DecodoApiError(endpoint=endpoint, status=None, message=sanitized) from None

        try:
            raw_text = (
                raw_bytes.decode("utf-8")
                if isinstance(raw_bytes, (bytes, bytearray))
                else str(raw_bytes)
            )
            return json.loads(raw_text)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            sanitized = scrub_secret(str(exc), self._api_key)[:300]
            raise DecodoApiError(
                endpoint=endpoint,
                status=None,
                message=f"Некорректный JSON-ответ: {sanitized}",
            ) from None

    def get_subscriptions(self) -> Any:
        return self._request_json("GET", "/v2/subscriptions")

    def get_sub_users(self) -> Any:
        return self._request_json("GET", "/v2/sub-users")

    def get_traffic_statistics(
        self,
        *,
        proxy_type: str,
        start_utc: str,
        end_utc: str,
        group_by: str,
    ) -> Any:
        return self._request_json(
            "POST",
            "/api/v2/statistics/traffic",
            {
                "proxyType": proxy_type,
                "startDate": start_utc,
                "endDate": end_utc,
                "groupBy": group_by,
            },
        )

    def get_target_statistics(
        self,
        *,
        proxy_type: str,
        start_utc: str,
        end_utc: str,
        limit: int,
        search: str | None = None,
    ) -> Any:
        # Decodo's /api/v2/statistics/targets returns bare domain strings with zero
        # byte totals; /api/v2/statistics/traffic with groupBy="target" returns
        # per-domain rx_bytes/tx_bytes/rx_tx_bytes/requests.
        del search  # Applied client-side in parse_targets().
        return self._request_json(
            "POST",
            "/api/v2/statistics/traffic",
            {
                "proxyType": proxy_type,
                "startDate": start_utc,
                "endDate": end_utc,
                "groupBy": "target",
                "limit": max(100, limit),
            },
        )


def _to_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return None
        try:
            return float(stripped)
        except ValueError:
            return None
    return None


def _to_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    num = _to_float(value)
    return int(num) if num is not None else None


def _first_present(mapping: Mapping[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return None


def _extract_items(payload: Any, *, _depth: int = 0) -> list[dict[str, Any]]:
    if _depth > 3 or payload is None:
        return []
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if isinstance(payload, dict):
        for key in _WRAPPER_KEYS:
            if key not in payload:
                continue
            nested = payload[key]
            if isinstance(nested, list):
                return [item for item in nested if isinstance(item, dict)]
            if isinstance(nested, dict):
                extracted = _extract_items(nested, _depth=_depth + 1)
                if extracted:
                    return extracted
        # Single object fallback only if it looks like a record rather than an empty dict.
        if payload:
            return [payload]
    return []


def _bytes_or_gb_to_gb(item: Mapping[str, Any]) -> float | None:
    byte_val = _to_float(_first_present(item, _BYTE_KEYS))
    if byte_val is not None:
        return byte_val / DECIMAL_GB

    rx_val = _to_float(_first_present(item, _RX_BYTE_KEYS))
    tx_val = _to_float(_first_present(item, _TX_BYTE_KEYS))
    if rx_val is not None or tx_val is not None:
        return ((rx_val or 0.0) + (tx_val or 0.0)) / DECIMAL_GB

    gb_val = _to_float(_first_present(item, _GB_KEYS))
    if gb_val is not None:
        return gb_val

    return None


def parse_subscriptions(payload: Any) -> list[dict[str, Any]]:
    """Normalize subscription quota rows using safe non-secret fields only."""
    rows: list[dict[str, Any]] = []
    for item in _extract_items(payload):
        used_gb = _bytes_or_gb_to_gb(item)
        limit_gb = _to_float(_first_present(item, ("traffic_limit", "traffic_limit_gb", "limit_gb")))
        remaining_gb: float | None = None
        usage_pct: float | None = None
        if used_gb is not None and limit_gb is not None:
            remaining_gb = round(limit_gb - used_gb, 4)
            if limit_gb > 0:
                usage_pct = round((used_gb / limit_gb) * 100.0, 2)
        rows.append(
            {
                "service_type": item.get("service_type") or item.get("proxy_type") or "",
                "traffic_gb": round(used_gb, 4) if used_gb is not None else None,
                "traffic_limit_gb": round(limit_gb, 4) if limit_gb is not None else None,
                "remaining_gb": remaining_gb,
                "usage_pct": usage_pct,
                "proxy_users_limit": _to_int(item.get("proxy_users_limit")),
                "valid_from": str(item.get("valid_from") or ""),
                "valid_until": str(
                    item.get("valid_until") or item.get("expires_at") or ""
                ),
            }
        )
    return rows


def parse_sub_users(payload: Any) -> list[dict[str, Any]]:
    """Normalize sub-user rows, stripping any password/secret/token fields."""
    rows: list[dict[str, Any]] = []
    for item in _extract_items(payload):
        used_gb = _bytes_or_gb_to_gb(item)
        limit_gb = _to_float(_first_present(item, ("traffic_limit", "traffic_limit_gb", "limit_gb")))
        rows.append(
            {
                "id": _to_int(item.get("id")),
                "username": str(item.get("username") or ""),
                "status": str(item.get("status") or ""),
                "service_type": str(item.get("service_type") or ""),
                "traffic_gb": round(used_gb, 4) if used_gb is not None else 0.0,
                "traffic_limit_gb": round(limit_gb, 4) if limit_gb is not None else None,
                "traffic_count_from": str(item.get("traffic_count_from") or ""),
            }
        )
    rows.sort(key=lambda r: float(r["traffic_gb"]), reverse=True)
    return rows


def parse_traffic_series(
    payload: Any,
    *,
    group_by: str = "day",
) -> list[dict[str, Any]]:
    """Normalize chronological traffic series (by day or hour)."""
    rows: list[dict[str, Any]] = []
    for item in _extract_items(payload):
        period_raw = _first_present(item, _PERIOD_KEYS)
        period = str(period_raw) if period_raw is not None else ""
        if group_by == "day" and period.endswith(" 00:00:00"):
            period = period[: -len(" 00:00:00")]
        traffic_gb = _bytes_or_gb_to_gb(item)
        requests = _to_int(_first_present(item, _REQUEST_KEYS))
        if not period and traffic_gb is None and requests is None:
            continue
        rows.append(
            {
                "period": period,
                "traffic_gb": round(traffic_gb, 4) if traffic_gb is not None else 0.0,
                "requests": requests,
            }
        )
    rows.sort(key=lambda r: r["period"])
    return rows


def parse_targets(
    payload: Any,
    *,
    top_n: int = 15,
    search: str | None = None,
) -> list[dict[str, Any]]:
    """Normalize top target domains sorted by GB descending."""
    if top_n < 1:
        raise ValueError("top_n must be >= 1")
    needle = (search or "").strip().lower()
    rows: list[dict[str, Any]] = []
    for item in _extract_items(payload):
        target_raw = _first_present(item, _TARGET_KEYS)
        target = str(target_raw) if target_raw is not None else ""
        traffic_gb = _bytes_or_gb_to_gb(item)
        requests = _to_int(_first_present(item, _REQUEST_KEYS))
        if not target and traffic_gb is None:
            continue
        normalized_target = target or "(unknown)"
        if needle and needle not in normalized_target.lower():
            continue
        rows.append(
            {
                "target": normalized_target,
                "traffic_gb": round(traffic_gb, 6) if traffic_gb is not None else 0.0,
                "requests": requests,
            }
        )
    rows.sort(key=lambda r: float(r["traffic_gb"]), reverse=True)
    total_gb = sum(float(r["traffic_gb"]) for r in rows)
    result: list[dict[str, Any]] = []
    for row in rows[:top_n]:
        gb = float(row["traffic_gb"])
        share_pct = round((gb / total_gb) * 100.0, 2) if total_gb > 0 else 0.0
        result.append(
            {
                "target": row["target"],
                "traffic_gb": round(gb, 4),
                "share_pct": share_pct,
                "requests": row["requests"],
            }
        )
    return result


def load_local_gateways(paths: Mapping[str, Path]) -> list[dict[str, Any]]:
    """Read local proxy-filter ``bytes.json`` files for comparison (best-effort)."""
    results: list[dict[str, Any]] = []
    for name, path in paths.items():
        if not path.exists():
            results.append(
                {
                    "name": name,
                    "status": "missing",
                    "day": "",
                    "daily_total_gb": None,
                    "daily_budget_gb": None,
                    "since_start_gb": None,
                }
            )
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            results.append(
                {
                    "name": name,
                    "status": f"error: {type(exc).__name__}",
                    "day": "",
                    "daily_total_gb": None,
                    "daily_budget_gb": None,
                    "since_start_gb": None,
                }
            )
            continue

        daily = data.get("daily") if isinstance(data, dict) else {}
        if not isinstance(daily, dict):
            daily = {}
        daily_bytes = _to_float(daily.get("total_bytes"))
        budget_bytes = _to_float(daily.get("budget_bytes"))
        total_mb = _to_float(data.get("total_mb")) if isinstance(data, dict) else None

        results.append(
            {
                "name": name,
                "status": "ok",
                "day": str(daily.get("day") or ""),
                "daily_total_gb": (
                    round(daily_bytes / DECIMAL_GB, 4) if daily_bytes is not None else None
                ),
                "daily_budget_gb": (
                    round(budget_bytes / DECIMAL_GB, 4)
                    if budget_bytes is not None
                    else None
                ),
                "since_start_gb": round(total_mb / 1000.0, 4) if total_mb is not None else None,
            }
        )
    return results


def _resolve_date_range(
    *,
    days: int,
    start: str | None,
    end: str | None,
    now_utc: datetime | None = None,
) -> tuple[datetime, datetime]:
    now = now_utc if now_utc is not None else datetime.now(timezone.utc)
    if start or end:
        if not (start and end):
            raise DecodoConfigError("Нужно указать оба параметра: --start и --end (YYYY-MM-DD).")
        try:
            start_dt = datetime.strptime(start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
            end_date = datetime.strptime(end, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except ValueError as exc:
            raise DecodoConfigError(
                "Даты --start и --end должны быть в формате YYYY-MM-DD."
            ) from exc
        end_dt = end_date.replace(hour=23, minute=59, second=59)
        if end_dt < start_dt:
            raise DecodoConfigError("--end не может быть раньше --start.")
        span_days = (end_date - start_dt).days + 1
        if span_days > MAX_DAYS:
            raise DecodoConfigError(
                f"Период не может превышать {MAX_DAYS} дней (запрошено {span_days})."
            )
        return start_dt, end_dt

    if days < 1 or days > MAX_DAYS:
        raise DecodoConfigError(f"--days должен быть от 1 до {MAX_DAYS} (получено {days}).")
    end_dt = now.replace(microsecond=0)
    start_dt = (end_dt - timedelta(days=days - 1)).replace(hour=0, minute=0, second=0)
    return start_dt, end_dt


def _fmt_utc_api(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _fmt_msk(dt: datetime) -> str:
    return dt.astimezone(MSK_TZ).strftime("%Y-%m-%d %H:%M МСК")


def collect_report(
    client: DecodoApiClient,
    *,
    start_utc: datetime,
    end_utc: datetime,
    proxy_type: str = DEFAULT_PROXY_TYPE,
    group_by: str = "day",
    top_n: int = 15,
    search: str | None = None,
    include_local_gateways: bool = False,
    gateway_paths: Mapping[str, Path] | None = None,
    warnings: list[str] | None = None,
) -> dict[str, Any]:
    """Query all 4 Decodo read-only endpoints independently and assemble a report."""
    start_str = _fmt_utc_api(start_utc)
    end_str = _fmt_utc_api(end_utc)

    errors: list[dict[str, Any]] = []
    succeeded = 0

    subscriptions: list[dict[str, Any]] = []
    try:
        subscriptions = parse_subscriptions(client.get_subscriptions())
        succeeded += 1
    except DecodoApiError as exc:
        errors.append({"endpoint": exc.endpoint, "status": exc.status, "message": exc.message})

    sub_users: list[dict[str, Any]] = []
    try:
        sub_users = parse_sub_users(client.get_sub_users())
        succeeded += 1
    except DecodoApiError as exc:
        errors.append({"endpoint": exc.endpoint, "status": exc.status, "message": exc.message})

    traffic_series: list[dict[str, Any]] = []
    try:
        traffic_series = parse_traffic_series(
            client.get_traffic_statistics(
                proxy_type=proxy_type,
                start_utc=start_str,
                end_utc=end_str,
                group_by=group_by,
            ),
            group_by=group_by,
        )
        succeeded += 1
    except DecodoApiError as exc:
        errors.append({"endpoint": exc.endpoint, "status": exc.status, "message": exc.message})

    targets: list[dict[str, Any]] = []
    try:
        targets = parse_targets(
            client.get_target_statistics(
                proxy_type=proxy_type,
                start_utc=start_str,
                end_utc=end_str,
                limit=top_n,
                search=search,
            ),
            top_n=top_n,
            search=search,
        )
        succeeded += 1
    except DecodoApiError as exc:
        errors.append({"endpoint": exc.endpoint, "status": exc.status, "message": exc.message})

    traffic_total_gb = round(sum(float(r["traffic_gb"]) for r in traffic_series), 4)
    local_gateways: list[dict[str, Any]] = []
    if include_local_gateways:
        paths = DEFAULT_LOCAL_GATEWAYS if gateway_paths is None else gateway_paths
        local_gateways = load_local_gateways(paths)

    return {
        "meta": {
            "proxy_type": proxy_type,
            "group_by": group_by,
            "start_utc": start_str,
            "end_utc": end_str,
            "start_msk": _fmt_msk(start_utc),
            "end_msk": _fmt_msk(end_utc),
            "units": "GB (decimal, 1 GB = 10^9 bytes)",
            "search": search or "",
            "endpoints_succeeded": succeeded,
            "endpoints_total": 4,
        },
        "subscriptions": subscriptions,
        "sub_users": sub_users,
        "traffic_series": traffic_series,
        "traffic_total_gb": traffic_total_gb,
        "targets": targets,
        "local_gateways": local_gateways,
        "warnings": list(warnings or []),
        "errors": errors,
    }


def _fmt_gb(value: float | None) -> str:
    if value is None:
        return "—"
    return f"{value:.3f}"


def format_report_table(report: Mapping[str, Any]) -> str:
    """Format the collected report as a compact Russian Markdown report."""
    meta = report.get("meta") or {}
    lines: list[str] = [
        "# Отчёт по трафику Decodo (read-only)",
        "",
        f"- **Период:** {meta.get('start_msk', '')} — {meta.get('end_msk', '')} "
        f"(UTC: `{meta.get('start_utc', '')}` — `{meta.get('end_utc', '')}`)",
        f"- **Тип прокси:** `{meta.get('proxy_type', '')}` | **Группировка:** `{meta.get('group_by', '')}` | **Единицы:** ГБ (десятичные)",
    ]
    if meta.get("search"):
        lines.append(f"- **Фильтр домена:** `{meta['search']}`")

    lines.extend(["", "## Подписка и квота"])
    subs = report.get("subscriptions") or []
    if not subs:
        lines.append("Нет данных по подписке.")
    else:
        lines.append("| Тип | Использовано, ГБ | Лимит, ГБ | Остаток, ГБ | Доля, % | Период |")
        lines.append("| :--- | ---: | ---: | ---: | ---: | :--- |")
        for sub in subs:
            period = " — ".join(p for p in (sub.get("valid_from"), sub.get("valid_until")) if p) or "—"
            pct = f"{sub['usage_pct']:.1f}%" if sub.get("usage_pct") is not None else "—"
            lines.append(
                f"| {sub.get('service_type') or '—'} | {_fmt_gb(sub.get('traffic_gb'))} "
                f"| {_fmt_gb(sub.get('traffic_limit_gb'))} | {_fmt_gb(sub.get('remaining_gb'))} "
                f"| {pct} | {period} |"
            )

    lines.extend(["", "## Субаккаунты"])
    sub_users = report.get("sub_users") or []
    if not sub_users:
        lines.append("Нет данных по субаккаунтам.")
    else:
        lines.append("| Субаккаунт | Статус | Трафик, ГБ | Лимит, ГБ | Считается с |")
        lines.append("| :--- | :--- | ---: | ---: | :--- |")
        for user in sub_users:
            limit_str = (
                _fmt_gb(user.get("traffic_limit_gb"))
                if user.get("traffic_limit_gb") is not None
                else "без лимита"
            )
            lines.append(
                f"| {user.get('username') or '—'} | {user.get('status') or '—'} "
                f"| {_fmt_gb(user.get('traffic_gb'))} | {limit_str} "
                f"| {user.get('traffic_count_from') or '—'} |"
            )

    lines.extend(["", f"## Расход по периодам ({meta.get('group_by', 'day')})"])
    series = report.get("traffic_series") or []
    if not series:
        lines.append("Нет данных по периодам.")
    else:
        lines.append("| Период | Трафик, ГБ | Запросы |")
        lines.append("| :--- | ---: | ---: |")
        for row in series:
            reqs = str(row["requests"]) if row.get("requests") is not None else "—"
            lines.append(f"| {row.get('period') or '—'} | {_fmt_gb(row.get('traffic_gb'))} | {reqs} |")
        lines.append(f"| **Итого** | **{_fmt_gb(report.get('traffic_total_gb'))}** | |")

    lines.extend(["", "## Топ целевых доменов"])
    targets = report.get("targets") or []
    if not targets:
        lines.append("Нет данных по целевым доменам.")
    else:
        lines.append("| Домен | Трафик, ГБ | Доля, % | Запросы |")
        lines.append("| :--- | ---: | ---: | ---: |")
        for row in targets:
            reqs = str(row["requests"]) if row.get("requests") is not None else "—"
            lines.append(
                f"| {row.get('target') or '—'} | {_fmt_gb(row.get('traffic_gb'))} "
                f"| {float(row.get('share_pct') or 0.0):.1f}% | {reqs} |"
            )

    local_gateways = report.get("local_gateways") or []
    if local_gateways:
        lines.extend(["", "## Локальные шлюзы (bytes.json на хосте)"])
        lines.append("| Шлюз | День | За день, ГБ | Лимит, ГБ | С запуска, ГБ | Статус |")
        lines.append("| :--- | :--- | ---: | ---: | ---: | :--- |")
        for gw in local_gateways:
            lines.append(
                f"| {gw.get('name') or '—'} | {gw.get('day') or '—'} "
                f"| {_fmt_gb(gw.get('daily_total_gb'))} | {_fmt_gb(gw.get('daily_budget_gb'))} "
                f"| {_fmt_gb(gw.get('since_start_gb'))} | {gw.get('status') or '—'} |"
            )

    warnings = report.get("warnings") or []
    if warnings:
        lines.extend(["", "## Предупреждения"])
        for msg in warnings:
            lines.append(f"- {msg}")

    errors = report.get("errors") or []
    if errors:
        lines.extend(["", "## Ошибки API"])
        for err in errors:
            status = f"HTTP {err['status']}" if err.get("status") is not None else "ошибка сети/парсинга"
            lines.append(f"- `{err.get('endpoint', '')}` ({status}): {err.get('message', '')}")

    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read-only отчёт по расходу трафика Decodo Public API v2."
    )
    parser.add_argument(
        "--days",
        type=int,
        default=7,
        help=f"Глубина отчёта в днях (1..{MAX_DAYS}, по умолчанию: 7).",
    )
    parser.add_argument("--start", help="Дата начала YYYY-MM-DD (UTC, вместе с --end).")
    parser.add_argument("--end", help="Дата конца YYYY-MM-DD (UTC, вместе с --start).")
    parser.add_argument(
        "--group-by",
        choices=("day", "hour"),
        default="day",
        help="Группировка статистики трафика (по умолчанию: day).",
    )
    parser.add_argument(
        "--proxy-type",
        default=DEFAULT_PROXY_TYPE,
        help=f"Тип прокси в Decodo API (по умолчанию: {DEFAULT_PROXY_TYPE}).",
    )
    parser.add_argument(
        "--top",
        type=int,
        default=15,
        help="Количество доменов в топе (по умолчанию: 15).",
    )
    parser.add_argument(
        "--search",
        default=None,
        help="Опциональный фильтр целевых доменов.",
    )
    parser.add_argument(
        "--api-key-file",
        type=Path,
        default=None,
        help=f"Путь к файлу с ключом API (по умолчанию: {DEFAULT_API_KEY_FILE}).",
    )
    parser.add_argument(
        "--strict-perms",
        action="store_true",
        help="Завершать с ошибкой, если права на файл ключа шире 0600.",
    )
    parser.add_argument(
        "--base-url",
        default=DEFAULT_BASE_URL,
        help=f"Базовый URL API Decodo (по умолчанию: {DEFAULT_BASE_URL}).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_SECONDS,
        help=f"Таймаут HTTP-запросов в секундах (по умолчанию: {DEFAULT_TIMEOUT_SECONDS}).",
    )
    parser.add_argument(
        "--with-local-gateways",
        action="store_true",
        help="Добавить сводку локальных proxy-filter шлюзов из bytes.json.",
    )
    parser.add_argument(
        "--format",
        dest="output_format",
        choices=("table", "json"),
        default="table",
        help="Формат вывода: table или json (по умолчанию: table).",
    )
    return parser


def main(
    argv: list[str] | None = None,
    *,
    opener: OpenerFunc | None = None,
    gateway_paths: Mapping[str, Path] | None = None,
    now_utc: datetime | None = None,
) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.top < 1:
        print("Ошибка конфигурации: --top должен быть >= 1.", file=sys.stderr)
        return 2
    if args.timeout <= 0:
        print("Ошибка конфигурации: --timeout должен быть > 0.", file=sys.stderr)
        return 2

    try:
        start_utc, end_utc = _resolve_date_range(
            days=args.days,
            start=args.start,
            end=args.end,
            now_utc=now_utc,
        )
        api_key, warnings = load_api_key(
            args.api_key_file,
            strict_perms=args.strict_perms,
        )
    except DecodoConfigError as exc:
        print(f"Ошибка конфигурации: {exc}", file=sys.stderr)
        return 2

    client = DecodoApiClient(
        api_key,
        base_url=args.base_url,
        timeout=args.timeout,
        opener=opener,
    )
    report = collect_report(
        client,
        start_utc=start_utc,
        end_utc=end_utc,
        proxy_type=args.proxy_type,
        group_by=args.group_by,
        top_n=args.top,
        search=args.search,
        include_local_gateways=args.with_local_gateways,
        gateway_paths=gateway_paths,
        warnings=warnings,
    )

    if args.output_format == "json":
        rendered = json.dumps(report, ensure_ascii=False, indent=2)
    else:
        rendered = format_report_table(report)

    print(scrub_secret(rendered, api_key))
    return 0 if report["meta"]["endpoints_succeeded"] > 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
