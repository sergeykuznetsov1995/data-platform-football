"""Unit tests for the read-only Decodo Public API v2 traffic report CLI."""

from __future__ import annotations

import io
import json
import os
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import pytest

from scripts import decodo_traffic_report as mod


class _FakeResponse:
    def __init__(self, payload: object) -> None:
        self._body = (
            payload
            if isinstance(payload, (bytes, bytearray))
            else json.dumps(payload).encode("utf-8")
        )

    def read(self) -> bytes:
        return bytes(self._body)

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *_: object) -> bool:
        return False


def _make_opener(routes: dict[str, object]):
    calls: list[dict[str, object]] = []

    def opener(req: urllib.request.Request, timeout: float):
        url = req.full_url
        body = json.loads(req.data.decode("utf-8")) if req.data else None
        calls.append(
            {
                "method": req.get_method(),
                "url": url,
                "headers": dict(req.header_items()),
                "body": body,
                "timeout": timeout,
            }
        )
        if url.endswith("/api/v2/statistics/traffic") and isinstance(body, dict):
            group_by = body.get("groupBy")
            grouped_key = f"/api/v2/statistics/traffic#{group_by}"
            if grouped_key in routes:
                response = routes[grouped_key]
                if isinstance(response, Exception):
                    raise response
                return _FakeResponse(response)
        for suffix, response in routes.items():
            if url.endswith(suffix):
                if isinstance(response, Exception):
                    raise response
                return _FakeResponse(response)
        raise urllib.error.HTTPError(
            url, 404, "Not Found", hdrs=None, fp=io.BytesIO(b'{"error":"not found"}')
        )

    return opener, calls


def _write_key_file(path: Path, content: str, mode: int = 0o600) -> Path:
    path.write_text(content, encoding="utf-8")
    os.chmod(path, mode)
    return path


def test_load_api_key_bare_file_with_600(tmp_path: Path):
    key_file = _write_key_file(tmp_path / "api_key", "test-decodo-key-123\n", 0o600)
    key, warnings = mod.load_api_key(key_file, env={})
    assert key == "test-decodo-key-123"
    assert warnings == []


def test_load_api_key_kv_with_comments_and_quotes(tmp_path: Path):
    key_file = _write_key_file(
        tmp_path / "api_key",
        '# Decodo API key\n\nDECODO_API_KEY="quoted-secret-key"\n',
        0o600,
    )
    key, warnings = mod.load_api_key(key_file, env={})
    assert key == "quoted-secret-key"
    assert warnings == []


def test_load_api_key_env_fallback(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    monkeypatch.setattr(mod, "DEFAULT_API_KEY_FILE", tmp_path / "does-not-exist")
    key, warnings = mod.load_api_key(None, env={"DECODO_API_KEY": "env-secret-key"})
    assert key == "env-secret-key"
    assert warnings == []


def test_load_api_key_missing_raises(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    monkeypatch.setattr(mod, "DEFAULT_API_KEY_FILE", tmp_path / "missing")
    with pytest.raises(mod.DecodoConfigError):
        mod.load_api_key(None, env={})


def test_load_api_key_loose_perms_warns_and_fails_strict(tmp_path: Path):
    key_file = _write_key_file(tmp_path / "api_key", "secret-val\n", 0o644)
    key, warnings = mod.load_api_key(key_file, env={}, strict_perms=False)
    assert key == "secret-val"
    assert any("chmod 600" in w for w in warnings)

    with pytest.raises(mod.DecodoConfigError, match="chmod 600"):
        mod.load_api_key(key_file, env={}, strict_perms=True)


def test_secret_scrubbing_on_http_error(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    secret = "SUPER_SECRET_DECODO_TOKEN_9876"
    key_file = _write_key_file(tmp_path / "api_key", secret, 0o600)
    http_err = urllib.error.HTTPError(
        "https://api.decodo.com/v2/subscriptions",
        401,
        f"Unauthorized for {secret}",
        hdrs=None,
        fp=io.BytesIO(f'{{"message": "Invalid token {secret}"}}'.encode("utf-8")),
    )
    opener, _ = _make_opener(
        {
            "/v2/subscriptions": http_err,
            "/v2/sub-users": [],
            "/api/v2/statistics/traffic": {"data": []},
            "/api/v2/statistics/targets": {"data": []},
        }
    )

    rc = mod.main(
        ["--api-key-file", str(key_file), "--format", "json"],
        opener=opener,
    )
    out = capsys.readouterr().out
    assert rc == 0
    assert secret not in out
    parsed = json.loads(out)
    assert len(parsed["errors"]) == 1
    assert "[REDACTED]" in parsed["errors"][0]["message"]


def test_parse_subscriptions_string_values():
    payload = [
        {
            "service_type": "residential_proxies",
            "traffic_limit": "50",
            "traffic": "12.5",
            "proxy_users_limit": 5,
            "valid_from": "2026-12-01",
            "valid_until": "2027-01-01",
        }
    ]
    rows = mod.parse_subscriptions(payload)
    assert rows == [
        {
            "service_type": "residential_proxies",
            "traffic_gb": 12.5,
            "traffic_limit_gb": 50.0,
            "remaining_gb": 37.5,
            "usage_pct": 25.0,
            "proxy_users_limit": 5,
            "valid_from": "2026-12-01",
            "valid_until": "2027-01-01",
        }
    ]


def test_parse_sub_users_strips_secrets_and_sorts():
    payload = [
        {
            "id": 1,
            "username": "tm_user",
            "password": "MUST_NOT_LEAK_PASSWORD",
            "token": "MUST_NOT_LEAK_TOKEN",
            "status": "active",
            "service_type": "residential_proxies",
            "traffic_limit": None,
            "traffic": 0.42,
            "traffic_count_from": "2026-12-01 00:00:00",
        },
        {
            "id": 2,
            "username": "whoscored_user",
            "status": "active",
            "service_type": "residential_proxies",
            "traffic_limit": 20,
            "traffic": 6.85,
            "traffic_count_from": "2026-12-01 00:00:00",
        },
    ]
    rows = mod.parse_sub_users(payload)
    assert [r["username"] for r in rows] == ["whoscored_user", "tm_user"]
    assert rows[1]["traffic_limit_gb"] is None
    serialized = json.dumps(rows)
    assert "MUST_NOT_LEAK" not in serialized
    assert "password" not in rows[1]
    assert "token" not in rows[1]


def test_parse_traffic_series_handles_gb_and_bytes_and_wrappers():
    gb_payload = {
        "data": [
            {"date": "2026-12-23", "traffic": 2.1, "requests": 1000},
            {"date": "2026-12-21", "traffic": 1.5, "requests": 700},
        ]
    }
    rows_gb = mod.parse_traffic_series(gb_payload)
    assert [r["period"] for r in rows_gb] == ["2026-12-21", "2026-12-23"]
    assert rows_gb[0]["traffic_gb"] == 1.5
    assert rows_gb[1]["requests"] == 1000

    bytes_payload = [
        {"timestamp": "2026-12-22 10:00:00", "download_bytes": 400_000_000, "upload_bytes": 100_000_000},
    ]
    rows_bytes = mod.parse_traffic_series(bytes_payload)
    assert rows_bytes == [
        {"period": "2026-12-22 10:00:00", "traffic_gb": 0.5, "requests": None}
    ]


def test_parse_targets_normalizes_shares_and_truncates():
    payload = {
        "data": {
            "items": [
                {"domain": "www.sofascore.com", "traffic_bytes": 1_500_000_000, "requests": 500},
                {"target": "www.whoscored.com", "traffic_gb": 6.5, "requests": 2000},
                {"host": "fbref.com", "bytes": 2_000_000_000, "count": 300},
            ]
        }
    }
    rows = mod.parse_targets(payload, top_n=2)
    assert len(rows) == 2
    assert rows[0]["target"] == "www.whoscored.com"
    assert rows[0]["share_pct"] == 65.0
    assert rows[1]["target"] == "fbref.com"
    assert rows[1]["share_pct"] == 20.0
    assert rows[1]["requests"] == 300


def test_parse_traffic_series_live_decodo_key_and_rx_tx_bytes():
    payload = {
        "metadata": {
            "total_items": 2,
            "sort_by": "grouping_key",
            "sort_order": "desc",
        },
        "data": [
            {
                "key": "2026-12-23 00:00:00",
                "rx_bytes": 2_145_134_304,
                "tx_bytes": 104_338_847,
                "rx_tx_bytes": 2_249_473_151,
                "requests": 9507,
            },
            {
                "key": "2026-12-22 00:00:00",
                "rx_bytes": 3_009_480_323,
                "tx_bytes": 156_112_351,
                "rx_tx_bytes": 3_165_592_674,
                "requests": 17468,
            },
        ],
    }
    rows_day = mod.parse_traffic_series(payload, group_by="day")
    assert rows_day == [
        {"period": "2026-12-22", "traffic_gb": 3.1656, "requests": 17468},
        {"period": "2026-12-23", "traffic_gb": 2.2495, "requests": 9507},
    ]

    rows_hour = mod.parse_traffic_series(payload, group_by="hour")
    assert [r["period"] for r in rows_hour] == [
        "2026-12-22 00:00:00",
        "2026-12-23 00:00:00",
    ]


def test_parse_targets_live_decodo_group_by_target_and_search():
    # Live API returns rows sorted alphabetically by grouping_key descending.
    payload = {
        "metadata": {"total_items": 3, "sort_by": "grouping_key", "sort_order": "desc"},
        "data": [
            {
                "key": "whoscored.com",
                "rx_bytes": 2_063_254_872,
                "tx_bytes": 44_314_844,
                "rx_tx_bytes": 2_107_569_716,
                "requests": 4235,
            },
            {
                "key": "sofascore.com",
                "rx_bytes": 1_484_217_294,
                "tx_bytes": 101_826_430,
                "rx_tx_bytes": 1_586_043_724,
                "requests": 8059,
            },
            {
                "key": "challenges.cloudflare.com",
                "rx_bytes": 4_700_000_000,
                "tx_bytes": 181_000_000,
                "rx_tx_bytes": 4_881_000_000,
                "requests": 5451,
            },
        ],
    }
    rows = mod.parse_targets(payload, top_n=2)
    assert [r["target"] for r in rows] == ["challenges.cloudflare.com", "whoscored.com"]
    assert rows[0]["traffic_gb"] == 4.881
    assert rows[1]["traffic_gb"] == 2.1076
    assert rows[1]["requests"] == 4235

    filtered = mod.parse_targets(payload, top_n=10, search="SCOR")
    assert [r["target"] for r in filtered] == ["whoscored.com", "sofascore.com"]
    assert round(sum(r["share_pct"] for r in filtered), 1) == 100.0


def test_partial_failure_returns_zero_and_all_fail_returns_one(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    key_file = _write_key_file(tmp_path / "api_key", "ok-token", 0o600)
    forbidden = urllib.error.HTTPError(
        "https://api.decodo.com/api/v2/statistics/traffic",
        403,
        "Forbidden",
        hdrs=None,
        fp=io.BytesIO(b'{"message":"forbidden"}'),
    )
    opener_partial, _ = _make_opener(
        {
            "/v2/subscriptions": [{"traffic_limit": "50", "traffic": "10"}],
            "/v2/sub-users": [{"id": 1, "username": "main", "status": "active", "traffic": 10}],
            "/api/v2/statistics/traffic#day": [{"key": "2026-12-23 00:00:00", "rx_tx_bytes": 2_500_000_000}],
            "/api/v2/statistics/traffic#target": forbidden,
        }
    )
    rc_partial = mod.main(
        ["--api-key-file", str(key_file), "--format", "json"],
        opener=opener_partial,
    )
    data_partial = json.loads(capsys.readouterr().out)
    assert rc_partial == 0
    assert data_partial["meta"]["endpoints_succeeded"] == 3
    assert data_partial["traffic_total_gb"] == 2.5
    assert data_partial["traffic_series"][0]["period"] == "2026-12-23"
    assert data_partial["errors"][0]["status"] == 403

    opener_fail, _ = _make_opener(
        {
            "/v2/subscriptions": urllib.error.URLError("dns failed"),
            "/v2/sub-users": urllib.error.URLError("dns failed"),
            "/api/v2/statistics/traffic": urllib.error.URLError("dns failed"),
        }
    )
    rc_fail = mod.main(
        ["--api-key-file", str(key_file), "--format", "table"],
        opener=opener_fail,
    )
    out_fail = capsys.readouterr().out
    assert rc_fail == 1
    assert "Ошибки API" in out_fail


def test_end_to_end_table_and_local_gateways(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    key_file = _write_key_file(tmp_path / "api_key", "live-like-key", 0o600)
    gw_ok = tmp_path / "gw_ok.json"
    gw_ok.write_text(
        json.dumps(
            {
                "total_mb": 1250.5,
                "daily": {
                    "day": "2026-12-23",
                    "total_bytes": 350_000_000,
                    "budget_bytes": 2_000_000_000,
                },
            }
        ),
        encoding="utf-8",
    )
    gw_missing = tmp_path / "gw_missing.json"

    opener, calls = _make_opener(
        {
            "/v2/subscriptions": [
                {
                    "service_type": "residential_proxies",
                    "traffic_limit": "100",
                    "traffic": "15.25",
                    "valid_from": "2026-12-01",
                }
            ],
            "/v2/sub-users": [
                {"id": 7, "username": "dpf_main", "status": "active", "traffic": 15.25}
            ],
            "/api/v2/statistics/traffic#day": {
                "data": [{"key": "2026-12-22 00:00:00", "rx_tx_bytes": 3_400_000_000, "requests": 1200}]
            },
            "/api/v2/statistics/traffic#target": {
                "data": [
                    {"key": "www.whoscored.com", "rx_tx_bytes": 2_900_000_000, "requests": 900},
                    {"key": "challenges.cloudflare.com", "rx_tx_bytes": 500_000_000, "requests": 300},
                ]
            },
        }
    )

    rc = mod.main(
        [
            "--api-key-file",
            str(key_file),
            "--days",
            "3",
            "--search",
            "whoscored",
            "--with-local-gateways",
            "--format",
            "table",
        ],
        opener=opener,
        gateway_paths={"FBref": gw_ok, "Missing": gw_missing},
        now_utc=datetime(2026, 12, 23, 14, 0, 0, tzinfo=timezone.utc),
    )
    out = capsys.readouterr().out
    assert rc == 0
    assert "Отчёт по трафику Decodo" in out
    assert "dpf_main" in out
    assert "2026-12-22" in out
    assert "www.whoscored.com" in out
    assert "challenges.cloudflare.com" not in out
    assert "Локальные шлюзы" in out
    assert "0.350" in out
    assert "missing" in out
    assert "live-like-key" not in out

    targets_call = next(
        c
        for c in calls
        if str(c["url"]).endswith("/api/v2/statistics/traffic")
        and isinstance(c["body"], dict)
        and c["body"].get("groupBy") == "target"
    )
    assert targets_call["body"]["limit"] == 100


@pytest.mark.parametrize("bad_days", ["0", "181", "-5"])
def test_invalid_days_rejected(tmp_path: Path, bad_days: str):
    key_file = _write_key_file(tmp_path / "api_key", "key", 0o600)
    rc = mod.main(["--api-key-file", str(key_file), "--days", bad_days])
    assert rc == 2
