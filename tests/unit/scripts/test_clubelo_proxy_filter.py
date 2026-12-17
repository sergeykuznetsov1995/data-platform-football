"""Offline ClubElo admission checks for the filter identified in the host brief."""

import asyncio
import json
from pathlib import Path

import pytest
import yaml

from tests.unit.scripts.test_filter_proxy import _FakeManager, _load_module, _prepared_module


@pytest.fixture()
def mod(tmp_path):
    loaded = _prepared_module(_load_module(), tmp_path)
    loaded.CLUBELO_CONTROL_TOKEN = "e" * 32
    loaded.CLUBELO_DAGRUN_BUDGET_BYTES = 1_048_576
    loaded.CLUBELO_HISTORY_DAGRUN_BUDGET_BYTES = 134_217_728
    loaded.SOURCE_MODE = "shared-no-whoscored"
    return loaded


def _context(task_id="scrape_daily"):
    return {
        "source": "clubelo",
        "dag_id": "dag_ingest_clubelo",
        "run_id": "manual__clubelo",
        "task_id": task_id,
        "canonical_url": "https://clubelo.com/Ranking",
    }


def _lease(mod, **context):
    return mod._create_lease(
        _FakeManager(["http://u:p@pool.invalid:10000"]),
        max_bytes=mod.MAX_LEASE_BYTES,
        ttl_seconds=30,
        metadata={**_context(), **context},
        require_context=True,
    )


def test_clubelo_admission_and_mode_caps(mod):
    lease = _lease(mod)
    assert lease.source == "clubelo"
    assert lease.max_bytes == 1_048_576
    assert lease.report()["budget_namespace"] == "clubelo_dagrun"
    assert lease.report()["dagrun_budget_bytes"] == 1_048_576
    assert mod._source_for_dag("dag_ingest_clubelo_typo") == ""
    lease.closed = True
    history = _lease(mod, task_id="scrape_history")
    assert history.report()["dagrun_budget_bytes"] == 134_217_728
    assert history.max_bytes == mod.URL_BUDGET_BYTES == 2_000_000
    assert mod.DAGRUN_BUDGET_BYTES == 8_000_000
    assert mod.MAX_LEASE_BYTES == 24 * 1024 * 1024
    assert mod._dagrun_budget_bytes("dag_ingest_transfermarkt") == 0


@pytest.mark.parametrize("host,port,allowed", [
    ("clubelo.com", 443, True),
    ("CLUBELO.COM", 443, True),
    ("clubelo.com", 80, False),
    ("clubelo.com", 444, False),
    ("www.clubelo.com", 443, False),
    ("clubelo.com.evil.example", 443, False),
    ("evilclubelo.com", 443, False),
    ("challenges.cloudflare.com", 443, True),
    ("CHALLENGES.CLOUDFLARE.COM.", 443, True),
    ("challenges.cloudflare.com", 80, False),
    ("challenges.cloudflare.com", 444, False),
    ("sub.challenges.cloudflare.com", 443, False),
    ("challenges.cloudflare.com.evil.example", 443, False),
    ("turnstile.cloudflare.com", 443, False),
    ("android.clients.google.com", 443, False),
    ("www.google.com", 443, False),
    ("api.ipify.org", 443, False),
    ("www.transfermarkt.com", 443, False),
])
def test_clubelo_exact_https_allowlist(mod, host, port, allowed):
    assert mod._lease_host_allowed(_lease(mod), host, port) is allowed


@pytest.mark.parametrize("mode", ["fbref-only"])
def test_clubelo_rejected_by_dedicated_services(mod, mode):
    mod.SOURCE_MODE = mode
    with pytest.raises(ValueError, match="dedicated"):
        _lease(mod)


@pytest.mark.parametrize("task_id", ["scrape_daily", "scrape_history", "check_watch"])
def test_clubelo_disabled_mode_fails_closed(mod, task_id):
    mod.CLUBELO_DAGRUN_BUDGET_BYTES = 0
    mod.CLUBELO_HISTORY_DAGRUN_BUDGET_BYTES = 0
    with pytest.raises(RuntimeError, match="explicit mode cap"):
        _lease(mod, task_id=task_id)
    assert mod.LEASES == {}


def test_clubelo_unknown_task_fails_closed(mod):
    with pytest.raises(ValueError, match="task_id"):
        _lease(mod, task_id="scrape_history_typo")


@pytest.mark.parametrize("task_id", ["scrape_daily", "scrape_history"])
def test_clubelo_budget_survives_lease_rotation_and_ledger_reload(mod, task_id):
    mod.CLUBELO_DAGRUN_BUDGET_BYTES = 900
    mod.CLUBELO_HISTORY_DAGRUN_BUDGET_BYTES = 1200
    cap = 1200 if task_id == "scrape_history" else 900
    first = _lease(mod, task_id=task_id)
    mod._account_lease_bytes(first, "clubelo.com", "down", cap - 100)
    first.closed = True
    second = _lease(mod, task_id=task_id, canonical_url="https://clubelo.com/Results")
    assert second.max_bytes == 100
    mod._account_lease_bytes(second, "clubelo.com", "down", 100)
    second.closed = True
    restored = _prepared_module(_load_module(), Path(mod.LEDGER_PATH).parent)
    restored.CLUBELO_DAGRUN_BUDGET_BYTES = 900
    restored.CLUBELO_HISTORY_DAGRUN_BUDGET_BYTES = 1200
    restored._restore_budget_ledger(restored.LEDGER_PATH, restore_daily=True)
    assert restored._run_total_bytes(first.dagrun_key) == cap
    with pytest.raises(RuntimeError, match="budget exhausted"):
        _lease(restored, task_id=task_id, canonical_url="https://clubelo.com/Arsenal")


@pytest.mark.parametrize("token,status", [("e" * 32, 201), ("c" * 32, 401),
                                         ("t" * 32, 401), ("wrong", 401)])
def test_clubelo_control_plane_uses_dedicated_token(mod, token, status):
    body = json.dumps({**_context(), "max_bytes": 1000, "ttl_seconds": 30}).encode()
    class Reader:
        async def readexactly(self, length):
            assert length == len(body)
            return body

    reader = Reader()

    class Writer:
        payload = b""

        def write(self, data):
            self.payload += data

        async def drain(self):
            pass

        def close(self):
            pass

    writer = Writer()
    asyncio.run(mod._handle_control(
        "POST", "/v1/leases",
        {"x-proxy-control-token": token, "content-length": str(len(body))},
        reader, writer, _FakeManager(["http://u:p@pool.invalid:10000"]),
    ))
    assert int(writer.payload.split()[1]) == status
    assert len(mod.LEASES) == (1 if status == 201 else 0)
    if status == 201:
        response = json.loads(writer.payload.partition(b"\r\n\r\n")[2])
        lease = next(iter(mod.LEASES.values()))
        assert response["upstream_fingerprint"] == mod._upstream_fingerprint(
            lease.upstream
        )
        for marker in (b"u:p", b"pool.invalid"):
            assert marker not in writer.payload


@pytest.mark.parametrize("token,daily,history,message", [
    ("", "1", "0", "at least 32"),
    ("short", "0", "1", "at least 32"),
    ("c" * 32, "1", "0", "distinct"),
    ("t" * 32, "1", "0", "distinct"),
    ("b" * 32, "1", "0", "distinct"),
    ("e" * 32, "-1", "0", "non-negative"),
])
def test_clubelo_invalid_startup_config_fails_before_network(
    mod, monkeypatch, token, daily, history, message,
):
    monkeypatch.setattr(mod.sys, "argv", ["filter_proxy.py"])
    monkeypatch.setenv("PROXY_FILTER_CONTROL_TOKEN", "c" * 32)
    monkeypatch.setenv("TM_PROXY_CONTROL_TOKEN", "t" * 32)
    monkeypatch.setenv("TM_BACKFILL_PROXY_CONTROL_TOKEN", "b" * 32)
    monkeypatch.setenv("CLUBELO_PROXY_CONTROL_TOKEN", token)
    monkeypatch.setenv("PROXY_FILTER_CLUBELO_DAGRUN_BUDGET_BYTES", daily)
    monkeypatch.setenv("PROXY_FILTER_CLUBELO_HISTORY_DAGRUN_BUDGET_BYTES", history)
    with pytest.raises(SystemExit, match=message):
        asyncio.run(mod.main())


def test_clubelo_compose_environment_wiring():
    compose = yaml.safe_load(Path("compose.yaml").read_text())
    for service in ("proxy_filter", "airflow-scheduler"):
        assert "CLUBELO_PROXY_CONTROL_TOKEN" not in compose["services"][service]["environment"]
    gateway = yaml.safe_load(Path("deploy/clubelo/gateway.compose.yaml").read_text())
    assert gateway["name"] == "clubelo-gw"
    service = gateway["services"]["clubelo_proxy_filter"]
    assert service["environment"]["PROXY_FILTER_ALLOW_FILE_FALLBACK"] == "false"
    assert "--allow-legacy-noauth" not in service["command"]
    assert "--allow-proxy-file-fallback" not in service["command"]
    assert service["working_dir"] == "/opt/clubelo-repo"
    assert service["volumes"][0]["read_only"] is True
    assert service["networks"] == ["dp-backend"]
    assert gateway["networks"]["dp-backend"]["external"] is True
    assert "healthcheck" in service
    assert service["deploy"]["resources"]["limits"]["memory"] == "1G"


def test_gateway_caps_cover_solver_and_history(mod):
    gateway = yaml.safe_load(Path("deploy/clubelo/gateway.compose.yaml").read_text())
    service = gateway["services"]["clubelo_proxy_filter"]
    def default(value):
        return int(value.rsplit(":-", 1)[1].rstrip("}"))
    command = service["command"]
    mod.MAX_LEASE_BYTES = default(command[command.index("--max-lease-mb") + 1]) * 1024 * 1024
    mod.URL_BUDGET_BYTES = default(command[command.index("--url-budget-bytes") + 1])
    mod.CLUBELO_DAGRUN_BUDGET_BYTES = default(service["environment"]["PROXY_FILTER_CLUBELO_DAGRUN_BUDGET_BYTES"])
    mod.CLUBELO_HISTORY_DAGRUN_BUDGET_BYTES = default(service["environment"]["PROXY_FILTER_CLUBELO_HISTORY_DAGRUN_BUDGET_BYTES"])
    lease = _lease(mod, task_id="scrape_history")
    assert lease.max_bytes >= 100 * 1024 * 1024
    solver_bytes = 2 * 1024 * 1024
    http_bytes = 85 * 1024 * 1024
    mod._account_lease_bytes(lease, "clubelo.com", "down", solver_bytes)
    mod._account_lease_bytes(lease, "clubelo.com", "down", http_bytes)
    assert lease.total_bytes == solver_bytes + http_bytes
    mod._account_lease_bytes(lease, "clubelo.com", "down", lease.max_bytes - lease.total_bytes)
    lease.closed = True
    with pytest.raises(RuntimeError, match="budget exhausted"):
        _lease(mod, task_id="scrape_history")


def _post_lease(mod, payload, *, token=None, mgr=None):
    body = json.dumps(payload).encode()

    class Reader:
        async def readexactly(self, length):
            assert length == len(body)
            return body

    class Writer:
        payload = b""

        def write(self, data):
            self.payload += data

        async def drain(self):
            pass

        def close(self):
            pass

    writer = Writer()
    asyncio.run(
        mod._handle_control(
            "POST",
            "/v1/leases",
            {
                "x-proxy-control-token": token or mod.CLUBELO_CONTROL_TOKEN,
                "content-length": str(len(body)),
            },
            Reader(),
            writer,
            mgr or _FakeManager(["http://u:p@pool.invalid:10000"]),
        )
    )
    status = int(writer.payload.split()[1])
    response = json.loads(writer.payload.partition(b"\r\n\r\n")[2])
    return status, response


def test_clubelo_lease_response_exposes_remaining_budgets_and_window_resets(
    mod, monkeypatch
):
    day = ["2026-12-12"]
    monkeypatch.setattr(mod, "_utc_day", lambda: day[0])
    mod.DAILY_BUDGET_BYTES = 10_000
    mod.CLUBELO_DAGRUN_BUDGET_BYTES = 4_000
    mod.URL_BUDGET_BYTES = 3_000
    mod.MAX_LEASE_BYTES = 10_000

    status, first = _post_lease(
        mod,
        {**_context(), "run_id": "scheduled__day1_r1", "max_bytes": 5_000, "ttl_seconds": 30},
    )
    assert status == 201
    assert first["dagrun_remaining_bytes"] == 4_000
    assert first["url_remaining_bytes"] == 3_000
    assert first["daily_remaining_bytes"] == 10_000
    assert first["max_bytes"] == 3_000

    lease1 = mod.LEASES[first["id"]]
    mod._account_lease_bytes(lease1, "clubelo.com", "down", 1_200)
    lease1.closed = True

    # Retry within the same run_id and same canonical_url decrements all three windows.
    status, second = _post_lease(
        mod,
        {**_context(), "run_id": "scheduled__day1_r1", "max_bytes": 5_000, "ttl_seconds": 30},
    )
    assert status == 201
    assert second["dagrun_remaining_bytes"] == 2_800
    assert second["url_remaining_bytes"] == 1_800
    assert second["daily_remaining_bytes"] == 8_800
    assert second["max_bytes"] == 1_800
    lease2 = mod.LEASES[second["id"]]
    mod._account_lease_bytes(lease2, "clubelo.com", "down", 300)
    lease2.closed = True

    # Another URL in the same run_id gets full URL headroom, still bounded by DagRun remaining.
    status, other_url = _post_lease(
        mod,
        {
            **_context(),
            "run_id": "scheduled__day1_r1",
            "canonical_url": "https://clubelo.com/Results",
            "max_bytes": 5_000,
            "ttl_seconds": 30,
        },
    )
    assert status == 201
    assert other_url["dagrun_remaining_bytes"] == 2_500
    assert other_url["url_remaining_bytes"] == 3_000
    assert other_url["daily_remaining_bytes"] == 8_500
    assert other_url["max_bytes"] == 2_500
    mod.LEASES[other_url["id"]].closed = True

    # A new run_id on the same UTC day resets DagRun and URL windows while keeping daily spend.
    status, next_run = _post_lease(
        mod,
        {**_context(), "run_id": "scheduled__day1_r2", "max_bytes": 5_000, "ttl_seconds": 30},
    )
    assert status == 201
    assert next_run["dagrun_remaining_bytes"] == 4_000
    assert next_run["url_remaining_bytes"] == 3_000
    assert next_run["daily_remaining_bytes"] == 8_500
    assert next_run["max_bytes"] == 3_000
    mod.LEASES[next_run["id"]].closed = True

    # Advancing past 00:00 UTC resets the daily budget window.
    day[0] = "2026-12-13"
    status, next_day = _post_lease(
        mod,
        {**_context(), "run_id": "scheduled__day2_r1", "max_bytes": 5_000, "ttl_seconds": 30},
    )
    assert status == 201
    assert next_day["dagrun_remaining_bytes"] == 4_000
    assert next_day["url_remaining_bytes"] == 3_000
    assert next_day["daily_remaining_bytes"] == 10_000
    assert next_day["max_bytes"] == 3_000
    mod.LEASES[next_day["id"]].closed = True

    # History mode uses its distinct DagRun cap (e.g. 128 MiB vs 32 MiB daily).
    mod.CLUBELO_HISTORY_DAGRUN_BUDGET_BYTES = 8_000
    mod.URL_BUDGET_BYTES = 9_000
    status, hist = _post_lease(
        mod,
        {
            **_context(task_id="scrape_history"),
            "run_id": "manual__history_day2",
            "max_bytes": 10_000,
            "ttl_seconds": 30,
        },
    )
    assert status == 201
    assert hist["dagrun_remaining_bytes"] == 8_000
    assert hist["url_remaining_bytes"] == 9_000
    assert hist["daily_remaining_bytes"] == 10_000
    assert hist["max_bytes"] == 8_000


def test_lease_response_daily_remaining_is_none_for_non_shared_daily_source(mod):
    mod.TRANSFERMARKT_BACKFILL_CONTROL_TOKEN = "b" * 32
    mod.TRANSFERMARKT_BACKFILL_DAGRUN_BUDGET_BYTES = 5_000
    mod.URL_BUDGET_BYTES = 4_000
    mod.MAX_LEASE_BYTES = 10_000
    mod.TRANSFERMARKT_BACKFILL_PROXY_MANAGER = _FakeManager(
        ["http://u:p@backfill.invalid:10000"]
    )
    status, resp = _post_lease(
        mod,
        {
            "source": "transfermarkt_backfill",
            "dag_id": "dag_backfill_transfermarkt",
            "run_id": "manual__tm_bf_1",
            "task_id": "run_backfill",
            "canonical_url": "https://www.transfermarkt.com/x",
            "max_bytes": 3_000,
            "ttl_seconds": 30,
        },
        token="b" * 32,
    )
    assert status == 201
    assert resp["dagrun_remaining_bytes"] == 5_000
    assert resp["url_remaining_bytes"] == 4_000
    assert resp["daily_remaining_bytes"] is None
    assert resp["max_bytes"] == 3_000
