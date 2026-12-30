"""Cross-source guards for the dedicated FBref proxy runtime."""

from __future__ import annotations

import hashlib
import importlib.util
from pathlib import Path

import yaml

from scrapers.sofascore.runtime_fingerprint import runtime_files


ROOT = Path(__file__).resolve().parents[3]
SHARED_FILTER = ROOT / "scripts/proxy_filter/filter_proxy.py"
FBREF_FILTER = ROOT / "scripts/fbref_proxy/filter_proxy.py"
SHARED_FILTER_SHA256 = (
    # Bumped for the per-source SofaScore lease ceiling of the history lane
    # (#1248 stage 1).  FBref keeps its own filter and stays out of
    # ``runtime_files`` — both asserted below.  #1350: ledgers flushed off
    # the per-chunk path.  #1389-B: upstream failure class, tunnels, /health.
    # #1387: transfermarkt-only source mode.
    # Refresh the merged baseline after 81bea4ce (#1392, tmapi host) and
    # 1f933229 (#1388), #1365 SofaScore accounting/registry changes, and
    # #1398 dedicated TM streams; both source contracts are retained.
    # #1365 follow-up: executable sofascore-only mode and registry startup.
    # #1365 aggregate-pressure compaction; dedicated FBref bytes unchanged.
    # #1790: SofaScore archived recovery and WAL pressure compaction.
    # #1804: align the FBref history-controller DAG allowlist with the client.
    # #1788: measured CONNECT 502 refusal for SofaScore discovery; FBref bytes unchanged.
    # #1788: any measured CONNECT refusal for SofaScore discovery.
    # #2145: manual TM registry uses the existing source/stream; FBref unchanged.
    # #2163: owned compaction scratch accounting; dedicated FBref bytes unchanged.
    # #2167: compact SofaScore state and retired parent markers; FBref unchanged.
    # #1368: signed season_fields phase across the shared transport; FBref unchanged.
    # #2405: Transfermarkt source stop, its one probe and refusal counters; FBref unchanged.
    # Proxy review Phase 1B: gateway core hardening (SSRF, HTTP close, rollover,
    # turnover timeout, parent reservations, fallback validation, control-plane gate).
    # Proxy review Phase 2: release _REGISTRY_LOCK across WAL compaction scan &
    # pass retired_run_keys to paid registry compaction.
    # Transfermarkt P0: per-host-group WAF exit quarantine & tmapi permit controller; FBref unchanged.
    # #1365 Wave A: snapshot latched_at and reclaim finished-claim latched
    # SofaScore reservations in-process; dedicated FBref bytes unchanged.
    # #1365 Wave A 3-slot history: raise SofaScore registry limit to 256 MB
    # (compact trigger 240 MB); dedicated FBref bytes unchanged.
    # #2948: Transfermarkt isolated tmapi lease lane coexistence, host fencing,
    # and optional tmapi RPM override; dedicated FBref bytes unchanged.
    # #2949: admit Transfermarkt referee and achievement DAG IDs on shared filter; dedicated FBref bytes unchanged.
    "dc3cfa8940b5fc6685b820374a85711dc650b4e4be9457a556895e6124d0be31"
)


def _load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_fbref_proxy_dag_allowlists_match_the_lease_client():
    from scrapers.fbref.proxy_lease import FBREF_DAG_IDS

    shared = _load(SHARED_FILTER, "shared_fbref_dag_allowlist")
    dedicated = _load(FBREF_FILTER, "dedicated_fbref_dag_allowlist")

    assert shared.FBREF_DAG_IDS == FBREF_DAG_IDS
    assert dedicated.FBREF_DAG_IDS == FBREF_DAG_IDS


def test_shared_proxy_transfermarkt_dag_allowlists():
    shared = _load(SHARED_FILTER, "shared_tm_dag_allowlist")
    for dag_id in (
        "dag_ingest_transfermarkt",
        "dag_discover_transfermarkt_registry",
        "dag_discover_transfermarkt_registry_manual",
        "dag_ingest_transfermarkt_referees",
        "dag_ingest_transfermarkt_achievements",
    ):
        assert shared._source_for_dag(dag_id) == "transfermarkt", dag_id
    for dag_id in (
        "dag_backfill_transfermarkt",
        "dag_backfill_transfermarkt_referees",
    ):
        assert shared._source_for_dag(dag_id) == "transfermarkt_backfill", dag_id


def test_fbref_runtime_is_separate_from_paid_sofascore_filter_bytes():
    assert hashlib.sha256(SHARED_FILTER.read_bytes()).hexdigest() == (
        SHARED_FILTER_SHA256
    )
    assert FBREF_FILTER.is_file()
    assert "scripts/fbref_proxy/filter_proxy.py" not in runtime_files(ROOT)


def test_fbref_runtime_has_no_whoscored_bootstrap_or_campaign_import():
    source = FBREF_FILTER.read_text(encoding="utf-8")
    assert "_WHOSCORED_RUNTIME_CONTRACT" not in source
    assert "scrapers.whoscored.proxy_campaign" not in source


def test_only_fbref_services_execute_the_fbref_specific_runtime():
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))
    command = compose["services"]["fbref_proxy_filter"]["command"]
    assert "/opt/airflow/scripts/fbref_proxy/filter_proxy.py" in command
    assert command[command.index("--source-mode") + 1] == "fbref-only"

    acceptance = yaml.safe_load(
        (ROOT / "deploy/fbref/acceptance.compose.yaml").read_text(encoding="utf-8")
    )
    acceptance_command = acceptance["services"][
        "fbref_acceptance_proxy_filter"
    ]["command"]
    assert "/opt/airflow/scripts/fbref_proxy/filter_proxy.py" in (
        acceptance_command
    )
    assert acceptance_command[acceptance_command.index("--source-mode") + 1] == (
        "fbref-only"
    )

    for service_name in ("proxy_filter",):
        shared_command = compose["services"][service_name]["command"]
        assert "/opt/airflow/scripts/proxy_filter/filter_proxy.py" in (
            shared_command
        )
        assert "/opt/airflow/scripts/fbref_proxy/filter_proxy.py" not in (
            shared_command
        )


def test_fbref_task_switches_are_scheduler_only_and_explicitly_admitted():
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))
    controls = {
        "FBREF_BATCH_PERSIST",
        "FBREF_BATCH_PERSIST_MATCHES",
        "FBREF_BATCH_PERSIST_MAX_CELLS",
        "FBREF_HISTORY_CONTROLLER_ENABLED",
        "FBREF_PERSISTENT_HTTP_SESSION",
    }
    scheduler_environment = compose["services"]["airflow-scheduler"][
        "environment"
    ]
    assert controls <= set(scheduler_environment)
    for service_name, service in compose["services"].items():
        if not service_name.startswith("airflow-") or service_name == (
            "airflow-scheduler"
        ):
            continue
        environment = service.get("environment", {})
        assert controls.isdisjoint(environment), service_name


def test_fbref_service_rejects_non_fbref_context_before_selecting_an_upstream():
    fbref = _load(FBREF_FILTER, "fbref_filter_source_guard")
    fbref.SOURCE_MODE = "fbref-only"
    fbref.MAX_LEASE_BYTES = 1000
    fbref.MAX_LEASE_TTL_SECONDS = 60

    class Manager:
        calls = 0

        def get_proxy(self):
            self.calls += 1
            raise AssertionError("non-FBref lease reached provider selection")

    manager = Manager()
    try:
        fbref._create_lease(
            manager,
            max_bytes=100,
            ttl_seconds=30,
            metadata={
                "dag_id": "dag_ingest_sofascore",
                "run_id": "run-a",
                "task_id": "task-a",
                "canonical_url": "https://www.sofascore.com/",
            },
            require_context=True,
        )
    except ValueError as exc:
        assert "rejects every other source" in str(exc)
    else:
        raise AssertionError("FBref-only runtime accepted another source")
    assert manager.calls == 0


def test_fbref_copy_preserves_non_fbref_selection_and_host_contracts():
    shared = _load(SHARED_FILTER, "shared_filter_runtime")
    fbref = _load(FBREF_FILTER, "fbref_filter_runtime")
    upstreams = (
        ("pool.invalid", 10000, "session-a", "password-a"),
        ("pool.invalid", 10000, "session-b", "password-b"),
    )
    for upstream in upstreams:
        assert fbref._upstream_fingerprint(upstream) == (
            shared._upstream_fingerprint(upstream)
        )
    for source, host, port in (
        ("sofascore", "api.sofascore.com", 443),
        ("whoscored", "www.whoscored.com", 443),
        ("transfermarkt", "www.transfermarkt.com", 443),
    ):
        lease = type("Lease", (), {"source": source})()
        assert fbref._lease_host_allowed(lease, host, port) == (
            shared._lease_host_allowed(lease, host, port)
        )


def test_fbref_reservation_turnover_timeout_breaks_up_down_deadlock(monkeypatch):
    import asyncio

    fbref = _load(FBREF_FILTER, "fbref_filter_turnover_deadlock")
    assert fbref.LEASE_RESERVATION_TURNOVER_TIMEOUT_SECONDS == 5.0
    monkeypatch.setattr(fbref, "LEASE_RESERVATION_TURNOVER_TIMEOUT_SECONDS", 0.05)

    now = fbref._wall_time()
    lease = fbref.Lease(
        lease_id="fbref-deadlock-test",
        token="secret",
        upstream=("pool.invalid", 10000, "u", "p"),
        created_at=now,
        expires_at=now + 7200.0,
        max_bytes=128,
        dag_id="dag_fbref_history_controller",
        run_id="run-deadlock",
        source="fbref",
    )

    class _ClientReader:
        def __init__(self, chunks):
            self._chunks = list(chunks)

        async def read(self, _size):
            return self._chunks.pop(0) if self._chunks else b""

    class _RecordingWriter:
        def __init__(self):
            self.closed = False

        def write(self, _data):
            pass

        async def drain(self):
            pass

        def close(self):
            self.closed = True

    srv_writer = _RecordingWriter()
    peer_writer = _RecordingWriter()
    lease.tunnel_writers.update({srv_writer, peer_writer})
    # Simulate idle down readers holding every remaining byte of the lease
    # (available == 0, authoritative_remaining == 128), while an up pump reads
    # client bytes (e.g. a CF POST or TLS close_notify on browser teardown).
    reserved = fbref._reserve_lease_bytes(lease, 128)
    assert reserved == 128
    lease.provider_reserved_bytes = 128
    assert fbref._lease_remaining(lease) == 0
    assert fbref._lease_authoritative_remaining(lease) == 128

    async def exercise():
        await asyncio.wait_for(
            fbref._pump(
                _ClientReader([b"0123456789abcdef", b""]),
                srv_writer,
                "challenges.cloudflare.com",
                {},
                lease=lease,
                direction="up",
            ),
            timeout=1.0,
        )

    asyncio.run(exercise())

    assert lease.accounting_uncertain is True
    assert lease.closed is True
    assert lease.budget_exceeded is True
    assert lease.staged_client_bytes == 0
    assert srv_writer.closed is True
    assert peer_writer.closed is True
    assert fbref._RESERVATION_TURNOVER_WAITERS == set()


def test_fbref_only_forbids_allow_legacy_noauth_and_blocks_non_public_noauth(
    monkeypatch, tmp_path
):
    import asyncio
    import sys

    import pytest

    fbref = _load(FBREF_FILTER, "fbref_filter_noauth_guard")
    assert fbref._lease_host_allowed(None, "127.0.0.1", 443) is False
    assert fbref._lease_host_allowed(None, "localhost", 443) is False
    assert fbref._proxy_target_host_port("CONNECT", "www.fbref.com:0") == ("", 0)

    fbref.BLOCKLIST = {"doubleclick.net"}
    assert fbref._is_blocked("ad.doubleclick.net.") is True
    assert (
        fbref._canonical_url("https://user:secret@www.fbref.com/en/?a=1#f")
        == "https://www.fbref.com/en/?a=1"
    )

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "filter_proxy.py",
            "--source-mode",
            "fbref-only",
            "--allow-legacy-noauth",
            "--out",
            str(tmp_path / "bytes.json"),
        ],
    )
    with pytest.raises(SystemExit, match="allow-legacy-noauth"):
        asyncio.run(fbref.main())


def test_fbref_partial_ledger_append_rolls_back_and_repairs(monkeypatch, tmp_path):
    import pytest

    fbref = _load(FBREF_FILTER, "fbref_filter_ledger_repair")
    ledger_path = tmp_path / "paid_requests.jsonl"
    fbref.LEDGER_PATH = str(ledger_path)
    now = fbref._wall_time()
    lease = fbref.Lease(
        lease_id="fbref-repair-1",
        token="secret",
        upstream=("pool.invalid", 10000, "u", "p"),
        created_at=now,
        expires_at=now + 60.0,
        max_bytes=1000,
        dag_id="dag_fbref_history_controller",
        run_id="run-repair",
        source="fbref",
    )
    fbref._append_budget_event("lease_created", lease, max_bytes=1000)
    baseline = ledger_path.read_bytes()

    real_write = fbref.os.write
    calls = {"count": 0}

    def truncated_then_ok(fd, data):
        calls["count"] += 1
        if calls["count"] == 1:
            return real_write(fd, bytes(data)[:7])
        if calls["count"] == 2:
            raise OSError("simulated disk write stall")
        return real_write(fd, data)

    monkeypatch.setattr(fbref.os, "write", truncated_then_ok)
    with pytest.raises(OSError, match="simulated disk write stall"):
        fbref._append_budget_event("bytes", lease, host="www.fbref.com", direction="down", bytes=50)

    monkeypatch.undo()
    fbref._repair_paid_ledger_append()
    lines = ledger_path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert ledger_path.read_bytes().startswith(baseline)
    assert fbref._PAID_LEDGER_PENDING_APPEND is None


def test_fbref_ledger_rotation_archives_and_preserves_restored_counters(
    monkeypatch, tmp_path
):
    import gzip
    import json
    from datetime import datetime, timedelta, timezone

    fbref = _load(FBREF_FILTER, "fbref_filter_rotation")
    ledger_path = tmp_path / "paid_requests.jsonl"
    fbref.LEDGER_PATH = str(ledger_path)
    monkeypatch.setenv("FBREF_LEDGER_MAX_BYTES", "500")
    monkeypatch.setenv("FBREF_LEDGER_KEEP_ARCHIVES", "2")

    now_dt = datetime.now(timezone.utc)
    old_day = (now_dt - timedelta(days=5)).isoformat()
    today_t1 = now_dt.replace(hour=0, minute=1, second=0, microsecond=0).isoformat()
    today_t2 = now_dt.replace(hour=0, minute=2, second=0, microsecond=0).isoformat()

    rows = [
        {
            "event_type": "bytes",
            "occurred_at": old_day,
            "dag_id": "dag_fbref_history_controller",
            "run_id": "old-run",
            "lease_id": "l-old",
            "canonical_url": "https://www.fbref.com/old",
            "source": "fbref",
            "direction": "down",
            "bytes": 999,
            "padding": "x" * 200,
        }
        for _ in range(5)
    ] + [
        {
            "event_type": "bytes",
            "occurred_at": today_t1,
            "dag_id": "dag_fbref_history_controller",
            "run_id": "today-run",
            "lease_id": "l-1",
            "canonical_url": "https://www.fbref.com/en/",
            "source": "fbref",
            "direction": "down",
            "bytes": 120,
            "padding": "y" * 200,
        },
        {
            "event_type": "bytes",
            "occurred_at": today_t2,
            "dag_id": "dag_fbref_history_controller",
            "run_id": "today-run",
            "lease_id": "l-2",
            "canonical_url": "https://www.fbref.com/en/",
            "source": "fbref",
            "direction": "down",
            "bytes": 80,
            "padding": "z" * 200,
        },
    ]
    ledger_path.write_text(
        "\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8"
    )

    # Pre-create 2 older archives to verify pruning keeps newest 2 total.
    (tmp_path / "paid_requests.jsonl.2026-01-01-0001.gz").write_bytes(b"old1")
    (tmp_path / "paid_requests.jsonl.2026-01-02-0002.gz").write_bytes(b"old2")

    assert fbref._maybe_rotate_fbref_ledger(str(ledger_path)) is True
    archives = sorted(tmp_path.glob("paid_requests.jsonl.*.gz"))
    assert len(archives) == 2
    assert (tmp_path / "paid_requests.jsonl.2026-01-01-0001.gz").exists() is False
    newest_gz = [p for p in archives if "2026-01-02" not in p.name][0]
    with gzip.open(newest_gz, "rt", encoding="utf-8") as gz_in:
        assert len(gz_in.read().splitlines()) == len(rows)

    restored = fbref._restore_budget_ledger(str(ledger_path), restore_daily=True)
    assert restored == 1
    assert fbref._daily_down_bytes == 200
    assert fbref._run_down_bytes["dag_fbref_history_controller/today-run"] == 200
    assert (
        fbref._url_down_bytes[
            ("dag_fbref_history_controller/today-run", "https://www.fbref.com/en/")
        ]
        == 200
    )


def test_fbref_handle_closes_on_concurrent_close_blocks_8900_control_and_keeps_rollover_reserves(
    monkeypatch, tmp_path
):
    import asyncio
    import base64

    fbref = _load(FBREF_FILTER, "fbref_filter_handle_hardening")
    fbref.LEDGER_PATH = str(tmp_path / "paid.jsonl")
    fbref.CONTROL_TOKEN = "c" * 32
    now = fbref._wall_time()
    lease = fbref.Lease(
        lease_id="fbref-close-race",
        token="secret-token",
        upstream=("pool.invalid", 10000, "u", "p"),
        created_at=now,
        expires_at=now + 60.0,
        max_bytes=4096,
        dag_id="dag_fbref_history_controller",
        run_id="run-race",
        source="fbref",
    )
    fbref.LEASES[lease.lease_id] = lease
    fbref.LEASE_TOKENS[lease.token] = lease.lease_id

    # Reserve bytes and simulate UTC rollover.
    fbref._daily_day = "2026-12-08"
    assert fbref._reserve_lease_bytes(lease, 64) == 64
    monkeypatch.setattr(fbref, "_utc_day", lambda: "2026-12-09")
    fbref._refresh_daily_counter()
    assert fbref._daily_reserved_bytes == 64
    fbref._release_lease_reservation(lease, 64)

    class _Reader:
        def __init__(self, lines):
            self._lines = list(lines)

        async def readline(self):
            return self._lines.pop(0) if self._lines else b""

        async def read(self, _n):
            return b""

    class _Writer:
        def __init__(self):
            self.payload = bytearray()
            self.closed = False

        def write(self, data):
            self.payload.extend(data)

        async def drain(self):
            pass

        def close(self):
            self.closed = True

    srv_writer = _Writer()

    async def close_mid_dial(*_args, **_kwargs):
        lease.closed = True
        return _Reader([]), srv_writer, b"HTTP/1.1 200 Connection established\r\n", []

    monkeypatch.setattr(fbref, "_open_lease_upstream_tunnel", close_mid_dial)
    auth = base64.b64encode(f"lease:{lease.token}".encode()).decode()
    client_writer = _Writer()
    asyncio.run(
        fbref.handle(
            _Reader(
                [
                    b"CONNECT www.fbref.com:443 HTTP/1.1\r\n",
                    b"Host: www.fbref.com:443\r\n",
                    f"Proxy-Authorization: Basic {auth}\r\n".encode(),
                    b"\r\n",
                ]
            ),
            client_writer,
            object(),
            require_lease=True,
        )
    )
    assert b"200 Connection established" not in bytes(client_writer.payload)
    assert srv_writer.closed is True
    assert client_writer.closed is True

    # allow_control=False (lease listener :8900) blocks /health and /v1/*.
    w_ctrl = _Writer()
    asyncio.run(
        fbref.handle(
            _Reader([b"GET /health HTTP/1.1\r\n", b"\r\n"]),
            w_ctrl,
            object(),
            require_lease=True,
            allow_control=False,
        )
    )
    assert b"407 Proxy Authentication Required" in bytes(w_ctrl.payload)
