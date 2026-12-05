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
    "bf6d6d8c317bda39f80b70f52255373eecacbf10554efc03026c37e34ef4d472"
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
