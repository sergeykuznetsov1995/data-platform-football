from __future__ import annotations

from collections import deque
from dataclasses import replace
from pathlib import Path
import os
from types import SimpleNamespace

import pytest
from pyarrow import fs

from scrapers.sofascore.capture_engine import (
    EndpointSpec,
    RetryPolicy,
    SofaScoreCaptureEngine,
)
from scrapers.sofascore.live_capture import (
    LeaseBackedCamoufoxTransport,
    _live_traffic,
    _zero_traffic,
    capture_live_dynamic_specs,
    capture_live_specs,
    hash_proxy_exit,
)
from scrapers.sofascore.lease_client import (
    SofascoreLeaseControlUnavailable,
    SofascoreLeaseProtocolError,
    SofascoreLeaseRejected,
)
from scrapers.sofascore.manifest import InMemoryManifestStore, ManifestKey
from scrapers.sofascore.pipeline import (
    CaptureRuntime,
    DeferredCaptureSink,
    _with_allocation_headroom,
)
from scrapers.sofascore.raw_store import RawPayloadStore
from scripts.proxy_filter.budget import (
    BudgetAccountingError,
    ProxyBudgetExceeded,
    SharedBudgetLedger,
    load_verified_policy,
)
from scrapers.sofascore.workload_plan import (
    WorkloadAllocation,
    _signed_plan,
    match_workload_class,
)


pytestmark = pytest.mark.unit


class _Limiter:
    def __init__(self):
        self.calls = 0

    def acquire(self):
        self.calls += 1
        return True


class _Budget:
    def __init__(self, hard_run_bytes=10_000):
        self.policy = SimpleNamespace(
            hard_run_bytes=hard_run_bytes,
            artifact_id="a" * 64,
        )
        self.reservations = {}
        self.spent = 0
        self.counter = 0
        self.run_ids = []

    def reserve(self, run_id, endpoint):
        self.run_ids.append(run_id)
        self.counter += 1
        token = f"reservation-{self.counter}"
        self.reservations[token] = endpoint
        return token, self.policy.hard_run_bytes

    def finish(self, run_id, token, *, reported_provider_bytes=None):
        assert token in self.reservations
        del self.reservations[token]
        amount = int(reported_provider_bytes or 0)
        self.spent += amount
        assert self.spent <= self.policy.hard_run_bytes
        return amount

    def cancel(self, run_id, token):
        self.reservations.pop(token, None)


def _stats(
    total,
    *,
    closed=False,
    source="sofascore",
    max_bytes=10_000,
    dagrun_budget_bytes=10_000,
    artifact_id="a" * 64,
    fingerprint="f" * 16,
    plan_digest="b" * 64,
    allocation=None,
    base_run_id="run-1",
    workload_phase="targets",
    upstream_repins=0,
    active_tunnels=0,
    reserved_bytes=0,
):
    allocation = allocation or WorkloadAllocation(
        allocation_id="alloc-" + "1" * 32,
        task_id="capture",
        scope="match",
        workload_class="match_batch_25",
        batch_index=0,
        units=("1",),
        budget_bytes=max_bytes,
    )
    return SimpleNamespace(
        lease_id="lease-1",
        up_bytes=total // 4,
        down_bytes=total - total // 4,
        total_bytes=total,
        max_bytes=max_bytes,
        dagrun_total_bytes=total,
        dagrun_budget_bytes=dagrun_budget_bytes,
        daily_total_bytes=total,
        daily_budget_bytes=1_000_000,
        active_tunnels=active_tunnels,
        reserved_bytes=reserved_bytes,
        closed=closed,
        expired=False,
        budget_exceeded=False,
        source=source,
        upstream_fingerprint=fingerprint,
        budget_artifact_id=artifact_id,
        plan_digest=plan_digest if source == "sofascore" else "",
        allocation_id=(allocation.allocation_id if source == "sofascore" else ""),
        allocation_task_id=(allocation.task_id if source == "sofascore" else ""),
        allocation_scope=(allocation.scope if source == "sofascore" else ""),
        allocation_class=(
            allocation.workload_class if source == "sofascore" else ""
        ),
        allocation_batch_index=(
            allocation.batch_index if source == "sofascore" else -1
        ),
        allocation_units=(allocation.units if source == "sofascore" else ()),
        allocation_budget_bytes=(
            allocation.budget_bytes if source == "sofascore" else 0
        ),
        allocation_spent_provider_bytes=total,
        allocation_remaining_provider_bytes=max(0, max_bytes - total),
        endpoint_request_provider_bytes={},
        base_run_id=(base_run_id if source == "sofascore" else ""),
        workload_phase=(workload_phase if source == "sofascore" else ""),
        phase_plan_digest=(plan_digest if source == "sofascore" else ""),
        parent_run_cap_bytes=(dagrun_budget_bytes if source == "sofascore" else 0),
        parent_run_spent_provider_bytes=(total if source == "sofascore" else 0),
        upstream_repins=upstream_repins,
    )


class _LeaseClient:
    def __init__(self, totals, *, final_total, token="lease-secret", events=None):
        self.totals = deque(totals)
        self.final_total = final_total
        self.lease = SimpleNamespace(
            lease_id="lease-1",
            token=token,
            proxy_url="http://proxy_filter:8900",
            max_bytes=10_000,
            expires_at=2_000_000_000.0,
            source="sofascore",
        )
        self.acquire_calls = []
        self.stats_calls = 0
        self.close_calls = 0
        self.source = "sofascore"
        self.events = events
        self.plan = None
        self.allocation = None
        self.endpoint_counter = 0

    def acquire(self, **kwargs):
        self.acquire_calls.append(kwargs)
        self.source = kwargs["source"]
        self.lease.source = self.source
        self.plan = kwargs.get("workload_plan")
        if self.plan is not None:
            self.allocation = next(
                item
                for item in self.plan.allocations
                if item.allocation_id == kwargs["allocation_id"]
            )
            self.lease.max_bytes = self.allocation.budget_bytes
        return self.lease

    def _stats(self, total, *, closed=False, **values):
        if self.plan is not None:
            base_run_id, workload_phase = self.plan.run_id.rsplit("::", 1)
        else:
            base_run_id, workload_phase = "", ""
        return _stats(
            total,
            closed=closed,
            source=self.source,
            max_bytes=(
                self.allocation.budget_bytes if self.allocation else 10_000
            ),
            dagrun_budget_bytes=(
                self.plan.run_cap_bytes if self.plan else 10_000
            ),
            plan_digest=(self.plan.plan_digest if self.plan else "b" * 64),
            allocation=self.allocation,
            base_run_id=base_run_id,
            workload_phase=workload_phase,
            **values,
        )

    def stats(self, lease):
        self.stats_calls += 1
        return self._stats(self.totals.popleft())

    def begin_endpoint(self, lease, endpoint, *, endpoint_path=""):
        self.endpoint_counter += 1
        return f"endpoint-{self.endpoint_counter}"

    def finish_endpoint(self, lease, request_id):
        return self.stats(lease)

    def close(self, lease, **kwargs):
        self.close_calls += 1
        if self.events is not None:
            self.events.append("lease_close")
        return self._stats(self.final_total, closed=True)

    def playwright_proxy(self, lease):
        return {
            "server": lease.proxy_url,
            "username": "lease",
            "password": lease.token,
        }


class _Capture:
    def __init__(self, responses, *, exit_ip="203.0.113.7", events=None):
        self.responses = deque(responses)
        self.exit_ip = exit_ip
        self.enter_calls = 0
        self.exit_calls = 0
        self.warm_calls = 0
        self.fetch_paths = []
        self._navigation_count = 0
        self._source_request_count = 0
        self._limiter = None
        self.proxy = None
        self.events = events

    def configure(self, *, proxy, request_limiter):
        self.proxy = proxy
        self._limiter = request_limiter
        return self

    def __enter__(self):
        self.enter_calls += 1
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.exit_calls += 1
        if self.events is not None:
            self.events.append("browser_close")
        return False

    def _request(self):
        assert self._limiter()
        self._source_request_count += 1

    def warm_exact_json(self, url):
        self._request()
        self.warm_calls += 1
        self._navigation_count += 1

    def fetch_api_json(self, path):
        self._request()
        self.fetch_paths.append(path)
        return self.responses.popleft()

    def probe_proxy_exit(self):
        self._request()
        return self.exit_ip


class _WarmFailureCapture(_Capture):
    def warm_exact_json(self, url):
        self._request()
        self.warm_calls += 1
        self._navigation_count += 1
        raise RuntimeError("anchor proof failed")


class _TransportFactory:
    def __init__(self, client, capture, **transport_kwargs):
        self.client = client
        self.capture = capture
        self.transport_kwargs = transport_kwargs
        self.calls = 0
        self.transport = None

    def __call__(self, engine, **kwargs):
        self.calls += 1

        if self.transport_kwargs.get("mode", "production") == "production" and not kwargs.get(
            "workload_plan"
        ):
            allocation = WorkloadAllocation(
                allocation_id="alloc-" + "1" * 32,
                task_id=engine.task_id,
                scope="match",
                workload_class="match_batch_25",
                batch_index=0,
                units=("1",),
                budget_bytes=engine.budget.policy.hard_run_bytes,
            )
            plan = _signed_plan(
                artifact_id=engine.budget.policy.artifact_id,
                dag_id=os.environ.get(
                    "AIRFLOW_CTX_DAG_ID", "dag_ingest_sofascore"
                ),
                run_id=engine.run_id,
                player_universe_ids=(),
                allocations=(allocation,),
                control_token="c" * 32,
            )
            kwargs.update(
                workload_plan=plan,
                allocation_id=allocation.allocation_id,
                attempt_id="1",
            )

        def capture_factory(**capture_kwargs):
            return self.capture.configure(**capture_kwargs)

        self.transport = LeaseBackedCamoufoxTransport(
            engine,
            **kwargs,
            control_url="http://proxy_filter:8899",
            lease_client_factory=lambda _url: self.client,
            capture_factory=capture_factory,
            **self.transport_kwargs,
        )
        return self.transport


def _runtime(tmp_path, *, hard_run_bytes=10_000):
    raw = RawPayloadStore(fs.LocalFileSystem(), str(tmp_path / "raw"))
    manifests = InMemoryManifestStore()
    limiter = _Limiter()
    engine = SofaScoreCaptureEngine(
        raw_store=raw,
        manifest_store=manifests,
        transport=SimpleNamespace(),
        sink=DeferredCaptureSink(),
        run_id="run-1::targets",
        task_id="capture",
        budget=_Budget(hard_run_bytes),
        rate_limiter=limiter,
        retry_policy=RetryPolicy(
            max_attempts=3,
            base_delay_seconds=0,
            max_delay_seconds=0,
        ),
        sleep=lambda _delay: None,
    )
    return CaptureRuntime(engine, manifests, raw), limiter


def _spec(target_id, endpoint="event"):
    return EndpointSpec(
        key=ManifestKey("17", "76986", "event", str(target_id), endpoint, "final"),
        url=f"https://www.sofascore.com/api/v1/event/{target_id}/{endpoint}",
        schema_validator=lambda payload: (
            isinstance(payload, dict) and isinstance(payload.get("items"), list)
        ),
        empty_predicate=lambda payload: payload["items"] == [],
        parsers={"items": lambda payload: payload["items"]},
        paid_proxy=True,
    )


def _record(body, status=200, *, challenge=False):
    return {
        "status": status,
        "body": body,
        "headers": {"content-type": "application/json"},
        "challenge": challenge,
    }


def test_empty_live_plan_never_constructs_lease_or_browser(tmp_path):
    runtime, _ = _runtime(tmp_path)

    def forbidden(*args, **kwargs):
        raise AssertionError("empty plan opened a paid transport")

    results, traffic = capture_live_specs(
        runtime,
        [],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=forbidden,
    )

    assert results == []
    assert traffic["paid_proxy_bytes"] == 0
    assert traffic["browser_sessions"] == 0
    assert traffic["source_request_count"] == 0


def test_valid_retained_raw_replays_without_lease_or_browser(tmp_path):
    runtime, _ = _runtime(tmp_path)
    spec = _spec(1)
    runtime.raw_store.store_bytes(
        spec.raw_target,
        b'{"items":[{"id":1}]}',
        request_url=spec.url,
        http_status=200,
        response_headers={"content-type": "application/json"},
    )

    def forbidden(*args, **kwargs):
        raise AssertionError("raw replay opened a paid transport")

    results, traffic = capture_live_specs(
        runtime,
        [spec],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=forbidden,
    )

    assert len(results) == 1
    assert results[0].replay_hit is True
    assert traffic["paid_proxy_bytes"] == 0
    assert traffic["browser_sessions"] == 0


@pytest.mark.parametrize(
    ("http_status", "body", "expected"),
    [(404, b'{"error":{"code":404}}', "not_supported"), (204, b"", "legitimate_empty")],
)
def test_retained_terminal_non_2xx_raw_replays_without_lease(
    tmp_path, http_status, body, expected
):
    # #2053: a retry whose try 1 saved a 404/204 raw but died before the
    # manifest commit must replay it offline, not ask for a lease on an
    # allocation the gateway already completed (HTTP 409).
    from scrapers.sofascore.manifest import ManifestStatus

    runtime, _ = _runtime(tmp_path)
    spec = _spec(1, "shotmap")
    runtime.raw_store.store_bytes(
        spec.raw_target,
        body,
        request_url=spec.url,
        http_status=http_status,
        response_headers={"content-type": "application/json"},
    )
    assert runtime.manifest_store.get(spec.key) is None

    def forbidden(*args, **kwargs):
        raise AssertionError("terminal raw replay opened a paid transport")

    results, traffic = capture_live_specs(
        runtime,
        [spec],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=forbidden,
    )

    assert len(results) == 1
    assert results[0].replay_hit is True
    assert results[0].manifest.status == ManifestStatus(expected)
    assert traffic["paid_proxy_bytes"] == 0
    assert traffic["browser_sessions"] == 0


def test_initial_stats_failure_closes_lease_before_any_browser(tmp_path):
    runtime, _ = _runtime(tmp_path)
    client = _LeaseClient([1], final_total=1)
    capture = _Capture([_record(b'{"items":[]}')])
    factory = _TransportFactory(client, capture)

    with pytest.raises(BudgetAccountingError, match="already has provider traffic"):
        capture_live_specs(
            runtime,
            [_spec(1)],
            canonical_url="https://www.sofascore.com/event/1",
            scope="ENG-Premier League:2526",
            entity="match_capture",
            transport_factory=factory,
        )

    assert client.close_calls == 1
    assert capture.enter_calls == 0


@pytest.mark.parametrize(
    "field,value",
    [
        ("source", "sofascore_canary"),
        ("budget_artifact_id", "b" * 64),
        ("dagrun_budget_bytes", 9999),
        ("max_bytes", 9999),
    ],
)
def test_stats_provenance_mismatch_closes_lease(field, value, tmp_path):
    runtime, _ = _runtime(tmp_path)

    class MismatchedClient(_LeaseClient):
        def stats(self, lease):
            self.stats_calls += 1
            stats = self._stats(0)
            setattr(stats, field, value)
            return stats

    client = MismatchedClient([], final_total=0)
    capture = _Capture([_record(b'{"items":[]}')])
    factory = _TransportFactory(client, capture)

    with pytest.raises(BudgetAccountingError, match="policy provenance"):
        capture_live_specs(
            runtime,
            [_spec(1)],
            canonical_url="https://www.sofascore.com/event/1",
            scope="ENG-Premier League:2526",
            entity="match_capture",
            transport_factory=factory,
        )

    assert client.close_calls == 1
    assert capture.enter_calls == 0


def test_sticky_upstream_fingerprint_cannot_change_mid_lease(tmp_path):
    # #946 deliberately relaxes the sticky rule: the residential fingerprint may
    # drift when the proxy's dead-exit failover re-pinned the upstream, which is
    # proven by a strictly increased ``upstream_repins`` counter (the filter
    # re-pins only before the first provider down-byte).  A drift WITHOUT that
    # increment — here the proxy never reported a re-pin (repins stays 0) — is
    # still a fatal accounting violation; that invariant is what this guards.
    runtime, _ = _runtime(tmp_path)

    class DriftingClient(_LeaseClient):
        def stats(self, lease):
            self.stats_calls += 1
            if self.stats_calls == 1:
                return self._stats(0, fingerprint="f" * 16)
            return self._stats(100, fingerprint="e" * 16)

    client = DriftingClient([], final_total=0)
    capture = _Capture([_record(b'{"items":[]}')])
    factory = _TransportFactory(client, capture)

    # The transport's own accounting verdict reaches the caller unchanged
    # (#1349: no more "untyped ... reservation retained" mask) and fails closed.
    with pytest.raises(BudgetAccountingError, match="changed residential upstream"):
        capture_live_specs(
            runtime,
            [_spec(1)],
            canonical_url="https://www.sofascore.com/event/1",
            scope="ENG-Premier League:2526",
            entity="match_capture",
            transport_factory=factory,
        )

    assert client.close_calls == 1
    assert capture.enter_calls == 0


def test_transparent_mid_request_failover_is_accepted_by_repins_increment(tmp_path):
    # Realistic timeline of the proxy's transparent dead-exit failover: the
    # first tunnel (and thus the only possible re-pin) happens INSIDE request(),
    # after the `before` stats call.  The client therefore first observes the
    # drifted fingerprint at finish_endpoint, when down_bytes is already > 0
    # (the successful attempt billed the response head).  The strictly increased
    # ``upstream_repins`` counter is the proof that the re-pin happened before
    # the first provider byte, so the run must succeed.
    runtime, _ = _runtime(tmp_path)

    class MidRequestFailoverClient(_LeaseClient):
        # call 1 = __enter__ stats, call 2 = request `before` stats: both see
        # the ORIGINAL exit A with down_bytes == 0 and no re-pin yet.
        def stats(self, lease):
            self.stats_calls += 1
            return self._stats(0, fingerprint="a" * 16, upstream_repins=0)

        # The browser launch + warm inside this request triggered the proxy's
        # dead-exit re-pin; the successful attempt billed bytes on exit B.
        def finish_endpoint(self, lease, request_id):
            return self._stats(120, fingerprint="b" * 16, upstream_repins=1)

        def close(self, lease, **kwargs):
            self.close_calls += 1
            return self._stats(
                120, closed=True, fingerprint="b" * 16, upstream_repins=1
            )

    client = MidRequestFailoverClient([], final_total=120)
    capture = _Capture([_record(b'{"items":[{"id":1}]}')])
    factory = _TransportFactory(client, capture)

    results, traffic = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=factory,
    )

    assert len(results) == 1
    assert client.close_calls == 1
    assert capture.enter_calls == 1  # transparent proxy failover, no relaunch
    assert traffic["provider_total_bytes"] == 120


def test_upstream_drift_without_repins_increment_is_fatal(tmp_path):
    # The re-pin counter being PRESENT is not enough: a drift is legal only when
    # the counter strictly increased since the last observation.  Here repins is
    # already 1 when the fingerprint latches, and the drifted stats report the
    # same 1 — no new failover happened, so the drift must fail closed.
    runtime, _ = _runtime(tmp_path)

    class StaleRepinsClient(_LeaseClient):
        def stats(self, lease):
            self.stats_calls += 1
            if self.stats_calls == 1:
                return self._stats(0, fingerprint="a" * 16, upstream_repins=1)
            return self._stats(100, fingerprint="b" * 16, upstream_repins=1)

    client = StaleRepinsClient([], final_total=0)
    capture = _Capture([_record(b'{"items":[]}')])
    factory = _TransportFactory(client, capture)

    with pytest.raises(BudgetAccountingError):
        capture_live_specs(
            runtime,
            [_spec(1)],
            canonical_url="https://www.sofascore.com/event/1",
            scope="ENG-Premier League:2526",
            entity="match_capture",
            transport_factory=factory,
        )

    assert client.close_calls == 1
    assert capture.enter_calls == 0


def test_two_endpoints_share_one_lease_browser_and_are_not_double_paced(tmp_path):
    runtime, limiter = _runtime(tmp_path)
    close_order = []
    client = _LeaseClient(
        [0, 0, 100, 100, 250],
        final_total=250,
        events=close_order,
    )
    capture = _Capture(
        [_record(b'{"items":[{"id":1}]}'), _record(b'{"items":[{"id":2}]}')],
        events=close_order,
    )
    factory = _TransportFactory(client, capture)

    results, traffic = capture_live_specs(
        runtime,
        [_spec(1, "event"), _spec(2, "lineups")],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=factory,
    )

    assert len(results) == 2
    assert factory.calls == client.close_calls == 1
    assert capture.enter_calls == capture.exit_calls == capture.warm_calls == 1
    assert close_order == ["lease_close", "browser_close"]
    assert client.acquire_calls[0]["source"] == "sofascore"
    assert client.acquire_calls[0]["dag_id"] == "dag_ingest_sofascore"
    assert capture.proxy["server"] == "http://proxy_filter:8900"
    assert "lease-secret" not in capture.proxy["server"]
    # One warm navigation + the two real JSON requests. The engine's logical
    # authorization does not consume the limiter a second time.
    assert limiter.calls == 3
    assert traffic["endpoint_request_count"] == 2
    assert traffic["source_request_count"] == 3
    assert traffic["paid_proxy_bytes"] == traffic["provider_total_bytes"] == 250
    assert traffic["endpoint_provider_bytes"] == {"event": 100, "lineups": 150}
    assert traffic["endpoint_request_provider_bytes"] == {
        "event": [100],
        "lineups": [150],
    }
    assert sum(traffic["endpoint_provider_bytes"].values()) == 250
    assert traffic["browser_sessions"] == 1
    assert traffic["browser_navigations"] == 1


def test_backfill_dag_enters_the_production_transport_and_acquires_lease(
    tmp_path, monkeypatch
):
    monkeypatch.setenv(
        "AIRFLOW_CTX_DAG_ID", "dag_backfill_sofascore_all_mens"
    )
    runtime, _ = _runtime(tmp_path)
    client = _LeaseClient([0, 0, 10], final_total=10)
    capture = _Capture([_record(b'{"items":[]}')])
    factory = _TransportFactory(client, capture)

    results, traffic = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="SS-17:2526",
        entity="match_capture",
        transport_factory=factory,
    )

    assert len(results) == 1
    assert traffic["paid_proxy_bytes"] == 10
    assert client.acquire_calls[0]["dag_id"] == (
        "dag_backfill_sofascore_all_mens"
    )


def test_refresh_dag_enters_the_production_transport_and_acquires_lease(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag_refresh_sofascore_all_mens")
    runtime, _ = _runtime(tmp_path)
    client = _LeaseClient([0, 0, 10], final_total=10)
    factory = _TransportFactory(client, _Capture([_record(b'{"items":[]}')]))

    results, traffic = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="SS-7:2627",
        entity="match_capture",
        transport_factory=factory,
    )

    assert len(results) == 1
    assert traffic["paid_proxy_bytes"] == 10
    assert client.acquire_calls[0]["dag_id"] == "dag_refresh_sofascore_all_mens"


def test_sequential_batch_reports_are_deltas_not_cumulative(tmp_path):
    runtime, _ = _runtime(tmp_path)
    first_factory = _TransportFactory(
        _LeaseClient([0, 0, 100], final_total=100),
        _Capture([_record(b'{"items":[{"id":1}]}')]),
    )
    second_factory = _TransportFactory(
        _LeaseClient([0, 0, 70], final_total=70),
        _Capture([_record(b'{"items":[{"id":2}]}')]),
    )

    _, first = capture_live_specs(
        runtime,
        [_spec(1, "event")],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=first_factory,
    )
    _, second = capture_live_specs(
        runtime,
        [_spec(2, "lineups")],
        canonical_url="https://www.sofascore.com/event/2",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=second_factory,
    )

    assert first["provider_total_bytes"] == 100
    assert second["provider_total_bytes"] == 70
    assert first["browser_sessions"] == second["browser_sessions"] == 1
    assert first["browser_navigations"] == second["browser_navigations"] == 1
    assert first["endpoint_request_count"] == 1
    assert second["endpoint_request_count"] == 1
    assert first["source_request_count"] == 2
    assert second["source_request_count"] == 2


def test_signed_batch_temporarily_binds_engine_and_isolates_local_budget(tmp_path):
    runtime, _ = _runtime(tmp_path)
    original_run = runtime.engine.run_id
    original_task = runtime.engine.task_id
    allocation = WorkloadAllocation(
        allocation_id="alloc-" + "9" * 32,
        task_id="capture_match_batch_00000",
        scope="match",
        workload_class="match_batch_25",
        batch_index=0,
        units=("1",),
        budget_bytes=10_000,
    )
    plan = _signed_plan(
        artifact_id="a" * 64,
        dag_id="dag_ingest_sofascore",
        run_id="scheduled__signed-run::targets",
        player_universe_ids=(),
        allocations=(allocation,),
        control_token="c" * 32,
    )
    client = _LeaseClient([0, 0, 100], final_total=100)
    factory = _TransportFactory(
        client,
        _Capture([_record(b'{"items":[{"id":1}]}')]),
    )

    results, _ = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        workload_plan=plan,
        allocation_id=allocation.allocation_id,
        attempt_id="1",
        transport_factory=factory,
    )

    assert len(results) == 1
    assert runtime.engine.run_id == original_run
    assert runtime.engine.task_id == original_task
    assert runtime.engine.budget.run_ids == [
        f"{plan.run_id}::{allocation.allocation_id}"
    ]
    assert client.acquire_calls[0]["run_id"] == plan.run_id
    assert client.acquire_calls[0]["task_id"] == allocation.task_id


def test_signed_players_phase_is_accepted_by_production_transport(tmp_path):
    runtime, _ = _runtime(tmp_path)
    runtime.engine.run_id = "scheduled__signed-run::players"
    allocation = WorkloadAllocation(
        allocation_id="alloc-" + "8" * 32,
        task_id="capture",
        scope="player",
        workload_class="player_batch_50",
        batch_index=0,
        units=("1",),
        budget_bytes=10_000,
    )
    plan = _signed_plan(
        artifact_id="a" * 64,
        dag_id="dag_ingest_sofascore",
        run_id=runtime.engine.run_id,
        player_universe_ids=("1",),
        allocations=(allocation,),
        control_token="c" * 32,
    )
    client = _LeaseClient([0, 0, 100], final_total=100)
    factory = _TransportFactory(
        client,
        _Capture([_record(b'{"items":[{"id":1}]}')]),
    )

    capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="player_capture",
        workload_plan=plan,
        allocation_id=allocation.allocation_id,
        attempt_id="1",
        transport_factory=factory,
    )

    assert client.acquire_calls[0]["run_id"].endswith("::players")


def test_signed_season_fields_phase_is_accepted_by_production_transport(tmp_path):
    runtime, _ = _runtime(tmp_path)
    runtime.engine.run_id = "scheduled__signed-run::season_fields"
    allocation = WorkloadAllocation(
        allocation_id="alloc-" + "6" * 32,
        task_id="capture",
        scope="season",
        workload_class="season_test",
        batch_index=0,
        units=("1",),
        budget_bytes=10_000,
    )
    other_allocation = WorkloadAllocation(
        allocation_id="alloc-" + "5" * 32,
        task_id="capture_other",
        scope="season",
        workload_class="season_test",
        batch_index=1,
        units=("2",),
        budget_bytes=10_000,
    )
    plan = _signed_plan(
        artifact_id="a" * 64,
        dag_id="dag_refresh_sofascore_all_mens",
        run_id=runtime.engine.run_id,
        player_universe_ids=(),
        allocations=(other_allocation, allocation),
        control_token="c" * 32,
    )
    client = _LeaseClient([0, 0, 100], final_total=100)
    factory = _TransportFactory(
        client,
        _Capture([_record(b'{"items":[{"id":1}]}')]),
    )

    results, _ = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="SS-22758:2627",
        entity="season_fields",
        workload_plan=plan,
        allocation_id=allocation.allocation_id,
        attempt_id="1",
        transport_factory=factory,
    )

    assert len(results) == 1
    assert client.acquire_calls[0]["run_id"].endswith("::season_fields")
    assert client.acquire_calls[0]["allocation_id"] == allocation.allocation_id


def test_challenge_rewarms_same_browser_and_engine_retry_is_accounted(tmp_path):
    runtime, limiter = _runtime(tmp_path)
    client = _LeaseClient([0, 0, 40, 40, 90], final_total=90)
    capture = _Capture(
        [
            _record(b'{"error":{"reason":"challenge"}}', 403, challenge=True),
            _record(b'{"items":[{"id":1}]}'),
        ]
    )
    factory = _TransportFactory(client, capture)

    results, traffic = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=factory,
    )

    assert len(results) == 1
    assert capture.enter_calls == 1
    assert capture.warm_calls == 2
    assert limiter.calls == 4  # warm+fetch, rewarm+fetch
    assert traffic["endpoint_request_count"] == 2
    assert traffic["source_request_count"] == 4
    assert traffic["browser_sessions"] == 1
    assert traffic["browser_navigations"] == 2
    assert traffic["provider_total_bytes"] == 90
    assert traffic["endpoint_provider_bytes"] == {"event": 90}
    assert traffic["endpoint_request_provider_bytes"] == {"event": [40, 50]}


def test_retryable_transport_failure_keeps_per_attempt_provider_breakdown(tmp_path):
    runtime, _ = _runtime(tmp_path)
    client = _LeaseClient(
        [0, 0, 10, 10, 20, 20, 30],
        final_total=30,
    )
    capture = _Capture([None, None, None])
    factory = _TransportFactory(client, capture)

    with pytest.raises(RuntimeError, match="did not reach a publishable state"):
        capture_live_specs(
            runtime,
            [_spec(1)],
            canonical_url="https://www.sofascore.com/event/1",
            scope="ENG-Premier League:2526",
            entity="match_capture",
            transport_factory=factory,
        )

    metrics = runtime.engine.metrics.snapshot()
    assert metrics["paid_proxy_bytes"] == 30
    assert metrics["endpoint_provider_bytes"] == {"event": 30}
    assert metrics["endpoint_request_provider_bytes"] == {
        "event": [10, 10, 10]
    }
    assert sum(metrics["endpoint_provider_bytes"].values()) == 30


def test_warm_exception_retains_session_navigation_and_source_metrics(tmp_path):
    runtime, limiter = _runtime(tmp_path)
    client = _LeaseClient([0, 0, 100], final_total=100)
    capture = _WarmFailureCapture([])
    factory = _TransportFactory(client, capture)

    with pytest.raises(RuntimeError, match="did not reach a publishable state"):
        capture_live_specs(
            runtime,
            [_spec(1)],
            canonical_url="https://www.sofascore.com/event/1",
            scope="ENG-Premier League:2526",
            entity="match_capture",
            transport_factory=factory,
        )

    metrics = runtime.engine.metrics.snapshot()
    assert limiter.calls == 1
    assert metrics["request_count"] == 1
    assert metrics["source_request_count"] == 1
    assert metrics["browser_sessions"] == 1
    assert metrics["navigations"] == 1
    assert metrics["paid_proxy_bytes"] == 100
    assert client.close_calls == 1
    assert capture.enter_calls == capture.exit_calls == capture.warm_calls == 1


def test_dynamic_plan_expands_without_opening_another_session(tmp_path):
    runtime, _ = _runtime(tmp_path)
    first = _spec(1, "event")
    second = _spec(2, "lineups")
    client = _LeaseClient([0, 0, 80, 80, 180], final_total=180)
    capture = _Capture(
        [_record(b'{"items":[{"id":1}]}'), _record(b'{"items":[{"id":2}]}')]
    )
    factory = _TransportFactory(client, capture)

    def planner():
        first_raw = runtime.raw_store.has_payload(first.raw_target)
        specs = (first, second) if first_raw else (first,)
        missing = tuple(
            spec.key
            for spec in specs
            if not runtime.raw_store.has_payload(spec.raw_target)
        )
        return SimpleNamespace(specs=specs, missing_raw_keys=missing)

    captured, final_plan, traffic = capture_live_dynamic_specs(
        runtime,
        planner,
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="season_capture",
        transport_factory=factory,
    )

    assert len(captured) == 2
    assert final_plan.missing_raw_keys == ()
    assert factory.calls == capture.enter_calls == capture.warm_calls == 1
    assert traffic["provider_total_bytes"] == 180


def test_final_meter_tail_is_rejected_as_unattributed_traffic(tmp_path):
    runtime, _ = _runtime(tmp_path)
    client = _LeaseClient([0, 0, 100], final_total=101)
    capture = _Capture([_record(b'{"items":[{"id":1}]}')])
    factory = _TransportFactory(client, capture)

    with pytest.raises(BudgetAccountingError, match="unattributed"):
        capture_live_specs(
            runtime,
            [_spec(1)],
            canonical_url="https://www.sofascore.com/event/1",
            scope="ENG-Premier League:2526",
            entity="match_capture",
            transport_factory=factory,
        )


class _SyntheticTailClient(_LeaseClient):
    def __init__(self, amounts=(100, 20), tails=(10, 5)):
        super().__init__([], final_total=0)
        self.amounts = deque(amounts)
        self.tails = deque(tails)
        self.total = 0
        self.endpoint_map = {}
        self.tail_owner = None
        self.owner = None
        self.closed = False
        self.endpoint_paths = []

    def stats(self, lease):
        stats = self._stats(self.total, closed=self.closed)
        stats.endpoint_request_provider_bytes = {
            key: tuple(values) for key, values in self.endpoint_map.items()
        }
        return stats

    def _seal_tail(self):
        if self.tail_owner is not None:
            amount = self.tails.popleft()
            self.total += amount
            self.endpoint_map[self.tail_owner].append(amount)
            self.tail_owner = None

    def begin_endpoint_with_stats(self, lease, endpoint, *, endpoint_path):
        self._seal_tail()
        self.owner = endpoint
        self.endpoint_paths.append(endpoint_path)
        self.endpoint_counter += 1
        return f"endpoint-{self.endpoint_counter}", self.stats(lease)

    def finish_endpoint(self, lease, request_id):
        amount = self.amounts.popleft()
        self.total += amount
        self.endpoint_map.setdefault(self.owner, []).append(amount)
        self.tail_owner = self.owner
        self.owner = None
        return self.stats(lease)

    def drain(self, lease):
        self._seal_tail()
        self.closed = True
        return self.stats(lease)

    def close(self, lease, **kwargs):
        assert kwargs["endpoint_request_provider_bytes"] == self.endpoint_map
        assert self.closed
        self.close_calls += 1
        return self.stats(lease)


class _OutstandingBudget(_Budget):
    """A full reservation leaves no room for an unrelated tail reservation."""
    def reserve(self, run_id, endpoint):
        if self.reservations or self.spent >= self.policy.hard_run_bytes:
            raise ProxyBudgetExceeded("local reservation has no remaining allowance")
        return super().reserve(run_id, endpoint)


def test_synthetic_tails_are_charged_to_their_owners_without_source_requests(tmp_path):
    runtime, _ = _runtime(tmp_path)
    runtime.engine.budget = _OutstandingBudget()
    budget = runtime.engine.budget
    client = _SyntheticTailClient()
    capture = _Capture([_record(b'{"items":[]}'), _record(b'{"items":[]}')])
    factory = _TransportFactory(client, capture)
    _, traffic = capture_live_specs(
        runtime, [_spec(1, "event"), _spec(1, "lineups")],
        canonical_url="https://www.sofascore.com/event/1", scope="match",
        entity="match_capture", transport_factory=factory,
    )
    assert traffic["endpoint_request_provider_bytes"] == {
        "event": [100, 10], "lineups": [20, 5],
    }
    assert traffic["provider_total_bytes"] == traffic["paid_proxy_bytes"] == budget.spent == 135
    assert traffic["source_request_count"] == 3  # one warm-up plus two fetches
    assert traffic["request_count"] == 2
    assert budget.reservations == {}
    assert client.close_calls == 1
    assert client.endpoint_paths == ["/api/v1/event/1/event", "/api/v1/event/1/lineups"]


def test_zero_synthetic_tail_observations_preserve_the_exact_map(tmp_path):
    runtime, _ = _runtime(tmp_path)
    client = _SyntheticTailClient(amounts=(100,), tails=(0,))
    _, traffic = capture_live_specs(
        runtime, [_spec(1)], canonical_url="https://www.sofascore.com/event/1",
        scope="match", entity="match_capture",
        transport_factory=_TransportFactory(client, _Capture([_record(b'{"items":[]}')])),
    )
    assert traffic["endpoint_request_provider_bytes"] == {"event": [100, 0]}
    assert runtime.engine.budget.spent == 100


@pytest.mark.parametrize("corruption", ("prefix", "unknown_owner", "meter"))
def test_synthetic_tail_corruption_stops_before_the_next_fetch(tmp_path, corruption):
    runtime, _ = _runtime(tmp_path)

    class CorruptClient(_SyntheticTailClient):
        def begin_endpoint_with_stats(self, lease, endpoint, *, endpoint_path):
            boundary, stats = super().begin_endpoint_with_stats(
                lease, endpoint, endpoint_path=endpoint_path,
            )
            if self.endpoint_counter == 2:
                maps = {key: tuple(values) for key, values in self.endpoint_map.items()}
                if corruption == "prefix":
                    maps["event"] = (99, 11)
                elif corruption == "unknown_owner":
                    maps = {"event": (100,), "shotmap": (10,)}
                else:
                    maps["event"] = (100, 9)
                stats.endpoint_request_provider_bytes = maps
            return boundary, stats

    capture = _Capture([_record(b'{"items":[]}'), _record(b'{"items":[]}')])
    with pytest.raises(BudgetAccountingError):
        capture_live_specs(
            runtime, [_spec(1, "event"), _spec(1, "lineups")],
            canonical_url="https://www.sofascore.com/event/1", scope="match",
            entity="match_capture", transport_factory=_TransportFactory(CorruptClient(), capture),
        )
    assert len(capture.responses) == 1


def test_synthetic_tail_meter_is_idempotent(tmp_path):
    runtime, _ = _runtime(tmp_path)
    client = _SyntheticTailClient(amounts=(100,), tails=(10,))
    factory = _TransportFactory(client, _Capture([_record(b'{"items":[]}')]))
    capture_live_specs(
        runtime, [_spec(1)], canonical_url="https://www.sofascore.com/event/1",
        scope="match", entity="match_capture", transport_factory=factory,
    )
    snapshot = runtime.engine.metrics.snapshot()
    factory.transport._sync_sealed_tails(client.stats(client.lease))
    assert runtime.engine.metrics.snapshot()["paid_proxy_bytes"] == snapshot["paid_proxy_bytes"] == 110
    assert runtime.engine.budget.spent == 110


def test_final_synthetic_tail_requires_an_exact_drained_meter(tmp_path):
    runtime, _ = _runtime(tmp_path)

    class UndrainedClient(_SyntheticTailClient):
        def drain(self, lease):
            stats = super().drain(lease)
            stats.active_tunnels = 1
            return stats

    client = UndrainedClient(amounts=(100,), tails=(10,))
    with pytest.raises(BudgetAccountingError, match="not final"):
        capture_live_specs(
            runtime, [_spec(1)], canonical_url="https://www.sofascore.com/event/1",
            scope="match", entity="match_capture",
            transport_factory=_TransportFactory(client, _Capture([_record(b'{"items":[]}')])),
        )
    assert client.close_calls == 0
    assert runtime.engine.budget.spent == 100


def test_ambiguous_local_tail_charge_is_never_repeated_by_close(tmp_path):
    runtime, _ = _runtime(tmp_path)

    class AmbiguousBudget(_Budget):
        def finish(self, run_id, token, *, reported_provider_bytes=None):
            amount = super().finish(run_id, token, reported_provider_bytes=reported_provider_bytes)
            if amount == 10:
                raise OSError("local ledger failed after committing tail charge")
            return amount

    budget = AmbiguousBudget()
    runtime.engine.budget = budget
    capture = _Capture([_record(b'{"items":[]}'), _record(b'{"items":[]}')])
    client = _SyntheticTailClient()
    with pytest.raises(OSError, match="after committing"):
        capture_live_specs(
            runtime, [_spec(1, "event"), _spec(1, "lineups")],
            canonical_url="https://www.sofascore.com/event/1", scope="match",
            entity="match_capture", transport_factory=_TransportFactory(client, capture),
        )
    assert budget.spent == 110
    assert client.close_calls == 0
    assert len(capture.responses) == 1


def test_final_close_cannot_change_the_sealed_tail_map(tmp_path):
    runtime, _ = _runtime(tmp_path)

    class ChangedCloseClient(_SyntheticTailClient):
        def close(self, lease, **kwargs):
            stats = super().close(lease, **kwargs)
            stats.endpoint_request_provider_bytes = {"event": (99, 11)}
            return stats

    client = ChangedCloseClient(amounts=(100,), tails=(10,))
    with pytest.raises(BudgetAccountingError, match="changed the sealed meter"):
        capture_live_specs(
            runtime, [_spec(1)], canonical_url="https://www.sofascore.com/event/1",
            scope="match", entity="match_capture",
            transport_factory=_TransportFactory(client, _Capture([_record(b'{"items":[]}')])),
        )


def test_browser_failure_redacts_lease_token_from_manifest_and_exception(tmp_path):
    runtime, _ = _runtime(tmp_path)
    client = _LeaseClient([0, 0, 0], final_total=0, token="lease-secret")

    class FailingCapture(_Capture):
        def warm_exact_json(self, url):
            self._request()
            raise RuntimeError("proxy password=lease-secret")

    factory = _TransportFactory(
        client,
        FailingCapture([_record(b'{"items":[]}')]),
    )

    with pytest.raises(RuntimeError) as captured:
        capture_live_specs(
            runtime,
            [_spec(1)],
            canonical_url="https://www.sofascore.com/event/1",
            scope="ENG-Premier League:2526",
            entity="match_capture",
            transport_factory=factory,
        )

    assert "lease-secret" not in str(captured.value)
    manifest = runtime.manifest_store.get(_spec(1).key)
    assert manifest is not None
    assert "lease-secret" not in str(manifest.error_message)


def test_canary_probe_keeps_only_hash_and_uses_canary_lease(monkeypatch, tmp_path):
    monkeypatch.setenv("PROXY_FILTER_SOFASCORE_CANARY_HARD_CAP_BYTES", "10000")
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag_canary_sofascore_proxy")
    runtime, limiter = _runtime(tmp_path)
    client = _LeaseClient([0, 0, 120], final_total=120)
    capture = _Capture([_record(b'{"items":[{"id":1}]}')])
    factory = _TransportFactory(
        client,
        capture,
        mode="canary",
        exit_probe_enabled=True,
    )

    _, traffic = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="fixed-canary",
        entity="cold",
        transport_factory=factory,
    )

    assert client.acquire_calls[0]["source"] == "sofascore_canary"
    assert traffic["proxy_exit_hash"] == hash_proxy_exit("203.0.113.7")
    assert "203.0.113.7" not in repr(traffic)
    assert limiter.calls == 3  # warm navigation + probe + exact endpoint


@pytest.mark.parametrize("value", ["0", "false", "no", ""])
def test_paid_transport_rejects_disabled_resource_blocking(
    monkeypatch, tmp_path, value
):
    monkeypatch.setenv("SOFASCORE_BLOCK_RESOURCES", value)
    runtime, _ = _runtime(tmp_path)
    client = _LeaseClient([0], final_total=0)
    factory = _TransportFactory(
        client,
        _Capture([]),
        mode="canary",
        exit_probe_enabled=True,
    )

    with pytest.raises(ValueError, match="resource blocking enabled"):
        factory(
            runtime.engine,
            canonical_url="https://www.sofascore.com/football",
            scope="fixed-canary",
            entity="cold",
        )

    assert client.acquire_calls == []


@pytest.mark.parametrize("value", ["", "not-an-ip", "203.0.113.7 secret"])
def test_exit_hash_rejects_non_ip_without_echoing_value(value):
    with pytest.raises(ValueError) as captured:
        hash_proxy_exit(value)
    if value:
        assert value not in str(captured.value)


# --------------------------------------------------------------------------- #
#  dead residential exit → retryable relaunch (#946)                          #
# --------------------------------------------------------------------------- #
def test_dead_exit_launch_failure_is_retryable_and_relaunches_browser(tmp_path):
    from scrapers.sofascore.camoufox_capture import ProxyConnectivityError

    class _DeadExitLaunchCapture(_Capture):
        def __enter__(self):
            self.enter_calls += 1
            if self.enter_calls == 1:
                raise ProxyConnectivityError("residential exit refused the CONNECT")
            return self

    runtime, _ = _runtime(tmp_path)
    client = _LeaseClient([0, 0, 0, 0, 120], final_total=120)
    capture = _DeadExitLaunchCapture([_record(b'{"items":[{"id":1}]}')])
    factory = _TransportFactory(client, capture)

    results, traffic = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=factory,
    )

    assert len(results) == 1
    assert capture.enter_calls == 2  # first launch died, second succeeded
    assert traffic["browser_sessions"] == 2
    assert traffic["provider_total_bytes"] == 120


def test_dead_exit_warm_timeout_is_retryable_and_tears_down_browser(tmp_path):
    from scrapers.sofascore.camoufox_capture import ProxyConnectivityError

    class _DeadExitWarmCapture(_Capture):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.exit_calls_at_relaunch = None

        def __enter__(self):
            if self.enter_calls >= 1:  # the relaunch
                self.exit_calls_at_relaunch = self.exit_calls
            return super().__enter__()

        def warm_exact_json(self, url):
            self._request()
            self.warm_calls += 1
            self._navigation_count += 1
            if self.warm_calls == 1:
                raise ProxyConnectivityError("exit timed out before anchor loaded")

    runtime, _ = _runtime(tmp_path)
    client = _LeaseClient([0, 0, 0, 0, 120], final_total=120)
    capture = _DeadExitWarmCapture([_record(b'{"items":[{"id":1}]}')])
    factory = _TransportFactory(client, capture)

    results, _ = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=factory,
    )

    assert len(results) == 1
    assert capture.enter_calls == 2
    assert capture.warm_calls == 2
    # The dead browser was torn down before the relaunch (exit_calls was 1 at the
    # moment the second __enter__ ran).
    assert capture.exit_calls_at_relaunch == 1


def test_dead_browser_runtime_is_not_retried(tmp_path):
    class _DeadBrowserRuntimeCapture(_Capture):
        def __enter__(self):
            self.enter_calls += 1
            raise RuntimeError("Sync API inside the asyncio loop")

    runtime, _ = _runtime(tmp_path)
    client = _LeaseClient([0, 0, 0], final_total=0)
    capture = _DeadBrowserRuntimeCapture([_record(b'{"items":[{"id":1}]}')])
    factory = _TransportFactory(client, capture)

    with pytest.raises(RuntimeError, match="did not reach a publishable state"):
        capture_live_specs(
            runtime,
            [_spec(1)],
            canonical_url="https://www.sofascore.com/event/1",
            scope="ENG-Premier League:2526",
            entity="match_capture",
            transport_factory=factory,
        )

    assert capture.enter_calls == 1  # a broken runtime is not retried


def test_dead_exit_retry_accepts_drifted_fingerprint_with_repins_increment(tmp_path):
    # Full recovery flow when the proxy's own failover also failed (all its
    # attempts hit dead exits → client-facing 502 → ProxyConnectivityError):
    # attempt 1 fails against exit A, the proxy has already re-pinned to exit B
    # (repins=1, still no down byte), and attempt 2 observes the drifted
    # fingerprint B.  The repins increment proves the pre-data failover, so the
    # retry must relaunch the browser and succeed on exit B.
    from scrapers.sofascore.camoufox_capture import ProxyConnectivityError

    class _DeadExitLaunchCapture(_Capture):
        def __enter__(self):
            self.enter_calls += 1
            if self.enter_calls == 1:
                raise ProxyConnectivityError("residential exit refused the CONNECT")
            return self

    class RepinningClient(_LeaseClient):
        # (total, fingerprint, repins) per meter observation, in call order:
        # __enter__, request1 before, request1 failure finish_endpoint,
        # request2 before, request2 success finish_endpoint.
        _timeline = [
            (0, "a" * 16, 0),
            (0, "a" * 16, 0),
            (0, "b" * 16, 1),
            (0, "b" * 16, 1),
            (120, "b" * 16, 1),
        ]

        def _next_stats(self, *, closed=False):
            total, fingerprint, repins = self._timeline[
                min(self.stats_calls, len(self._timeline)) - 1
            ]
            return self._stats(
                total,
                closed=closed,
                fingerprint=fingerprint,
                upstream_repins=repins,
            )

        def stats(self, lease):
            self.stats_calls += 1
            return self._next_stats()

        def finish_endpoint(self, lease, request_id):
            self.stats_calls += 1
            return self._next_stats()

        def close(self, lease, **kwargs):
            self.close_calls += 1
            self.stats_calls += 1
            return self._next_stats(closed=True)

    runtime, _ = _runtime(tmp_path)
    client = RepinningClient([], final_total=120)
    capture = _DeadExitLaunchCapture([_record(b'{"items":[{"id":1}]}')])
    factory = _TransportFactory(client, capture)

    results, traffic = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=factory,
    )

    assert len(results) == 1
    assert capture.enter_calls == 2  # dead-exit launch retried with a new dial
    assert traffic["provider_total_bytes"] == 120


def test_starved_lease_names_budget_exhaustion_not_dead_exit(tmp_path):
    # #1044: шлюз урезает аренду до ОСТАТКА аллокации; после почти полного
    # исчерпания попытка получала «валидную» аренду на 29 байт и умирала на
    # первом же платном запросе под чужим именем InvalidProxy. Теперь транспорт
    # называет причину честно и не открывает браузер вовсе.
    runtime, _ = _runtime(tmp_path)

    class StarvedClient(_LeaseClient):
        def acquire(self, **kwargs):
            lease = super().acquire(**kwargs)
            lease.max_bytes = 29
            return lease

        def _stats(self, total, **values):
            stats = super()._stats(total, **values)
            stats.max_bytes = 29
            stats.allocation_remaining_provider_bytes = 29
            return stats

    client = StarvedClient([0], final_total=0)
    capture = _Capture([_record(b'{"items":[]}')])
    factory = _TransportFactory(client, capture)

    with pytest.raises(ProxyBudgetExceeded, match="budget is exhausted"):
        capture_live_specs(
            runtime,
            [_spec(1)],
            canonical_url="https://www.sofascore.com/event/1",
            scope="ENG-Premier League:2526",
            entity="match_capture",
            transport_factory=factory,
        )

    assert client.close_calls == 1
    assert capture.enter_calls == 0


# --- #1218 B2: a lease lost mid-batch is re-leased once, not fatal ----------


class _LeaseSequenceFactory:
    """Hand out one prepared transport factory per lease construction."""

    def __init__(self, *factories):
        self.factories = deque(factories)
        self.attempt_ids = []

    def __call__(self, engine, **kwargs):
        self.attempt_ids.append(kwargs.get("attempt_id"))
        return self.factories.popleft()(engine, **kwargs)


class _RecordingCloseClient(_LeaseClient):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.close_completed = []

    def close(self, lease, **kwargs):
        self.close_completed.append(kwargs.get("completed"))
        return super().close(lease, **kwargs)


class _EndpointConcurrentClient(_RecordingCloseClient):
    """The gateway latched the lease: the 2nd endpoint boundary is refused."""

    def begin_endpoint(self, lease, endpoint, *, endpoint_path=""):
        if self.endpoint_counter == 1:
            raise SofascoreLeaseRejected(
                "proxy lease API rejected POST /v1/leases/lease-1/endpoints "
                "(HTTP 409): lease cannot start a concurrent endpoint request",
                status_code=409,
                code="endpoint_concurrent",
            )
        return super().begin_endpoint(lease, endpoint)


class _BusySlotClient(_LeaseClient):
    """The reaper has not reclaimed the lost lease's slot yet."""

    def acquire(self, **kwargs):
        raise SofascoreLeaseRejected(
            "proxy lease API rejected POST /v1/leases (HTTP 429): SofaScore "
            "paid-proxy concurrency limit reached",
            status_code=429,
            code="concurrency_limited",
        )


def _relaunch_plan(runtime):
    allocation = WorkloadAllocation(
        allocation_id="alloc-" + "7" * 32,
        task_id="capture",
        scope="match",
        workload_class="match_batch_25",
        batch_index=0,
        units=("1", "2"),
        budget_bytes=10_000,
    )
    plan = _signed_plan(
        artifact_id="a" * 64,
        dag_id="dag_ingest_sofascore",
        run_id=runtime.engine.run_id,
        player_universe_ids=(),
        allocations=(allocation,),
        control_token="c" * 32,
    )
    return plan, allocation


def _capture_batch(runtime, specs, plan, allocation, factory):
    return capture_live_specs(
        runtime,
        specs,
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        workload_plan=plan,
        allocation_id=allocation.allocation_id,
        attempt_id="1",
        transport_factory=factory,
    )


def test_lease_lost_mid_batch_is_released_once_and_the_batch_continues(
    tmp_path, monkeypatch
):
    # Night 23→24.08: 9 of 12 red campaign runs were HTTP 409 on the endpoint
    # boundary after the gateway latched the lease (#1218).  The batch must
    # close the dead lease/browser, wait past the reaper grace, take a fresh
    # lease under a relaunch attempt id and continue from the failed spec.
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    sleeps = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", sleeps.append
    )
    # enter, spec1 before, spec1 finish, spec2 before, spec2 failure meter
    lost_client = _EndpointConcurrentClient([0, 0, 100, 100, 100], final_total=100)
    lost_capture = _Capture([_record(b'{"items":[{"id":1}]}')])
    fresh_client = _RecordingCloseClient([0, 0, 150], final_total=150)
    fresh_capture = _Capture([_record(b'{"items":[{"id":2}]}')])
    factory = _LeaseSequenceFactory(
        _TransportFactory(lost_client, lost_capture),
        _TransportFactory(fresh_client, fresh_capture),
    )

    results, traffic = _capture_batch(
        runtime, [_spec(1, "event"), _spec(2, "lineups")], plan, allocation, factory
    )

    # Both payloads are normalized and only wait for their Bronze MERGE.
    assert [result.manifest.error_type for result in results] == [
        "DeferredMaterialization",
        "DeferredMaterialization",
    ]
    assert factory.attempt_ids == ["1", "1:relaunch1"]
    assert sleeps == [35]
    assert lost_client.close_completed == [False]
    assert fresh_client.close_completed == [True]
    assert lost_capture.exit_calls == 1  # browser gone before the new lease
    assert lost_capture.fetch_paths == ["/api/v1/event/1/event"]
    assert fresh_capture.fetch_paths == ["/api/v1/event/2/lineups"]
    assert traffic["lease_relaunches"] == 1
    assert traffic["provider_total_bytes"] == traffic["paid_proxy_bytes"] == 250
    assert traffic["endpoint_provider_bytes"] == {"event": 100, "lineups": 150}
    assert traffic["browser_sessions"] == 2


def test_gateway_latch_seen_on_the_endpoint_meter_is_a_lost_lease(
    tmp_path, monkeypatch
):
    # The other 409-class disguise: the fetch itself succeeded, but the endpoint
    # meter already reports the lease closed AND budget_exceeded — the latch
    # signature (real exhaustion only flags budget_exceeded).  Previously this
    # died as "exhausted the logical DAG-run budget" at 0.4 MB of 1.4 MB.
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    sleeps = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", sleeps.append
    )

    class _LatchedOnFinishClient(_RecordingCloseClient):
        def finish_endpoint(self, lease, request_id):
            stats = super().finish_endpoint(lease, request_id)
            if self.endpoint_counter == 2:
                stats.closed = True
                stats.budget_exceeded = True
            return stats

    # enter, spec1 before, spec1 finish, spec2 before, spec2 finish (latched),
    # final meter after the close attempt
    lost_client = _LatchedOnFinishClient(
        [0, 0, 100, 100, 160, 160], final_total=160
    )
    lost_capture = _Capture(
        [_record(b'{"items":[{"id":1}]}'), _record(b'{"items":[{"id":2}]}')]
    )
    fresh_client = _RecordingCloseClient([0, 0, 150], final_total=150)
    fresh_capture = _Capture([_record(b'{"items":[{"id":2}]}')])
    factory = _LeaseSequenceFactory(
        _TransportFactory(lost_client, lost_capture),
        _TransportFactory(fresh_client, fresh_capture),
    )

    results, traffic = _capture_batch(
        runtime, [_spec(1, "event"), _spec(2, "lineups")], plan, allocation, factory
    )

    assert len(results) == 2
    assert factory.attempt_ids == ["1", "1:relaunch1"]
    assert sleeps == [35]
    assert lost_client.close_completed == [False]
    assert traffic["lease_relaunches"] == 1
    # The bytes billed on the lost lease (100 + 60) stay in this batch's meter.
    assert traffic["provider_total_bytes"] == traffic["paid_proxy_bytes"] == 310
    assert traffic["endpoint_provider_bytes"] == {"event": 100, "lineups": 210}


def test_relaunch_waits_for_the_reaper_to_free_the_slot(tmp_path, monkeypatch):
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    sleeps = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", sleeps.append
    )
    busy = _TransportFactory(_BusySlotClient([], final_total=0), _Capture([]))
    factory = _LeaseSequenceFactory(
        _TransportFactory(
            _EndpointConcurrentClient([0, 0, 100, 100, 100], final_total=100),
            _Capture([_record(b'{"items":[{"id":1}]}')]),
        ),
        busy,
        busy,
        _TransportFactory(
            _LeaseClient([0, 0, 150], final_total=150),
            _Capture([_record(b'{"items":[{"id":2}]}')]),
        ),
    )

    results, traffic = _capture_batch(
        runtime, [_spec(1, "event"), _spec(2, "lineups")], plan, allocation, factory
    )

    assert len(results) == 2
    assert factory.attempt_ids == ["1"] + ["1:relaunch1"] * 3
    assert sleeps == [35, 10, 10]
    assert traffic["lease_relaunches"] == 1


def test_relaunch_gives_up_when_the_slot_stays_busy(tmp_path, monkeypatch):
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    sleeps = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", sleeps.append
    )
    busy = _TransportFactory(_BusySlotClient([], final_total=0), _Capture([]))
    factory = _LeaseSequenceFactory(
        _TransportFactory(
            _EndpointConcurrentClient([0, 0, 100, 100, 100], final_total=100),
            _Capture([_record(b'{"items":[{"id":1}]}')]),
        ),
        busy,
        busy,
        busy,
    )

    with pytest.raises(SofascoreLeaseRejected, match="concurrency limit"):
        _capture_batch(
            runtime,
            [_spec(1, "event"), _spec(2, "lineups")],
            plan,
            allocation,
            factory,
        )

    assert factory.attempt_ids == ["1"] + ["1:relaunch1"] * 3
    assert sleeps == [35, 10, 10]


def test_exhausted_allocation_is_not_releaunched_again(tmp_path, monkeypatch):
    # A real budget verdict ends the batch: the fresh lease is clamped below
    # the viable floor (#1044) → ProxyBudgetExceeded, no third lease.
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    sleeps = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", sleeps.append
    )

    class _StarvedClient(_LeaseClient):
        def acquire(self, **kwargs):
            lease = super().acquire(**kwargs)
            lease.max_bytes = 29
            return lease

        def _stats(self, total, **values):
            stats = super()._stats(total, **values)
            stats.max_bytes = 29
            stats.allocation_remaining_provider_bytes = 29
            return stats

    factory = _LeaseSequenceFactory(
        _TransportFactory(
            _EndpointConcurrentClient([0, 0, 100, 100, 100], final_total=100),
            _Capture([_record(b'{"items":[{"id":1}]}')]),
        ),
        _TransportFactory(_StarvedClient([0], final_total=0), _Capture([])),
    )

    with pytest.raises(ProxyBudgetExceeded, match="budget is exhausted"):
        _capture_batch(
            runtime,
            [_spec(1, "event"), _spec(2, "lineups")],
            plan,
            allocation,
            factory,
        )

    assert factory.attempt_ids == ["1", "1:relaunch1"]
    assert sleeps == [35]


def test_second_lost_lease_is_fatal(tmp_path, monkeypatch):
    # Exactly one relaunch per capture_live_specs call: the relaunched lease
    # dying too surfaces the spec's own failure, no third lease, no more sleep.
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    sleeps = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", sleeps.append
    )
    factory = _LeaseSequenceFactory(
        _TransportFactory(
            _EndpointConcurrentClient([0, 0, 100, 100, 100], final_total=100),
            _Capture([_record(b'{"items":[{"id":1}]}')]),
        ),
        _TransportFactory(
            _EndpointConcurrentClient([0, 0, 100, 100, 100], final_total=100),
            _Capture([_record(b'{"items":[{"id":2}]}')]),
        ),
    )

    with pytest.raises(RuntimeError, match="did not reach a publishable state"):
        _capture_batch(
            runtime,
            [_spec(1, "event"), _spec(2, "lineups"), _spec(3, "lineups")],
            plan,
            allocation,
            factory,
        )

    assert factory.attempt_ids == ["1", "1:relaunch1"]
    assert sleeps == [35]


class _LatchedAtCloseClient(_LeaseClient):
    """The gateway latched the lease: close is refused with the real 409.

    ``/close`` of a latched lease answers ``409 lease_close_pending`` ("lease
    provider counters are not final"); its ``/stats`` stay readable and report
    ``final_total`` from then on (the tail read after the last boundary).
    """

    def close(self, lease, **kwargs):
        self.close_calls += 1
        raise SofascoreLeaseRejected(
            "proxy lease API rejected DELETE /v1/leases/lease-1/close "
            "(HTTP 409): lease provider counters are not final",
            status_code=409,
            code="lease_close_pending",
        )

    def stats(self, lease):
        if self.close_calls:
            self.stats_calls += 1
            return self._stats(self.final_total, closed=True)
        return super().stats(lease)


def test_lease_lost_at_close_after_the_last_spec_keeps_the_results(
    tmp_path, monkeypatch
):
    # A tail latch makes the gateway refuse a clean close with the real 409
    # lease_close_pending.  Every spec is captured and the final meter equals
    # what the endpoints were charged, so there is nothing to re-lease.
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    sleeps = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", sleeps.append
    )
    client = _LatchedAtCloseClient([0, 0, 100], final_total=100)
    factory = _LeaseSequenceFactory(
        _TransportFactory(client, _Capture([_record(b'{"items":[{"id":1}]}')]))
    )

    results, traffic = _capture_batch(
        runtime, [_spec(1, "event")], plan, allocation, factory
    )

    assert len(results) == 1
    assert client.close_calls == 1
    assert factory.attempt_ids == ["1"]
    assert sleeps == []
    assert traffic["lease_relaunches"] == 0
    assert traffic["provider_total_bytes"] == traffic["paid_proxy_bytes"] == 100


def test_tail_bytes_after_a_lost_close_of_a_complete_batch_fail_accounting(
    tmp_path, monkeypatch
):
    # Same 409 at close, but the final meter shows 30 bytes the gateway read
    # after the last endpoint boundary.  Nobody can be charged for them any
    # more, so the batch must not report itself as fully paid.
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", lambda _s: None
    )
    client = _LatchedAtCloseClient([0, 0, 100], final_total=130)
    factory = _LeaseSequenceFactory(
        _TransportFactory(client, _Capture([_record(b'{"items":[{"id":1}]}')]))
    )

    with pytest.raises(BudgetAccountingError, match="meter=130, endpoints=100"):
        _capture_batch(runtime, [_spec(1, "event")], plan, allocation, factory)

    assert factory.attempt_ids == ["1"]


def test_protocol_error_at_close_is_an_error_not_a_lost_lease(
    tmp_path, monkeypatch
):
    # Inconsistent close statistics (closed=False, tunnels left, id mismatch)
    # are a protocol error, not the gateway's latch: no relaunch, no
    # "complete batch" shortcut — the error surfaces as before B2.
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    sleeps = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", sleeps.append
    )

    class _InconsistentCloseClient(_LeaseClient):
        def close(self, lease, **kwargs):
            self.close_calls += 1
            raise SofascoreLeaseProtocolError("proxy lease did not close cleanly")

    client = _InconsistentCloseClient([0, 0, 100], final_total=100)
    factory = _LeaseSequenceFactory(
        _TransportFactory(client, _Capture([_record(b'{"items":[{"id":1}]}')]))
    )

    with pytest.raises(SofascoreLeaseProtocolError, match="did not close cleanly"):
        _capture_batch(runtime, [_spec(1, "event")], plan, allocation, factory)

    assert factory.attempt_ids == ["1"]
    assert sleeps == []


def test_tail_bytes_on_the_lost_lease_final_meter_are_charged_to_the_batch(
    tmp_path, monkeypatch
):
    # The meter read at the moment of loss (100) is not final: while closing
    # the latched lease the gateway reads a 30-byte provider tail.  The final
    # meter is read AFTER the close attempt and the tail is charged to the
    # lost endpoint, so the relaunched batch reports 130 + 150 paid bytes.
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    sleeps = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", sleeps.append
    )

    class _TailAfterCloseClient(_EndpointConcurrentClient):
        def close(self, lease, **kwargs):
            self.close_completed.append(kwargs.get("completed"))
            self.close_calls += 1
            raise SofascoreLeaseRejected(
                "proxy lease API rejected DELETE /v1/leases/lease-1/close "
                "(HTTP 409): lease provider counters are not final",
                status_code=409,
                code="lease_close_pending",
            )

        def stats(self, lease):
            if self.close_calls:
                self.stats_calls += 1
                return self._stats(self.final_total, closed=True)
            return super().stats(lease)

    # enter, spec1 before, spec1 finish, spec2 before, (meter at loss)
    lost_client = _TailAfterCloseClient([0, 0, 100, 100, 100], final_total=130)
    fresh_client = _RecordingCloseClient([0, 0, 150], final_total=150)
    factory = _LeaseSequenceFactory(
        _TransportFactory(lost_client, _Capture([_record(b'{"items":[{"id":1}]}')])),
        _TransportFactory(fresh_client, _Capture([_record(b'{"items":[{"id":2}]}')])),
    )

    results, traffic = _capture_batch(
        runtime, [_spec(1, "event"), _spec(2, "lineups")], plan, allocation, factory
    )

    assert len(results) == 2
    assert factory.attempt_ids == ["1", "1:relaunch1"]
    assert sleeps == [35]
    assert lost_client.close_completed == [False]
    assert traffic["lease_relaunches"] == 1
    assert traffic["provider_total_bytes"] == traffic["paid_proxy_bytes"] == 280
    assert traffic["endpoint_provider_bytes"] == {"event": 100, "lineups": 180}


def test_lease_traffic_reports_the_429_delta_of_this_lease_only(tmp_path):
    runtime, _ = _runtime(tmp_path)
    engine = runtime.engine
    engine.metrics.source_rate_limited()
    before = engine.metrics.snapshot()
    engine.metrics.source_rate_limited()
    engine.metrics.source_rate_limited()
    transport = SimpleNamespace(
        provider_snapshot=lambda: {"provider_total_bytes": 0}
    )

    traffic = _live_traffic(engine, before, transport)

    assert before["http_429"] == 1
    assert traffic["http_429"] == 2
    assert _zero_traffic()["http_429"] == 0


def test_wrapping_transport_without_lease_lost_flag_captures_normally(tmp_path):
    # The paid canary wraps the production adapter in a recorder that does not
    # expose ``lease_lost`` (bench_sofascore_paid_canary.RecordingCanaryTransport);
    # the batch loop must treat a missing flag as "lease not lost", not crash.
    runtime, _ = _runtime(tmp_path)
    client = _LeaseClient([0, 0, 100, 100, 250], final_total=250)
    capture = _Capture(
        [_record(b'{"items":[{"id":1}]}'), _record(b'{"items":[{"id":2}]}')]
    )

    class _WrappingFactory(_TransportFactory):
        def __call__(self, engine, **kwargs):
            transport = super().__call__(engine, **kwargs)
            del transport.lease_lost
            return transport

    factory = _WrappingFactory(client, capture)

    results, traffic = capture_live_specs(
        runtime,
        [_spec(1, "event"), _spec(2, "lineups")],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=factory,
    )

    assert len(results) == 2
    assert factory.calls == client.close_calls == 1
    assert traffic["paid_proxy_bytes"] == 250
    assert traffic["lease_relaunches"] == 0


def _channel_down(path="/v1/leases/lease-1/stats", method="GET"):
    return SofascoreLeaseControlUnavailable(
        f"proxy control channel failure ({method} {path}, 4 attempts in 7.0s): "
        "Read timed out. token=lease-secret",
        attempts=4,
        elapsed_seconds=7.0,
    )


def test_control_channel_failure_before_fetch_closes_the_reservation_at_zero(
    tmp_path,
):
    # #1349, 28 of 43 leaks 19–21.09: the pre-fetch meter read died on the
    # gateway's own control channel outside the typed try, the engine saw an
    # "untyped" failure and kept the whole class ceiling reserved.
    runtime, _ = _runtime(tmp_path)

    class _ChannelDownClient(_LeaseClient):
        def stats(self, lease):
            if self.stats_calls >= 1:  # every read after the lease was opened
                self.stats_calls += 1
                raise _channel_down()
            return super().stats(lease)

    client = _ChannelDownClient([0], final_total=0)
    capture = _Capture([_record(b'{"items":[]}')])
    factory = _TransportFactory(client, capture)

    with pytest.raises(RuntimeError, match="control channel failure") as captured:
        capture_live_specs(
            runtime,
            [_spec(1)],
            canonical_url="https://www.sofascore.com/event/1",
            scope="ENG-Premier League:2526",
            entity="match_capture",
            transport_factory=factory,
        )

    budget = runtime.engine.budget
    assert budget.reservations == {}  # outstanding = 0: nothing left reserved
    assert budget.spent == 0
    metrics = runtime.engine.metrics.snapshot()
    assert metrics["control_channel_failures"] == 3  # retried, then failed
    assert metrics["paid_proxy_bytes"] == 0
    assert capture.fetch_paths == []
    assert "lease-secret" not in str(captured.value)
    manifest = runtime.engine.manifest_store.get(_spec(1).key)
    assert manifest.error_type == "TransportError"
    assert "SofaScore control channel failed before fetch" in manifest.error_message


def test_one_control_channel_blip_before_fetch_is_retried_on_the_same_lease(
    tmp_path,
):
    runtime, _ = _runtime(tmp_path)

    class _BlipClient(_LeaseClient):
        def stats(self, lease):
            if self.stats_calls == 1:
                self.stats_calls += 1
                raise _channel_down()
            return super().stats(lease)

    # enter, (blip), spec1 before, spec1 finish
    client = _BlipClient([0, 0, 80], final_total=80)
    capture = _Capture([_record(b'{"items":[{"id":1}]}')])
    factory = _TransportFactory(client, capture)

    results, traffic = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=factory,
    )

    assert [r.manifest.error_type for r in results] == ["DeferredMaterialization"]
    assert runtime.engine.budget.reservations == {}
    assert runtime.engine.budget.spent == 80
    assert traffic["paid_proxy_bytes"] == traffic["provider_total_bytes"] == 80
    assert traffic["control_channel_failures"] == 1
    assert factory.calls == 1


class _FinishChannelDownClient(_RecordingCloseClient):
    """The fetch landed, then the endpoint-meter DELETE died on the channel."""

    def finish_endpoint(self, lease, request_id):
        raise _channel_down(
            "/v1/leases/lease-1/endpoints/endpoint-1", method="DELETE"
        )

    def close(self, lease, **kwargs):
        # The boundary is still open, so the gateway's counters are not final.
        self.close_completed.append(kwargs.get("completed"))
        self.close_calls += 1
        raise SofascoreLeaseRejected(
            "proxy lease API rejected DELETE /v1/leases/lease-1/close "
            "(HTTP 409): lease provider counters are not final",
            status_code=409,
            code="lease_close_pending",
        )


class _ClosedOutClient(_FinishChannelDownClient):
    """After the refused close the gateway reports the lease's last meter."""

    def __init__(self, totals, *, final_total, final_meter, **final_state):
        super().__init__(totals, final_total=final_total)
        self.final_meter = final_meter
        self.final_state = final_state

    def stats(self, lease):
        if self.close_calls:
            self.stats_calls += 1
            return self._stats(self.final_meter, **self.final_state)
        return super().stats(lease)


def _record_transport_errors(runtime):
    seen = []
    original = runtime.engine.metrics.transport_error

    def spy(endpoint, error):
        seen.append(error)
        return original(endpoint, error)

    runtime.engine.metrics.transport_error = spy
    return seen


def test_control_channel_failure_after_fetch_charges_the_final_meter_and_releases(
    tmp_path, monkeypatch
):
    # #1349, 15 of 43 leaks: the fetch succeeded but the endpoint meter close
    # died on the control channel.  The lease is finished: its meter is read
    # independently (close refused as pending, then stats) and charged exactly
    # ONLY once the gateway proves it final (closed, no tunnel, no byte
    # reservation) — here body plus a 40-byte tail — and the spec is re-fetched
    # on a fresh lease.  The source requests of the failed attempt survive the
    # browser teardown of the close (Astra round 3, P1 #2).
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    errors = _record_transport_errors(runtime)
    sleeps = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", sleeps.append
    )
    body = b'{"items":[{"id":1}]}'
    final_meter = len(body) + 40

    # enter, spec1 before; the final meter after the refused close
    lost_client = _ClosedOutClient(
        [0, 0], final_total=0, final_meter=final_meter, closed=True
    )
    lost_capture = _Capture([_record(body)])
    fresh_client = _RecordingCloseClient([0, 0, 150], final_total=150)
    fresh_capture = _Capture([_record(body)])
    factory = _LeaseSequenceFactory(
        _TransportFactory(lost_client, lost_capture),
        _TransportFactory(fresh_client, fresh_capture),
    )

    results, traffic = _capture_batch(
        runtime, [_spec(1, "event")], plan, allocation, factory
    )

    assert [r.manifest.error_type for r in results] == ["DeferredMaterialization"]
    assert factory.attempt_ids == ["1", "1:relaunch1"]
    assert sleeps == [35]
    assert lost_client.close_completed == [False]
    assert lost_capture.fetch_paths == ["/api/v1/event/1/event"]
    assert fresh_capture.fetch_paths == ["/api/v1/event/1/event"]
    [failure] = errors
    assert "accounting=exact" in str(failure)
    # warm + fetch on the lost lease, counted before its browser was closed
    assert failure.source_requests == lost_capture._source_request_count == 2
    budget = runtime.engine.budget
    assert budget.reservations == {}
    assert budget.spent == final_meter + 150
    assert traffic["lease_relaunches"] == 1
    assert traffic["provider_total_bytes"] == traffic["paid_proxy_bytes"] == (
        final_meter + 150
    )
    assert traffic["endpoint_provider_bytes"] == {"event": final_meter + 150}
    assert traffic["accounting_uncertain"] == 0
    assert traffic["control_channel_failures"] == 1


@pytest.mark.parametrize(
    "final_state",
    [
        {"closed": False},
        {"closed": True, "active_tunnels": 1},
        {"closed": True, "reserved_bytes": 512},
    ],
    ids=["not-closed", "tunnel-still-draining", "bytes-still-reserved"],
)
def test_readable_but_nonfinal_meter_after_fetch_is_an_estimate_without_relaunch(
    final_state, tmp_path, monkeypatch
):
    # Astra round 3, P1 #1: a readable meter is not a final one.  While the
    # gateway still drains a tunnel or holds a byte reservation, more bytes
    # can land after the snapshot, so the charge is only a lower bound and
    # the batch must not re-lease on it (#1218).
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    errors = _record_transport_errors(runtime)
    sleeps = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", sleeps.append
    )
    body = b'{"items":[{"id":1}]}'
    snapshot = len(body) + 40  # non-final, but larger than the body

    client = _ClosedOutClient(
        [0, 0], final_total=0, final_meter=snapshot, **final_state
    )
    capture = _Capture([_record(body)])
    factory = _LeaseSequenceFactory(_TransportFactory(client, capture))

    with pytest.raises(RuntimeError, match="accounting=estimated"):
        _capture_batch(runtime, [_spec(1, "event")], plan, allocation, factory)

    assert factory.attempt_ids == ["1"]
    assert sleeps == []
    [failure] = errors
    assert failure.retryable is False
    assert failure.accounting_uncertain is True
    assert failure.source_requests == 2  # warm + fetch, not zeroed by close
    budget = runtime.engine.budget
    assert budget.reservations == {}
    assert budget.spent == snapshot
    metrics = runtime.engine.metrics.snapshot()
    assert metrics["accounting_uncertain"] == 1
    assert metrics["source_request_count"] == 2


def test_unreadable_final_meter_after_fetch_charges_a_lower_bound_and_never_releases(
    tmp_path, monkeypatch
):
    # Channel down for the whole close-out: the charge is only a lower bound
    # (the body), so the batch must fail instead of re-leasing on it (#1218
    # invariant) — with the reservation closed, not leaked.
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", lambda _s: None
    )
    body = b'{"items":[{"id":1}]}'

    class _DeadChannelClient(_FinishChannelDownClient):
        def stats(self, lease):
            if self.stats_calls >= 2:  # after enter + the pre-fetch read
                self.stats_calls += 1
                raise _channel_down()
            return super().stats(lease)

    client = _DeadChannelClient([0, 0], final_total=0)
    capture = _Capture([_record(body)])
    factory = _LeaseSequenceFactory(_TransportFactory(client, capture))

    errors = _record_transport_errors(runtime)

    with pytest.raises(RuntimeError, match="accounting=estimated") as captured:
        _capture_batch(runtime, [_spec(1, "event")], plan, allocation, factory)

    assert "control channel failure" in str(captured.value)
    [failure] = errors
    assert failure.source_requests == 2  # warm + fetch, not zeroed by close
    assert factory.attempt_ids == ["1"]
    budget = runtime.engine.budget
    assert budget.reservations == {}
    assert budget.spent == len(body)
    metrics = runtime.engine.metrics.snapshot()
    assert metrics["accounting_uncertain"] == 1
    assert metrics["control_channel_failures"] == 1


def _signed_player_batch(runtime):
    runtime.engine.run_id = "scheduled__signed-run::players"
    allocation = WorkloadAllocation(
        allocation_id="alloc-" + "7" * 32,
        task_id="capture",
        scope="player",
        workload_class="player_batch_50",
        batch_index=0,
        units=("1", "2"),
        budget_bytes=10_000,
    )
    plan = _signed_plan(
        artifact_id="a" * 64,
        dag_id="dag_ingest_sofascore",
        run_id=runtime.engine.run_id,
        player_universe_ids=("1", "2"),
        allocations=(allocation,),
        control_token="c" * 32,
    )
    return plan, allocation


def _capture_player_batch(runtime, plan, allocation, **kwargs):
    client = _LeaseClient([0, 0, 100, 100, 250], final_total=250)
    factory = _TransportFactory(
        client,
        _Capture(
            [
                # The first player's payload breaks the schema (#1352: POR).
                _record(b'{"unexpected":{"id":1}}'),
                _record(b'{"items":[{"id":2}]}'),
            ]
        ),
    )
    return capture_live_specs(
        runtime,
        [_spec(1), _spec(2)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="player_capture",
        workload_plan=plan,
        allocation_id=allocation.allocation_id,
        attempt_id="1",
        transport_factory=factory,
        **kwargs,
    )


def test_signed_player_batch_keeps_going_past_a_schema_error_record(tmp_path):
    """#1352 (Astra r1 #1): one schema_error player no longer aborts the paid batch."""
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _signed_player_batch(runtime)

    results, _ = _capture_player_batch(
        runtime, plan, allocation, tolerate_schema_error=True
    )

    assert [result.manifest.status.value for result in results] == [
        "schema_error",
        "retryable_failure",
    ]
    assert results[1].manifest.error_type == "DeferredMaterialization"

    # A later pass replays the retained raw of the broken record without a
    # lease and still tolerates it.
    def forbidden(*args, **kwargs):
        raise AssertionError("raw replay opened a paid transport")

    replayed, traffic = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/event/1",
        scope="ENG-Premier League:2526",
        entity="player_capture",
        transport_factory=forbidden,
        tolerate_schema_error=True,
    )
    assert replayed[0].manifest.status.value == "schema_error"
    assert traffic["paid_proxy_bytes"] == 0


def test_signed_batch_without_tolerance_still_aborts_on_schema_error(tmp_path):
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _signed_player_batch(runtime)

    with pytest.raises(RuntimeError, match="did not reach a publishable state"):
        _capture_player_batch(runtime, plan, allocation)


@pytest.mark.parametrize("endpoint", ["lineups", "incidents", "statistics", "shotmap"])
@pytest.mark.parametrize(
    ("tournament_id", "season_id", "target_id", "provider_bytes"),
    [
        (11534, 98011, 16477208, 61_923),
        (11534, 98011, 16477208, 61_916),
        (16676, 98454, 16574877, 61_060),
        (16676, 98454, 16574877, 61_090),
        (36, 96658, 16362028, 70_209),
        (36, 96658, 16362028, 70_143),
    ],
)
def test_sparse_resume_first_endpoint_accounts_browser_bootstrap(
    tmp_path, endpoint, tournament_id, season_id, target_id, provider_bytes,
):
    """Replay paid totals of the six failed attempts on 2026-10-14.

    Retained event raw leaves a different first endpoint owning cold browser
    bytes. The real v4 loader, headroom and signed-allocation ledger must agree.
    """
    policy = _with_allocation_headroom(load_verified_policy(
        Path(__file__).resolve().parents[3] / "configs/sofascore/workload_policy.json",
        workload_class=match_workload_class(),
    ))
    runtime, _ = _runtime(tmp_path, hard_run_bytes=policy.hard_run_bytes)
    runtime.engine.budget = SharedBudgetLedger(tmp_path / "budget.json", policy)
    allocation = WorkloadAllocation(
        allocation_id="alloc-" + "9" * 32,
        task_id="capture_match_batch_00000", scope="match",
        workload_class=policy.workload_class, batch_index=0, units=("1",),
        budget_bytes=policy.hard_run_bytes,
    )
    plan = _signed_plan(
        artifact_id=policy.parent_artifact_id, dag_id="dag_ingest_sofascore",
        run_id=runtime.engine.run_id, player_universe_ids=(),
        allocations=(allocation,), control_token="c" * 32,
    )
    client = _LeaseClient([0, 0, provider_bytes], final_total=provider_bytes)
    original_stats = client._stats
    client._stats = lambda total, **values: original_stats(
        total, artifact_id=policy.parent_artifact_id, **values
    )
    factory = _TransportFactory(client, _Capture([_record(b'{"items":[{"id":1}]}')]))

    def scoped_spec(name):
        return replace(
            _spec(target_id, name),
            key=ManifestKey(
                str(tournament_id), str(season_id), "event", str(target_id), name, "final",
            ),
        )

    replay_spec = scoped_spec("event")
    runtime.raw_store.store_bytes(
        replay_spec.raw_target, b'{"items":[{"id":1}]}',
        request_url=replay_spec.url, http_status=200,
        response_headers={"content-type": "application/json"},
    )
    results, traffic = capture_live_specs(
        runtime, [replay_spec, scoped_spec(endpoint)],
        canonical_url=f"https://www.sofascore.com/event/{target_id}",
        scope=f"SS-{tournament_id}:{season_id}", entity="match_capture",
        transport_factory=factory,
        workload_plan=plan, allocation_id=allocation.allocation_id, attempt_id="1",
    )

    assert len(results) == 2
    assert results[0].replay_hit is True
    assert results[0].network_used is False
    assert results[1].manifest.provider_bytes == provider_bytes
    assert runtime.engine.metrics.snapshot()["replay_hits"] == 1
    assert traffic["provider_total_bytes"] == provider_bytes
    snapshot = runtime.engine.budget.snapshot(f"{plan.run_id}::{allocation.allocation_id}")
    assert snapshot["spent_provider_bytes"] == provider_bytes
    assert snapshot["hard_run_bytes"] == policy.hard_run_bytes == 1_317_644
    assert snapshot["reservations"] == {}


@pytest.mark.parametrize("delta", [1, 2])
@pytest.mark.parametrize("scenario", ["success", "persistent", "exhausted", "close_error", "timeout", "api_error", "empty204", "empty404"])
def test_anchor_captcha_retries_with_fresh_browser_and_exact_meter(tmp_path, delta, scenario):
    from unittest.mock import MagicMock
    from scrapers.sofascore.camoufox_capture import SofascoreCamoufoxCapture

    runtime, _ = _runtime(tmp_path)
    client = _LeaseClient([0, 0, 40, 40, 90], final_total=90)
    captures = []
    empty_status = {"empty204": 204, "empty404": 404}.get(scenario)
    if empty_status:
        client.totals = deque([0, 0, 40, 40, 90, 90, 120])
        client.final_total = 120
    persistent = scenario in {"persistent", "close_error"}
    failed = persistent or scenario in {"timeout", "api_error"}
    if scenario == "exhausted":
        original_reserve = runtime.engine.budget.reserve
        def reserve(run_id, endpoint):
            if runtime.engine.budget.spent:
                raise ProxyBudgetExceeded("test allocation exhausted")
            return original_reserve(run_id, endpoint)
        runtime.engine.budget.reserve = reserve
        client.totals = deque([0, 0, 40])
        client.final_total = 40
    if scenario == "close_error":
        def close(*_args, **_kwargs):
            raise SofascoreLeaseProtocolError("separate close failure")
        client.close = close

    class Browser(_Capture):
        def warm_exact_json(self, url):
            challenged = persistent or len(captures) == 1
            if scenario == "timeout" and len(captures) == 2:
                from scrapers.sofascore.camoufox_capture import ProxyConnectivityError
                raise ProxyConnectivityError("second warm timeout")
            self._page = MagicMock()
            self._exact_only = False
            self._allowed_api_path = None
            self._allowed_external_url = None
            self._nav_timeout_ms = 100

            def navigate(*_args, **_kwargs):
                for _ in range(delta if challenged else 1):
                    self._request()
                return SimpleNamespace(status=200, url=(
                    "https://www.sofascore.com/captcha.html?token=secret" if challenged
                    else "https://www.sofascore.com/"))

            self._page.goto.side_effect = navigate
            self._page.evaluate.return_value = "https://www.sofascore.com"
            self._navigate_exact_origin = lambda anchor: SofascoreCamoufoxCapture._navigate_exact_origin(self, anchor)
            SofascoreCamoufoxCapture.warm_exact_json(self, url)

    factory = _TransportFactory(client, _Capture([]))
    def transport_factory(engine, **kwargs):
        transport = factory(engine, **kwargs)
        def new_capture(**capture_kwargs):
            if captures:
                assert captures[-1].exit_calls == 1
            browser = Browser([
                _record(b'{"items":[{"id":1}]}', empty_status or (503 if scenario == "api_error" else 200)),
                _record(b'{"items":[{"id":2}]}'),
            ])
            captures.append(browser)
            return browser.configure(**capture_kwargs)
        transport._capture_factory = new_capture
        return transport

    def run():
        return capture_live_specs(runtime, [_spec(17371523), _spec(2)] if empty_status else [_spec(17371523)],
            canonical_url="https://www.sofascore.com/event/17371523",
            scope="ENG-Premier League:2526", entity="match_capture",
            transport_factory=transport_factory)

    if scenario == "exhausted":
        with pytest.raises(ProxyBudgetExceeded, match="sofascore_anchor_challenge"):
            run()
        assert not captures[0].fetch_paths
    elif failed:
        with pytest.raises(RuntimeError):
            run()
        assert runtime.manifest_store.get(_spec(17371523).key).status.value == "retryable_failure"
        assert "sofascore_anchor_challenge" in runtime.manifest_store.get(_spec(17371523).key).error_message
        if scenario != "api_error":
            assert all(not browser.fetch_paths for browser in captures)
    else:
        results, traffic = run()
        assert len(results) == (2 if empty_status else 1)
        if empty_status:
            assert results[0].manifest.status.value in {"legitimate_empty", "not_supported"}
        assert traffic["source_request_count"] == delta + (3 if empty_status else 2)
        assert traffic["browser_navigations"] == 2
        assert traffic["browser_sessions"] == 2
        assert traffic["endpoint_request_provider_bytes"] == {"event": [40, 50, 30] if empty_status else [40, 50]}
    assert len(captures) == (1 if scenario == "exhausted" else 2)
    assert all(browser.exit_calls == 1 for browser in captures)
    assert len(client.acquire_calls) == 1
    assert runtime.engine.budget.spent == (40 if scenario == "exhausted" else (120 if empty_status else 90))


def test_dynamic_season_rejected_optional_referee_is_retained_without_retry(tmp_path):
    from scrapers.sofascore.season_pipeline import build_referee_profile_spec

    runtime, _ = _runtime(tmp_path)
    profile = build_referee_profile_spec(
        referee_id=791840, expected_slugs=("sofia-prychyna",),
        source_tournament_id=17, source_season_id=76986,
        freshness_key="final", paid_proxy=True,
    )
    required = _spec(16412939)
    specs = (profile, required)
    client = _LeaseClient([0, 0, 80, 80, 180], final_total=180)
    capture = _Capture([
        _record(b'{"referee":{"id":789719,"slug":"sofiia-prychyna"}}'),
        _record(b'{"items":[{"id":16412939}]}'),
    ])
    factory = _TransportFactory(client, capture)

    def planner():
        # A rejected JSON exists locally even though the profile stays pending.
        missing = tuple(spec.key for spec in specs
                        if not runtime.raw_store.has_payload(spec.raw_target))
        return SimpleNamespace(specs=specs, missing_raw_keys=missing)

    results, plan, traffic = capture_live_dynamic_specs(
        runtime, planner, canonical_url="https://www.sofascore.com/tournament/17",
        scope="SS-17:2526", entity="season_capture", transport_factory=factory,
        optional_schema_endpoints=frozenset({"referee_profile"}),
    )
    assert len(results) == 2
    assert results[0].manifest.status.value == "schema_error"
    assert results[1].manifest.error_type == "DeferredMaterialization"
    assert plan.missing_raw_keys == ()
    assert factory.calls == capture.enter_calls == 1
    assert traffic["provider_total_bytes"] == 180
    assert runtime.raw_store.has_payload(profile.raw_target)


def test_dynamic_optional_referee_does_not_tolerate_manifest_write_failure(tmp_path, monkeypatch):
    from scrapers.sofascore.season_pipeline import build_referee_profile_spec

    runtime, _ = _runtime(tmp_path)
    profile = build_referee_profile_spec(
        referee_id=791840, expected_slugs=("sofia-prychyna",),
        source_tournament_id=17, source_season_id=76986,
        freshness_key="final", paid_proxy=True,
    )
    sink_write = runtime.engine.sink.write

    def fail_referee_storage(*args, **kwargs):
        for value in (*args, *kwargs.values()):
            key = getattr(value, "key", None)
            if key is None:
                key = getattr(getattr(value, "manifest", None), "key", None)
            if key == profile.key or value == profile.key:
                raise OSError("referee manifest storage unavailable")
        return sink_write(*args, **kwargs)

    monkeypatch.setattr(runtime.engine.sink, "write", fail_referee_storage)
    client = _LeaseClient([0, 0, 80], final_total=80)
    capture = _Capture([_record(b'{"referee":{"id":791840,"slug":"sofia-prychyna"}}')])

    def planner():
        missing = () if runtime.raw_store.has_payload(profile.raw_target) else (profile.key,)
        return SimpleNamespace(specs=(profile,), missing_raw_keys=missing)

    with pytest.raises(RuntimeError, match="OSError: referee manifest storage unavailable"):
        capture_live_dynamic_specs(
            runtime, planner, canonical_url="https://www.sofascore.com/tournament/17",
            scope="SS-17:2526", entity="season_capture",
            transport_factory=_TransportFactory(client, capture),
            optional_schema_endpoints=frozenset({"referee_profile"}),
        )
    assert runtime.manifest_store.get(profile.key).error_type == "OSError"


def test_players_dag_enters_the_production_transport_and_strangers_do_not(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag_players_sofascore_all_mens")
    runtime, _ = _runtime(tmp_path)
    runtime.engine.run_id = "scheduled__players-run::players"
    allocation = WorkloadAllocation(
        allocation_id="alloc-" + "6" * 32,
        task_id="capture",
        scope="player",
        workload_class="player_batch_50",
        batch_index=0,
        units=("1",),
        budget_bytes=10_000,
    )
    plan = _signed_plan(
        artifact_id="a" * 64,
        dag_id="dag_players_sofascore_all_mens",
        run_id=runtime.engine.run_id,
        player_universe_ids=("1",),
        allocations=(allocation,),
        control_token="c" * 32,
    )
    client = _LeaseClient([0, 0, 10], final_total=10)
    factory = _TransportFactory(client, _Capture([_record(b'{"items":[]}')]))

    results, traffic = capture_live_specs(
        runtime,
        [_spec(1)],
        canonical_url="https://www.sofascore.com/player/1",
        scope="SS-7:2627",
        entity="player_capture",
        workload_plan=plan,
        allocation_id=allocation.allocation_id,
        attempt_id="1",
        transport_factory=factory,
    )

    assert len(results) == 1
    assert traffic["paid_proxy_bytes"] == 10
    assert client.acquire_calls[0]["dag_id"] == "dag_players_sofascore_all_mens"

    # The production list stays closed to everything else: a stranger dag_id
    # is refused before any lease is acquired.
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag_players_sofascore_someone_else")
    stranger_client = _LeaseClient([0, 0, 10], final_total=10)
    stranger_runtime, _ = _runtime(tmp_path / "stranger")
    stranger_runtime.engine.run_id = "scheduled__players-run::players"
    with pytest.raises(ValueError):
        capture_live_specs(
            stranger_runtime,
            [_spec(2)],
            canonical_url="https://www.sofascore.com/player/1",
            scope="SS-7:2627",
            entity="player_capture",
            workload_plan=plan,
            allocation_id=allocation.allocation_id,
            attempt_id="1",
            transport_factory=_TransportFactory(
                stranger_client, _Capture([_record(b'{"items":[]}')])
            ),
        )
    assert stranger_client.acquire_calls == []


def test_terminal_player_endpoints_leave_the_resume_plan_and_never_reopen_a_transport(
    tmp_path,
):
    """#1374: resume buys only the endpoints still pending.

    A season-statistics answer that legitimately had no rows commits
    ``legitimate_empty`` and is terminal: the resume plan must skip it, and a
    later pass over it must replay the retained raw for free instead of
    opening a lease and a browser for an endpoint nobody needs anymore."""

    from scrapers.sofascore.pipeline import build_player_spec, endpoint_resume_plan

    runtime, _ = _runtime(tmp_path)
    profile = build_player_spec(
        source_tournament_id=7,
        source_season_id=96518,
        target_id=1,
        endpoint="player_profile",
        freshness_key="final",
        paid_proxy=True,
    )
    statistics = build_player_spec(
        source_tournament_id=7,
        source_season_id=96518,
        target_id=1,
        endpoint="player_season_statistics",
        freshness_key="final",
        paid_proxy=True,
    )
    runtime.raw_store.store_bytes(
        statistics.raw_target,
        b'{"statistics": {}}',
        request_url=statistics.url,
        http_status=200,
        response_headers={"content-type": "application/json"},
    )

    def forbidden(*args, **kwargs):
        raise AssertionError("a terminal endpoint reopened a paid transport")

    results, traffic = capture_live_specs(
        runtime,
        [statistics],
        canonical_url="https://www.sofascore.com/player/1",
        scope="SS-7:2627",
        entity="player_capture",
        transport_factory=forbidden,
    )

    assert len(results) == 1
    assert results[0].replay_hit is True
    assert results[0].manifest.status.value == "legitimate_empty"
    assert traffic["paid_proxy_bytes"] == 0
    assert traffic["source_request_count"] == 0

    # The terminal endpoint drops out of the resume plan; the profile that
    # was never captured stays in it.
    assert endpoint_resume_plan(
        runtime.manifest_store, [profile, statistics]
    ) == {"1": ("player_profile",)}


def test_prepare_provider_request_lease_loss_reconciles_tail_and_relaunches_cleanly(
    tmp_path, monkeypatch
):
    runtime, _ = _runtime(tmp_path)
    plan, allocation = _relaunch_plan(runtime)
    sleeps = []
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture._relaunch_sleep", sleeps.append
    )

    class _PrepareLeaseLostClient(_SyntheticTailClient):
        def __init__(self):
            super().__init__(amounts=(100,), tails=(30,))

        def begin_endpoint_with_stats(self, lease, endpoint, *, endpoint_path):
            if self.endpoint_counter >= 1:
                raise SofascoreLeaseRejected(
                    "proxy lease API rejected POST /v1/leases/lease-1/endpoints "
                    "(HTTP 409): endpoint boundary is concurrent",
                    status_code=409,
                    code="endpoint_concurrent",
                )
            return super().begin_endpoint_with_stats(
                lease, endpoint, endpoint_path=endpoint_path
            )

        def drain(self, lease):
            self.close_calls += 1
            raise SofascoreLeaseRejected(
                "lease already latched", status_code=409, code="lease_close_pending"
            )

        def close(self, lease, **kwargs):
            self.close_calls += 1
            raise SofascoreLeaseRejected(
                "counters settling", status_code=409, code="lease_close_pending"
            )

        def stats(self, lease):
            if self.close_calls and self.tail_owner is not None:
                # Real gateway behavior: total_bytes advances by the 30B tail
                # while endpoint_request_provider_bytes stays {"event": (100,)}
                # (unsealed until the 30s reaper grace).
                amount = self.tails.popleft()
                self.total += amount
                self.tail_owner = None
                self.closed = True
            return super().stats(lease)

    lost_client = _PrepareLeaseLostClient()
    fresh_client = _SyntheticTailClient(amounts=(150,), tails=(5,))
    factory = _LeaseSequenceFactory(
        _TransportFactory(lost_client, _Capture([_record(b'{"items":[{"id":1}]}')])),
        _TransportFactory(fresh_client, _Capture([_record(b'{"items":[{"id":2}]}')])),
    )

    results, traffic = _capture_batch(
        runtime, [_spec(1, "event"), _spec(2, "lineups")], plan, allocation, factory
    )

    assert len(results) == 2
    assert factory.attempt_ids == ["1", "1:relaunch1"]
    assert sleeps == [35]
    assert traffic["lease_relaunches"] == 1
    assert traffic["provider_total_bytes"] == traffic["paid_proxy_bytes"] == 285
    assert traffic["endpoint_provider_bytes"] == {"event": 130, "lineups": 155}


def test_prepare_provider_request_control_channel_blip_is_retried_and_counted(tmp_path):
    runtime, _ = _runtime(tmp_path)

    class _FlakyPrepareClient(_SyntheticTailClient):
        def __init__(self):
            super().__init__(amounts=(100,), tails=(0,))
            self.failed_once = False

        def begin_endpoint_with_stats(self, lease, endpoint, *, endpoint_path):
            if not self.failed_once:
                self.failed_once = True
                raise _channel_down()
            return super().begin_endpoint_with_stats(
                lease, endpoint, endpoint_path=endpoint_path
            )

    client = _FlakyPrepareClient()
    results, traffic = capture_live_specs(
        runtime,
        [_spec(1, "event")],
        canonical_url="https://www.sofascore.com/event/1",
        scope="match",
        entity="match_capture",
        transport_factory=_TransportFactory(client, _Capture([_record(b'{"items":[]}')])),
    )

    assert len(results) == 1
    assert traffic["control_channel_failures"] == 1
    assert traffic["provider_total_bytes"] == 100


def test_abort_prepared_request_closes_boundary_when_local_budget_reserve_fails(tmp_path):
    runtime, _ = _runtime(tmp_path)

    class _RefusingBudget(_Budget):
        def reserve(self, run_id, endpoint):
            raise ProxyBudgetExceeded("budget exhausted locally")

    runtime.engine.budget = _RefusingBudget()
    client = _SyntheticTailClient(amounts=(5,), tails=(5,))
    factory = _TransportFactory(client, _Capture([_record(b'{"items":[]}')]))

    with pytest.raises(ProxyBudgetExceeded, match="budget exhausted locally"):
        capture_live_specs(
            runtime,
            [_spec(1, "event")],
            canonical_url="https://www.sofascore.com/event/1",
            scope="match",
            entity="match_capture",
            transport_factory=factory,
        )

    assert factory.transport._prepared_boundary is None
    assert client.owner is None
    assert client.close_calls == 1


def test_transport_enter_failure_and_direct_close_release_client_session(tmp_path):
    runtime, _ = _runtime(tmp_path)

    class _SessionTrackingClient(_LeaseClient):
        def __init__(self, fail_acquire=False):
            super().__init__([0, 0], final_total=0)
            self.fail_acquire = fail_acquire
            self.session_closed = 0

        def acquire(self, **kwargs):
            if self.fail_acquire:
                raise RuntimeError("slot busy")
            return super().acquire(**kwargs)

        def close_session(self):
            self.session_closed += 1

    failing_client = _SessionTrackingClient(fail_acquire=True)
    failing_factory = _TransportFactory(failing_client, _Capture([]))
    failing_transport = failing_factory(
        runtime.engine,
        canonical_url="https://www.sofascore.com/event/1",
        scope="match",
        entity="match_capture",
    )
    with pytest.raises(RuntimeError, match="slot busy"):
        failing_transport.__enter__()
    assert failing_client.session_closed == 1

    ok_client = _SessionTrackingClient(fail_acquire=False)
    ok_factory = _TransportFactory(ok_client, _Capture([]))
    ok_transport = ok_factory(
        runtime.engine,
        canonical_url="https://www.sofascore.com/event/1",
        scope="match",
        entity="match_capture",
    )
    ok_transport.__enter__()
    ok_transport.close(completed=True)
    assert ok_client.session_closed == 1
