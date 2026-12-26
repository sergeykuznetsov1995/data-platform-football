"""Offline unit and end-to-end PyIceberg tests for SofaScore player heatmaps."""

from __future__ import annotations

import json
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from pyarrow import fs as pafs
from pyiceberg.catalog.sql import SqlCatalog

from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
from scrapers.sofascore.heatmap_worker import (
    HeatmapBudgetError,
    HeatmapCheckpoint,
    HeatmapCircuitOpenError,
    HeatmapRateLimiter,
    SAFARI_HEATMAP_HEADERS,
    SafariLeaseHeatmapTransport,
    replay_match_bundles_to_bronze,
    run_heatmap_collection,
    write_heatmap_rows_pyiceberg,
)
from scrapers.sofascore.heatmaps import (
    HEATMAP_BRONZE_TABLE,
    HEATMAP_COORDINATE_SYSTEM,
    HEATMAP_PARSER_VERSION,
    HeatmapCandidate,
    MatchHeatmapPlan,
    PlayerFetchOutcome,
    build_match_bundle_bytes,
    build_match_plans,
    match_bundle_target,
    parse_match_bundle_bytes,
    parse_match_bundle_to_bronze_rows,
    parse_player_heatmap_body,
)
from scrapers.sofascore.lease_client import DiscoveryLeaseTraffic, SofascoreProxyLease
from scrapers.sofascore.raw_store import RawPayloadStore
from scripts import run_sofascore_heatmaps as cli

pytestmark = pytest.mark.unit

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "sofascore"


def _sql_catalog_factory(tmp_path: Path):
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"

    def factory():
        return SqlCatalog(
            "sofascore_heatmap_test",
            **{
                "uri": f"sqlite:///{db_path}",
                "warehouse": warehouse.as_uri(),
            },
        )

    return factory


def _make_pywriter(tmp_path: Path) -> PyIcebergBronzeWriter:
    return PyIcebergBronzeWriter(
        catalog_factory=_sql_catalog_factory(tmp_path),
        max_commit_retries=3,
        retry_base_seconds=0.0,
        retry_cap_seconds=0.0,
        sleep=lambda _s: None,
    )


def test_parse_real_golden_fixtures_and_edge_cases():
    body1 = (FIXTURES / "heatmap_17371068_913654.json").read_bytes()
    parsed1 = parse_player_heatmap_body(body1)
    assert parsed1.point_count == 122
    assert parsed1.x_min == 3.0
    assert parsed1.x_max == 99.0
    assert parsed1.y_min == 0.0
    assert parsed1.y_max == 99.0
    assert json.loads(parsed1.points_json)[0] == {"x": 55, "y": 18}

    body2 = (FIXTURES / "heatmap_17371068_100578.json").read_bytes()
    parsed2 = parse_player_heatmap_body(body2)
    assert parsed2.point_count == 42
    assert parsed2.x_min is not None and parsed2.x_max is not None

    single = parse_player_heatmap_body((FIXTURES / "heatmap_single_point.json").read_bytes())
    assert single.point_count == 1
    assert single.x_min == single.x_max == single.x_mean == 12.0
    assert single.y_min == single.y_max == single.y_mean == 48.0

    empty = parse_player_heatmap_body((FIXTURES / "heatmap_empty.json").read_bytes())
    assert empty.point_count == 0
    assert empty.points_json == "[]"
    assert empty.x_min is None and empty.y_mean is None

    with pytest.raises(ValueError, match="challenge"):
        parse_player_heatmap_body(b'{"error":{"code":403,"reason":"challenge"}}')
    with pytest.raises(ValueError, match="finite"):
        parse_player_heatmap_body(b'{"heatmap":[{"x":NaN,"y":10}]}')
    with pytest.raises(ValueError, match="numeric"):
        parse_player_heatmap_body(b'{"heatmap":[{"x":true,"y":10}]}')


def test_build_match_plans_filters_and_orders():
    now_ts = 1_766_000_000
    cands = [
        # Too recent (< 18h old) -> skipped
        HeatmapCandidate("SS-17", "2627", "17", "76986", "2001", "11", match_start_ts=now_ts - 3600, touches=12),
        # Zero/None touches -> skipped when require_touches_gt_zero=True
        HeatmapCandidate("SS-17", "2627", "17", "76986", "2002", "21", match_start_ts=now_ts - 90_000, touches=0),
        HeatmapCandidate("SS-17", "2627", "17", "76986", "2002", "22", match_start_ts=now_ts - 90_000, touches=None),
        # Valid fresh match (deduped players, sorted numerically)
        HeatmapCandidate("SS-17", "2627", "17", "76986", "2002", "105", match_start_ts=now_ts - 90_000, touches=14),
        HeatmapCandidate("SS-17", "2627", "17", "76986", "2002", "105", match_start_ts=now_ts - 90_000, touches=14),
        HeatmapCandidate("SS-17", "2627", "17", "76986", "2002", "9", match_start_ts=now_ts - 90_000, touches=3),
        # Already done -> skipped
        HeatmapCandidate("SS-17", "2627", "17", "76986", "2003", "31", match_start_ts=now_ts - 95_000, touches=20),
        # Older season -> queued AFTER fresh season
        HeatmapCandidate("SS-8", "2425", "8", "61643", "1001", "44", match_start_ts=now_ts - 500_000, touches=55),
    ]
    plans = build_match_plans(
        cands,
        already_done_matches={"2003"},
        now_ts=now_ts,
        min_match_age_hours=18,
        require_touches_gt_zero=True,
    )
    assert [p.match_id for p in plans] == ["2002", "1001"]
    assert plans[0].player_ids == ("9", "105")
    assert plans[1].player_ids == ("44",)


def test_bundle_roundtrip_and_corruption_guards(tmp_path: Path):
    plan = MatchHeatmapPlan("SS-17", "2627", "17", "76986", "17371068", ("100578", "913654", "999999"))
    b1 = (FIXTURES / "heatmap_17371068_913654.json").read_bytes()
    b2 = (FIXTURES / "heatmap_17371068_100578.json").read_bytes()
    outcomes = [
        PlayerFetchOutcome("17371068", "913654", 200, b1, "2026-12-21T20:00:00Z", "/api/v1/event/17371068/player/913654/heatmap"),
        PlayerFetchOutcome("17371068", "100578", 200, b2, "2026-12-21T20:00:01Z", "/api/v1/event/17371068/player/100578/heatmap"),
        PlayerFetchOutcome("17371068", "999999", 404, None, "2026-12-21T20:00:02Z", "/api/v1/event/17371068/player/999999/heatmap"),
    ]

    # Partial outcome list must fail closed.
    with pytest.raises(ValueError, match="Incomplete"):
        build_match_bundle_bytes(plan, outcomes[:2])

    bundle = build_match_bundle_bytes(plan, outcomes)
    raw_store = RawPayloadStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    target = match_bundle_target(plan)
    record = raw_store.store_bytes(
        target,
        bundle,
        request_url="https://www.sofascore.com/api/v1/event/17371068/heatmap-bundle",
        http_status=200,
    )
    loaded_bytes, loaded_record = raw_store.load_bytes(target)
    assert loaded_record.blob_key == record.blob_key

    rows = parse_match_bundle_to_bronze_rows(
        loaded_bytes,
        raw_blob_key=loaded_record.blob_key,
        batch_id="batch-1",
        bundle_content_hash=loaded_record.content_hash,
    )
    assert [r["player_id"] for r in rows] == ["100578", "913654", "999999"]
    assert [r["status"] for r in rows] == ["ok", "ok", "not_found"]
    assert rows[0]["point_count"] == 42
    assert rows[1]["point_count"] == 122
    assert rows[2]["points_json"] is None
    assert rows[0]["coordinate_system"] == HEATMAP_COORDINATE_SYSTEM
    assert rows[0]["parser_version"] == HEATMAP_PARSER_VERSION

    # Tampered inner hash must be rejected.
    decoded = json.loads(bundle)
    decoded["players"][0]["raw_content_hash"] = "0" * 64
    with pytest.raises(ValueError, match="raw_content_hash mismatch"):
        parse_match_bundle_bytes(json.dumps(decoded).encode("utf-8"))


@dataclass
class _FakeResponse:
    status_code: int
    content: bytes


class _FakeSession:
    def __init__(self, handler):
        self.handler = handler
        self.trust_env = True
        self.calls: list[dict[str, Any]] = []
        self.closed = False

    def get(self, url: str, *, headers: dict[str, str], proxies: dict[str, str], timeout: float, allow_redirects: bool):
        assert self.trust_env is False
        assert allow_redirects is False
        assert headers == SAFARI_HEATMAP_HEADERS
        assert set(proxies) == {"http", "https"} and proxies["http"] == proxies["https"]
        self.calls.append({"url": url, "proxy": proxies["http"], "timeout": timeout})
        return self.handler(url)

    def close(self) -> None:
        self.closed = True


class _FakeLeaseProvider:
    def __init__(self, *, bytes_per_close: int = 700, ttl: int = 3600):
        self._lock = threading.Lock()
        self.acquired: list[SofascoreProxyLease] = []
        self.closed_ids: list[str] = []
        self.active_ids: set[str] = set()
        self.max_concurrent_leases = 0
        self.bytes_per_close = bytes_per_close
        self.ttl = ttl
        self.now = 1000.0
        self.session_closed = False

    def acquire(self, *, max_bytes: int, ttl_seconds: int, run_id: str, task_id: str) -> SofascoreProxyLease:
        with self._lock:
            idx = len(self.acquired) + 1
            lease = SofascoreProxyLease(
                lease_id=f"lease-{idx}",
                token=f"secret-token-{idx}-" + ("x" * 24),
                proxy_url="http://gateway-internal:8900",
                max_bytes=max_bytes,
                expires_at=self.now + min(ttl_seconds, self.ttl),
                source="sofascore_discovery",
            )
            self.acquired.append(lease)
            self.active_ids.add(lease.lease_id)
            self.max_concurrent_leases = max(self.max_concurrent_leases, len(self.active_ids))
            return lease

    def authenticated_proxy_url(self, lease: SofascoreProxyLease) -> str:
        return f"http://lease:{lease.token}@gateway-internal:8900"

    def close(self, lease: SofascoreProxyLease) -> DiscoveryLeaseTraffic:
        with self._lock:
            self.closed_ids.append(lease.lease_id)
            self.active_ids.discard(lease.lease_id)
            return DiscoveryLeaseTraffic(
                lease_id=lease.lease_id,
                up_bytes=200,
                down_bytes=self.bytes_per_close - 200,
                closed=True,
                budget_exceeded=False,
                source=lease.source,
                upstream_repins=0,
            )

    def close_session(self) -> None:
        self.session_closed = True


def test_safari_transport_rotation_budget_429_403_and_redaction():
    body_ok = (FIXTURES / "heatmap_single_point.json").read_bytes()
    provider = _FakeLeaseProvider(bytes_per_close=900)
    sessions: list[_FakeSession] = []
    responses = [
        _FakeResponse(200, body_ok),
        _FakeResponse(429, b'{"error":"slow down"}'),
        _FakeResponse(200, body_ok),
        _FakeResponse(404, b'{"error":{"code":404}}'),
    ]

    def _session_factory(impersonate: str, _timeout: float):
        assert impersonate == "safari184"
        sess = _FakeSession(lambda _url: responses.pop(0))
        sessions.append(sess)
        return sess

    limiter = HeatmapRateLimiter(180)
    with SafariLeaseHeatmapTransport(
        control_url="http://sofascore_gw_players:8899",
        control_token="c" * 32,
        budget_cap_bytes=5000,
        per_lease_max_bytes=1200,
        run_id="run-1",
        rate_limiter=limiter,
        lease_provider=provider,
        session_factory=_session_factory,
        sleeper=lambda _s: None,
        clock=lambda: provider.now,
    ) as tr:
        o1 = tr.fetch_player_heatmap("17371068", "10")
        assert o1.http_status == 200
        # 429 triggers step-down 180 -> 60 and lease rotation, then succeeds on lease-2.
        o2 = tr.fetch_player_heatmap("17371068", "11")
        assert o2.http_status == 200
        assert limiter.rate_per_minute == 60
        o3 = tr.fetch_player_heatmap("17371068", "12")
        assert o3.http_status == 404

    assert provider.closed_ids == ["lease-1", "lease-2"]
    assert provider.session_closed is True
    assert all(s.closed for s in sessions)
    assert tr.stats["http_429"] == 1
    assert tr.stats["ok_200"] == 2
    assert tr.stats["not_found_404"] == 1

    # 403 circuit breaker & secret redaction check.
    provider2 = _FakeLeaseProvider(bytes_per_close=500)
    with pytest.raises(HeatmapCircuitOpenError):
        with SafariLeaseHeatmapTransport(
            control_url="http://sofascore_gw_players:8899",
            control_token="t" * 32,
            budget_cap_bytes=10_000,
            run_id="run-2",
            max_consecutive_403=2,
            max_attempts=1,
            rate_limiter=HeatmapRateLimiter(180),
            lease_provider=provider2,
            session_factory=lambda _i, _t: _FakeSession(
                lambda _u: _FakeResponse(403, b'{"error":{"code":403,"reason":"challenge"}}')
            ),
            sleeper=lambda _s: None,
        ) as tr2:
            try:
                tr2.fetch_player_heatmap("17371068", "10")
            except Exception:
                pass
            tr2.fetch_player_heatmap("17371068", "11")
    assert len(provider2.closed_ids) == 2

    # Hard budget cap must stop before overspending.
    provider3 = _FakeLeaseProvider(bytes_per_close=600)
    with pytest.raises(HeatmapBudgetError):
        with SafariLeaseHeatmapTransport(
            control_url="http://sofascore_gw_players:8899",
            control_token="t" * 32,
            budget_cap_bytes=600,
            per_lease_max_bytes=500,
            run_id="run-3",
            rate_limiter=HeatmapRateLimiter(180),
            lease_provider=provider3,
            session_factory=lambda _i, _t: _FakeSession(lambda _u: _FakeResponse(200, b'{"heatmap":[{"x":1,"y":2}]}')),
            sleeper=lambda _s: None,
        ) as tr3:
            tr3.fetch_player_heatmap("17371068", "10")
            # Force rotation by advancing clock past TTL margin -> close bills 600 -> next acquire hits budget.
            provider3.now += 3550
            tr3.fetch_player_heatmap("17371068", "11")

    # Ensure lease secret never appears in redacted error strings OR tracebacks.
    import traceback as _tb

    provider4 = _FakeLeaseProvider(bytes_per_close=100)
    with SafariLeaseHeatmapTransport(
        control_url="http://sofascore_gw_players:8899",
        control_token="supersecretcontroltoken1234567890",
        budget_cap_bytes=5000,
        run_id="run-4",
        max_attempts=1,
        rate_limiter=HeatmapRateLimiter(180),
        lease_provider=provider4,
        session_factory=lambda _i, _t: _FakeSession(
            lambda _u: (_ for _ in ()).throw(RuntimeError("dial http://lease:secret-token-1-xxxxxxxxxxxxxxxxxxxxxxxx@gateway:8900 failed"))
        ),
        sleeper=lambda _s: None,
    ) as tr4:
        with pytest.raises(Exception) as exc_info:
            tr4.fetch_player_heatmap("17371068", "10")
        rendered_tb = "".join(_tb.format_exception(exc_info.type, exc_info.value, exc_info.tb))
        assert "secret-token-1" not in str(exc_info.value)
        assert "secret-token-1" not in rendered_tb

    # Malformed HTTP 200 HTML/JSON rotates lease and retries cleanly.
    provider5 = _FakeLeaseProvider(bytes_per_close=300)
    resps5 = [
        _FakeResponse(200, b"<html>interstitial</html>"),
        _FakeResponse(200, body_ok),
    ]
    with SafariLeaseHeatmapTransport(
        control_url="http://sofascore_gw_players:8899",
        control_token="t" * 32,
        budget_cap_bytes=5000,
        run_id="run-5",
        max_attempts=2,
        rate_limiter=HeatmapRateLimiter(180),
        lease_provider=provider5,
        session_factory=lambda _i, _t: _FakeSession(lambda _u: resps5.pop(0)),
        sleeper=lambda _s: None,
    ) as tr5:
        out5 = tr5.fetch_player_heatmap("17371068", "10")
        assert out5.http_status == 200
    assert provider5.closed_ids == ["lease-1", "lease-2"]


def test_rate_limiter_step_down():
    lim = HeatmapRateLimiter(600)
    assert lim.on_rate_limited() == 180
    assert lim.on_rate_limited() == 60
    assert lim.on_rate_limited() == 20
    assert lim.on_rate_limited() == 20
    lim2 = HeatmapRateLimiter(180)
    assert lim2.on_rate_limited() == 60
    assert lim2.on_rate_limited() == 20
    with pytest.raises(ValueError):
        HeatmapRateLimiter(601)


def test_end_to_end_pyiceberg_write_idempotency_and_zero_network_replay(tmp_path: Path):
    pywriter = _make_pywriter(tmp_path)
    raw_store = RawPayloadStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    plans = [
        MatchHeatmapPlan("SS-17", "2627", "17", "76986", "17371068", ("100578", "913654")),
        MatchHeatmapPlan("SS-8", "2526", "8", "61643", "16000001", ("555",)),
    ]
    b1 = (FIXTURES / "heatmap_17371068_913654.json").read_bytes()
    b2 = (FIXTURES / "heatmap_17371068_100578.json").read_bytes()

    fixtures_map = {
        ("17371068", "913654"): (200, b1),
        ("17371068", "100578"): (200, b2),
        ("16000001", "555"): (404, None),
    }

    class _MockTransport:
        def __init__(self, idx: int) -> None:
            self.idx = idx
            self.stats = {"requests": 0, "ok_200": 0, "not_found_404": 0, "http_429": 0, "http_403": 0, "provider_bytes": 0}
            self.closed = False

        def fetch_player_heatmap(self, match_id: str, player_id: str) -> PlayerFetchOutcome:
            st, body = fixtures_map[(match_id, player_id)]
            self.stats["requests"] += 1
            if st == 200:
                self.stats["ok_200"] += 1
                self.stats["provider_bytes"] += len(body)
            else:
                self.stats["not_found_404"] += 1
            return PlayerFetchOutcome(
                match_id=match_id,
                player_id=player_id,
                http_status=st,
                raw_body=body,
                fetched_at="2026-12-21T20:10:00Z",
                request_path=f"/api/v1/event/{match_id}/player/{player_id}/heatmap",
            )

        def close(self) -> None:
            self.closed = True

    ckpt_path = tmp_path / "checkpoint.json"
    summary = run_heatmap_collection(
        plans,
        raw_store=raw_store,
        transport_factory=lambda idx: _MockTransport(idx),
        pyiceberg_writer=pywriter,
        checkpoint_path=ckpt_path,
        workers=2,
        flush_matches=1,
        batch_id="batch-e2e-1",
    )
    assert summary.matches_completed == 2
    assert summary.matches_failed == 0
    assert summary.rows_written == 3
    assert summary.ok_200 == 2 and summary.not_found_404 == 1

    table_arrow = pywriter.scan_table("bronze", HEATMAP_BRONZE_TABLE)
    assert table_arrow.num_rows == 3

    # Second replay from raw store with different batch_id must be idempotent (0 new snapshots / skipped).
    replay_sum = replay_match_bundles_to_bronze(
        plans,
        raw_store=raw_store,
        pyiceberg_writer=pywriter,
        batch_id="batch-replay-2",
    )
    assert replay_sum.source_request_count == 0
    assert replay_sum.matches_completed == 2
    assert replay_sum.rows_written == 0
    assert pywriter.scan_table("bronze", HEATMAP_BRONZE_TABLE).num_rows == 3

    # Resume using checkpoint skips already completed matches (0 requests).
    summary_resume = run_heatmap_collection(
        plans,
        raw_store=raw_store,
        transport_factory=lambda idx: _MockTransport(idx),
        pyiceberg_writer=pywriter,
        checkpoint_path=ckpt_path,
        workers=2,
    )
    assert summary_resume.matches_skipped_done == 2
    assert summary_resume.requests == 0

    # Non-canonical league rejected before Bronze write.
    with pytest.raises(ValueError, match="SS-"):
        write_heatmap_rows_pyiceberg(
            [{"league": "ENG-Premier League", "season": "2627", "match_id": "1", "player_id": "2"}],
            pywriter=pywriter,
            batch_id="bad-league",
        )


def test_checkpoint_resume_after_partial_failure(tmp_path: Path):
    raw_store = RawPayloadStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    pywriter = _make_pywriter(tmp_path)
    plans = [
        MatchHeatmapPlan("SS-17", "2627", "17", "76986", "1001", ("10",)),
        MatchHeatmapPlan("SS-17", "2627", "17", "76986", "1002", ("20",)),
    ]
    b1 = (FIXTURES / "heatmap_single_point.json").read_bytes()
    fail_1002 = {"flag": True}

    class _PartialTransport:
        def __init__(self, _idx: int) -> None:
            self.stats = {"requests": 0, "ok_200": 0, "not_found_404": 0, "http_429": 0, "http_403": 0, "provider_bytes": 0}

        def fetch_player_heatmap(self, match_id: str, player_id: str) -> PlayerFetchOutcome:
            self.stats["requests"] += 1
            if match_id == "1002" and fail_1002["flag"]:
                raise RuntimeError("transient error")
            self.stats["ok_200"] += 1
            return PlayerFetchOutcome(
                match_id=match_id,
                player_id=player_id,
                http_status=200,
                raw_body=b1,
                fetched_at="2026-12-21T20:15:00Z",
                request_path=f"/api/v1/event/{match_id}/player/{player_id}/heatmap",
            )

        def close(self) -> None:
            pass

    ckpt = tmp_path / "ckpt.json"
    res1 = run_heatmap_collection(
        plans,
        raw_store=raw_store,
        transport_factory=_PartialTransport,
        pyiceberg_writer=pywriter,
        checkpoint_path=ckpt,
        workers=1,
        flush_matches=1,
    )
    assert res1.matches_completed == 1
    assert res1.matches_failed == 1

    fail_1002["flag"] = False
    res2 = run_heatmap_collection(
        plans,
        raw_store=raw_store,
        transport_factory=_PartialTransport,
        pyiceberg_writer=pywriter,
        checkpoint_path=ckpt,
        workers=1,
        flush_matches=1,
    )
    assert res2.matches_skipped_done == 1
    assert res2.matches_completed == 1
    assert res2.matches_failed == 0
    assert pywriter.scan_table("bronze", HEATMAP_BRONZE_TABLE).num_rows == 2


def test_cli_dry_run_and_replay_smoke(tmp_path: Path):
    plan_path = tmp_path / "plan.json"
    plan = MatchHeatmapPlan("SS-17", "2627", "17", "76986", "17371068", ("913654",))
    cli.save_plan_file(plan_path, [plan], scope="fresh")

    # Dry run requires no network/raw-store/control-url
    out_dry = tmp_path / "dry.json"
    rc = cli.run_cli(["--mode", "collect", "--plan-file", str(plan_path), "--dry-run", "--out", str(out_dry)])
    assert rc == 0
    dry_summary = json.loads(out_dry.read_text(encoding="utf-8"))
    assert dry_summary["dry_run"] is True
    assert dry_summary["matches_pending"] == 1
    assert dry_summary["source_request_count"] == 0

    # Prepare raw bundle and run CLI --mode replay
    raw_dir = tmp_path / "raw"
    raw_store = RawPayloadStore(pafs.LocalFileSystem(), str(raw_dir))
    b1 = (FIXTURES / "heatmap_17371068_913654.json").read_bytes()
    bundle = build_match_bundle_bytes(
        plan,
        [
            PlayerFetchOutcome(
                "17371068",
                "913654",
                200,
                b1,
                "2026-12-21T20:20:00Z",
                "/api/v1/event/17371068/player/913654/heatmap",
            )
        ],
    )
    raw_store.store_bytes(
        match_bundle_target(plan),
        bundle,
        request_url="https://www.sofascore.com/api/v1/event/17371068/heatmap-bundle",
        http_status=200,
    )
    pywriter = _make_pywriter(tmp_path)
    out_rep = tmp_path / "replay.json"
    rc_rep = cli.run_cli(
        [
            "--mode",
            "replay",
            "--plan-file",
            str(plan_path),
            "--raw-store-uri",
            raw_dir.as_uri(),
            "--out",
            str(out_rep),
        ],
        pywriter_factory=lambda: pywriter,
    )
    assert rc_rep == 0
    rep_summary = json.loads(out_rep.read_text(encoding="utf-8"))
    assert rep_summary["source_request_count"] == 0
    assert rep_summary["rows_written"] == 1

    # Scope SQL sanity + type-safe flag cast
    sql = cli.plan_sql_for_scope("fresh", exclude_existing_bronze=True)
    assert "sofascore_player_heatmaps" in sql
    assert "2627" in sql
    assert "tournament_unique_tournament_id" in sql
    assert "LOWER(CAST(s.has_event_player_heat_map AS varchar))" in sql
    assert "COALESCE(s.has_event_player_heat_map, FALSE)" not in sql
    top20_sql = cli.plan_sql_for_scope("top20")
    assert "s.league IN" in top20_sql
    assert "'SS-17'" in top20_sql
    assert "s.tournament_id" not in top20_sql

    # CLI & candidate validation edge cases (bool / NaN / negative)
    with pytest.raises(ValueError, match="budget-cap-mb"):
        cli.run_cli(["--mode", "collect", "--plan-file", str(plan_path), "--budget-cap-mb", "nan", "--dry-run"])
    with pytest.raises(ValueError, match="max-matches"):
        cli.run_cli(["--mode", "collect", "--plan-file", str(plan_path), "--max-matches", "-1", "--dry-run"])
    with pytest.raises(ValueError, match="bool"):
        HeatmapCandidate.from_mapping({
            "league": "SS-17", "season": "2627", "source_tournament_id": "17",
            "source_season_id": "76986", "match_id": "1", "player_id": "2",
            "match_start_ts": True,
        })
    with pytest.raises(ValueError, match="finite"):
        build_match_plans([], min_match_age_hours=float("nan"))


def test_final_lease_bytes_billed_and_worker_crash_captured(tmp_path: Path):
    raw_store = RawPayloadStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    plan = MatchHeatmapPlan("SS-17", "2627", "17", "76986", "17371068", ("913654",))
    b1 = (FIXTURES / "heatmap_17371068_913654.json").read_bytes()
    provider = _FakeLeaseProvider(bytes_per_close=777)

    summary = run_heatmap_collection(
        [plan],
        raw_store=raw_store,
        transport_factory=lambda _idx: SafariLeaseHeatmapTransport(
            control_url="http://sofascore_gw_players:8899",
            control_token="t" * 32,
            budget_cap_bytes=10_000,
            run_id="run-bill",
            rate_limiter=HeatmapRateLimiter(180),
            lease_provider=provider,
            session_factory=lambda _i, _t: _FakeSession(lambda _u: _FakeResponse(200, b1)),
            sleeper=lambda _s: None,
        ),
        workers=1,
        flush_matches=5,
    )
    assert summary.matches_completed == 1
    assert summary.provider_bytes == 777

    # Unhandled exception in transport_factory must set halted_reason.
    summary_crash = run_heatmap_collection(
        [plan],
        raw_store=raw_store,
        transport_factory=lambda _idx: (_ for _ in ()).throw(RuntimeError("boom")),
        workers=1,
    )
    assert summary_crash.halted_reason is not None and "WorkerError" in summary_crash.halted_reason


def test_bronze_commit_failure_preserves_raw_and_recovers_via_replay(tmp_path: Path):
    raw_store = RawPayloadStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    plan = MatchHeatmapPlan("SS-17", "2627", "17", "76986", "17371068", ("913654",))
    b1 = (FIXTURES / "heatmap_17371068_913654.json").read_bytes()

    class _OkTransport:
        def __init__(self, _idx: int) -> None:
            self.stats = {"requests": 0, "ok_200": 0, "not_found_404": 0, "http_429": 0, "http_403": 0, "provider_bytes": 0}

        def fetch_player_heatmap(self, match_id: str, player_id: str) -> PlayerFetchOutcome:
            self.stats["requests"] += 1
            self.stats["ok_200"] += 1
            return PlayerFetchOutcome(
                match_id=match_id,
                player_id=player_id,
                http_status=200,
                raw_body=b1,
                fetched_at="2026-12-21T20:25:00Z",
                request_path=f"/api/v1/event/{match_id}/player/{player_id}/heatmap",
            )

        def close(self) -> None:
            pass

    class _FailingPyWriter:
        def ensure_table(self, *args, **kwargs):
            raise RuntimeError("lakekeeper unavailable")

    ckpt = tmp_path / "ckpt.json"
    summary = run_heatmap_collection(
        [plan],
        raw_store=raw_store,
        transport_factory=_OkTransport,
        pyiceberg_writer=_FailingPyWriter(),  # type: ignore[arg-type]
        checkpoint_path=ckpt,
        workers=1,
        flush_matches=1,
    )
    assert summary.matches_completed == 0
    assert summary.matches_failed == 1
    assert summary.halted_reason is not None and "BronzeWriteError" in summary.halted_reason
    assert HeatmapCheckpoint.load(ckpt).completed_matches == set()
    # Raw bundle is preserved and replays into Bronze with zero network requests.
    assert raw_store.has_payload(match_bundle_target(plan))
    real_pywriter = _make_pywriter(tmp_path)
    rep = replay_match_bundles_to_bronze([plan], raw_store=raw_store, pyiceberg_writer=real_pywriter)
    assert rep.source_request_count == 0
    assert rep.rows_written == 1


def test_shared_lease_concurrency_rotation_and_graceful_stops(tmp_path: Path):
    pywriter = _make_pywriter(tmp_path)
    raw_store = RawPayloadStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    b1 = (FIXTURES / "heatmap_single_point.json").read_bytes()
    plans = [
        MatchHeatmapPlan("SS-17", "2627", "17", "76986", str(1000 + i), ("10", "20"))
        for i in range(6)
    ]

    provider = _FakeLeaseProvider(bytes_per_close=1234)
    in_flight_lock = threading.Lock()
    concurrent_requests = {"cur": 0, "max": 0}
    sessions_created: list[_FakeSession] = []
    injected_500 = {"done": False}

    def _session_factory(_imp: str, _to: float):
        def _handler(_url: str):
            with in_flight_lock:
                concurrent_requests["cur"] += 1
                concurrent_requests["max"] = max(concurrent_requests["max"], concurrent_requests["cur"])
                should_500 = not injected_500["done"]
                if should_500:
                    injected_500["done"] = True
            try:
                time.sleep(0.15)
                if should_500:
                    return _FakeResponse(500, b"transient")
                return _FakeResponse(200, b1)
            finally:
                with in_flight_lock:
                    concurrent_requests["cur"] -= 1

        sess = _FakeSession(_handler)
        sessions_created.append(sess)
        return sess

    shared = SafariLeaseHeatmapTransport(
        control_url="http://sofascore_gw_players:8899",
        control_token="t" * 32,
        budget_cap_bytes=100_000,
        per_lease_max_bytes=50_000,
        run_id="run-shared",
        rate_limiter=HeatmapRateLimiter(600),
        lease_provider=provider,
        session_factory=_session_factory,
        sleeper=lambda _s: None,
        clock=lambda: provider.now,
    )
    summary = run_heatmap_collection(
        plans,
        raw_store=raw_store,
        shared_transport=shared,
        pyiceberg_writer=pywriter,
        workers=3,
        flush_matches=3,
        batch_id="batch-shared",
    )
    assert summary.matches_completed == 6
    assert summary.matches_failed == 0
    assert summary.halted_reason is None
    assert summary.stopped_reason is None
    assert summary.rows_written == 12
    assert summary.requests == 13
    assert summary.ok_200 == 12
    # Multiple worker threads ran HTTP requests in parallel while holding <= 1 active lease.
    assert concurrent_requests["max"] >= 2
    assert provider.max_concurrent_leases == 1
    assert len(provider.closed_ids) == 2
    assert len(provider.active_ids) == 0
    assert provider.session_closed is True
    assert summary.provider_bytes == 2 * 1234
    assert all(s.closed for s in sessions_created)

    # Graceful stop on max_runtime_seconds leaves 0 failed matches and stops before claiming match 2.
    raw_store_time = RawPayloadStore(pafs.LocalFileSystem(), str(tmp_path / "raw_time"))
    provider_time = _FakeLeaseProvider(bytes_per_close=500)
    clock_state = {"t": 0.0}

    def _monotonic():
        return clock_state["t"]

    class _ClockAdvancingSession(_FakeSession):
        def get(self, *args, **kwargs):
            clock_state["t"] += 5.0
            return super().get(*args, **kwargs)

    tr_time = SafariLeaseHeatmapTransport(
        control_url="http://sofascore_gw_players:8899",
        control_token="t" * 32,
        budget_cap_bytes=50_000,
        run_id="run-time",
        rate_limiter=HeatmapRateLimiter(600),
        lease_provider=provider_time,
        session_factory=lambda _i, _t: _ClockAdvancingSession(lambda _u: _FakeResponse(200, b1)),
        sleeper=lambda _s: None,
        clock=lambda: provider_time.now,
    )
    res_time = run_heatmap_collection(
        plans[:3],
        raw_store=raw_store_time,
        shared_transport=tr_time,
        workers=1,
        max_runtime_seconds=9.0,
        monotonic_clock=_monotonic,
    )
    assert res_time.matches_completed == 1
    assert res_time.matches_failed == 0
    assert res_time.halted_reason is None
    assert res_time.stopped_reason == "max_runtime_reached"

    # Graceful stop on budget pre-check stops cleanly before overspending.
    raw_store_budget = RawPayloadStore(pafs.LocalFileSystem(), str(tmp_path / "raw_budget"))
    provider_budget = _FakeLeaseProvider(bytes_per_close=3000)
    tr_budget = SafariLeaseHeatmapTransport(
        control_url="http://sofascore_gw_players:8899",
        control_token="t" * 32,
        budget_cap_bytes=3500,
        per_lease_max_bytes=3500,
        run_id="run-budget",
        rate_limiter=HeatmapRateLimiter(600),
        lease_provider=provider_budget,
        session_factory=lambda _i, _t: _FakeSession(lambda _u: _FakeResponse(200, b1)),
        sleeper=lambda _s: None,
        clock=lambda: provider_budget.now,
    )
    res_budget = run_heatmap_collection(
        plans[:3],
        raw_store=raw_store_budget,
        shared_transport=tr_budget,
        workers=1,
    )
    assert 1 <= res_budget.matches_completed < 3
    assert res_budget.matches_failed == 0
    assert res_budget.halted_reason is None
    assert res_budget.stopped_reason == "budget_cap_reached"

    # Multi-worker (workers=3) in-flight budget reservation must prevent sibling workers from overspending.
    raw_store_mw = RawPayloadStore(pafs.LocalFileSystem(), str(tmp_path / "raw_mw_budget"))
    provider_mw = _FakeLeaseProvider(bytes_per_close=1200)
    tr_mw = SafariLeaseHeatmapTransport(
        control_url="http://sofascore_gw_players:8899",
        control_token="t" * 32,
        budget_cap_bytes=4500,
        per_lease_max_bytes=4500,
        run_id="run-mw-budget",
        rate_limiter=HeatmapRateLimiter(600),
        lease_provider=provider_mw,
        session_factory=lambda _i, _t: _FakeSession(
            lambda _u: (time.sleep(0.05), _FakeResponse(200, b1))[1]
        ),
        sleeper=lambda _s: None,
        clock=lambda: provider_mw.now,
    )
    res_mw = run_heatmap_collection(
        plans,
        raw_store=raw_store_mw,
        shared_transport=tr_mw,
        workers=3,
    )
    assert res_mw.matches_failed == 0
    assert res_mw.halted_reason is None
    assert res_mw.stopped_reason == "budget_cap_reached"
    assert 1 <= res_mw.matches_completed <= 3

    # Concurrent rotation during _session_for_generation must NOT return a closed session; closing raises.
    provider_rot = _FakeLeaseProvider(bytes_per_close=100)
    rot_sessions: list[_FakeSession] = []

    def _rot_factory(_imp: str, _to: float):
        s = _FakeSession(lambda _u: _FakeResponse(200, b1))
        rot_sessions.append(s)
        return s

    tr_rot = SafariLeaseHeatmapTransport(
        control_url="http://sofascore_gw_players:8899",
        control_token="t" * 32,
        budget_cap_bytes=10_000,
        run_id="run-rot-gen",
        lease_provider=provider_rot,
        session_factory=_rot_factory,
        sleeper=lambda _s: None,
        clock=lambda: provider_rot.now,
    )
    with tr_rot._lock:
        tr_rot._acquire_locked()
        tr_rot._lease_generation = 2  # simulate concurrent rotation ahead of gen=1
    sess_rot = tr_rot._session_for_generation(1)
    assert sess_rot.closed is False
    tr_rot.close()
    assert sess_rot.closed is True
    with tr_rot._lock:
        tr_rot._closing = True
    with pytest.raises(Exception, match="closed"):
        tr_rot._session_for_generation(3)


def test_cli_lease_mode_and_max_runtime_validation(tmp_path: Path):
    plan_path = tmp_path / "plan.json"
    plan = MatchHeatmapPlan("SS-17", "2627", "17", "76986", "17371068", ("913654",))
    cli.save_plan_file(plan_path, [plan], scope="fresh")

    out_dry = tmp_path / "dry_shared.json"
    rc = cli.run_cli(
        [
            "--mode",
            "collect",
            "--plan-file",
            str(plan_path),
            "--lease-mode",
            "per-worker",
            "--max-runtime-seconds",
            "120",
            "--dry-run",
            "--out",
            str(out_dry),
        ]
    )
    assert rc == 0
    assert json.loads(out_dry.read_text(encoding="utf-8"))["lease_mode"] == "per-worker"

    with pytest.raises(ValueError, match="max-runtime-seconds"):
        cli.run_cli(
            [
                "--mode",
                "collect",
                "--plan-file",
                str(plan_path),
                "--max-runtime-seconds",
                "0",
                "--dry-run",
            ]
        )


def test_shared_403_counts_per_lease_generation_not_concurrent_threads(tmp_path: Path):
    pywriter = _make_pywriter(tmp_path)
    raw_store = RawPayloadStore(pafs.LocalFileSystem(), str(tmp_path / "raw_403"))
    b1 = (FIXTURES / "heatmap_single_point.json").read_bytes()
    plans = [
        MatchHeatmapPlan("SS-17", "2627", "17", "76986", str(2000 + i), ("10", "20"))
        for i in range(3)
    ]

    # Barrier synchronizes all 3 worker threads inside lease-1 so all 3 receive HTTP 403 simultaneously.
    provider = _FakeLeaseProvider(bytes_per_close=500)
    barrier = threading.Barrier(3, timeout=5.0)
    lock = threading.Lock()
    lease1_calls = {"n": 0}

    def _session_factory(_imp: str, _to: float):
        def _handler(_url: str):
            with lock:
                cur_lease = provider.acquired[-1].lease_id
                if cur_lease == "lease-1":
                    lease1_calls["n"] += 1
            if cur_lease == "lease-1":
                try:
                    barrier.wait()
                except threading.BrokenBarrierError:
                    pass
                return _FakeResponse(403, b'{"error":{"code":403}}')
            return _FakeResponse(200, b1)

        return _FakeSession(_handler)

    shared = SafariLeaseHeatmapTransport(
        control_url="http://sofascore_gw_players:8899",
        control_token="t" * 32,
        budget_cap_bytes=50_000,
        per_lease_max_bytes=25_000,
        max_consecutive_403=3,
        max_attempts=3,
        run_id="run-403-gen",
        rate_limiter=HeatmapRateLimiter(600),
        lease_provider=provider,
        session_factory=_session_factory,
        sleeper=lambda _s: None,
        clock=lambda: provider.now,
    )
    summary = run_heatmap_collection(
        plans,
        raw_store=raw_store,
        shared_transport=shared,
        pyiceberg_writer=pywriter,
        workers=3,
    )
    assert summary.matches_completed == 3
    assert summary.matches_failed == 0
    assert summary.halted_reason is None
    assert summary.http_403 == 3
    assert summary.ok_200 == 6
    assert len(provider.closed_ids) == 2

    # 3 distinct consecutive lease generations with 403 MUST still trip the circuit breaker.
    provider_trip = _FakeLeaseProvider(bytes_per_close=200)
    tr_trip = SafariLeaseHeatmapTransport(
        control_url="http://sofascore_gw_players:8899",
        control_token="t" * 32,
        budget_cap_bytes=50_000,
        max_consecutive_403=3,
        max_attempts=3,
        run_id="run-403-trip",
        rate_limiter=HeatmapRateLimiter(600),
        lease_provider=provider_trip,
        session_factory=lambda _i, _t: _FakeSession(
            lambda _u: _FakeResponse(200, b'{"error":{"code":403,"reason":"challenge"}}')
        ),
        sleeper=lambda _s: None,
        clock=lambda: provider_trip.now,
    )
    with pytest.raises(HeatmapCircuitOpenError):
        tr_trip.fetch_player_heatmap("2000", "10")
    assert len(provider_trip.closed_ids) == 3


def test_heatmap_collection_and_replay_use_dedicated_heatmaps_writer_lock(tmp_path: Path, monkeypatch):
    from contextlib import contextmanager
    import scrapers.sofascore.heatmap_worker as heatmap_worker

    assert not hasattr(heatmap_worker, "bronze_writer_lock")
    calls: list[str] = []

    @contextmanager
    def _spy_heatmaps_lock(*_args, **_kwargs):
        calls.append("heatmaps_writer_lock")
        yield True

    monkeypatch.setattr(heatmap_worker, "heatmaps_writer_lock", _spy_heatmaps_lock)

    raw_store = RawPayloadStore(pafs.LocalFileSystem(), str(tmp_path / "raw_lock"))
    pywriter = _make_pywriter(tmp_path)
    plans = [MatchHeatmapPlan("SS-17", "2627", "17", "76986", "3001", ("10",))]
    b1 = (FIXTURES / "heatmap_single_point.json").read_bytes()

    class _SingleTransport:
        def __init__(self, _idx: int) -> None:
            self.stats = {"requests": 0, "ok_200": 0, "not_found_404": 0, "http_429": 0, "http_403": 0, "provider_bytes": 0}

        def fetch_player_heatmap(self, match_id: str, player_id: str) -> PlayerFetchOutcome:
            self.stats["requests"] += 1
            self.stats["ok_200"] += 1
            return PlayerFetchOutcome(
                match_id=match_id,
                player_id=player_id,
                http_status=200,
                raw_body=b1,
                fetched_at="2026-12-24T06:00:00Z",
                request_path=f"/api/v1/event/{match_id}/player/{player_id}/heatmap",
            )

        def close(self) -> None:
            pass

    collect_summary = run_heatmap_collection(
        plans,
        raw_store=raw_store,
        transport_factory=_SingleTransport,
        pyiceberg_writer=pywriter,
        workers=1,
        flush_matches=1,
        use_bronze_writer_lock=True,
    )
    assert collect_summary.matches_completed == 1
    assert calls == ["heatmaps_writer_lock"]

    replay_summary = replay_match_bundles_to_bronze(
        plans,
        raw_store=raw_store,
        pyiceberg_writer=pywriter,
        flush_matches=1,
        use_bronze_writer_lock=True,
    )
    assert replay_summary.matches_completed == 1
    assert calls == ["heatmaps_writer_lock", "heatmaps_writer_lock"]


def test_bounded_all_scope_sql_and_cli_forwarding(tmp_path: Path):
    sql = cli.plan_sql_for_scope(
        "all",
        exclude_existing_bronze=True,
        max_matches=2000,
        max_match_start_ts=1798000000,
    )
    assert "stats_matches AS (" in sql
    assert "top_matches AS (" in sql
    assert "LIMIT 2000" in sql
    assert "CASE WHEN s.season IN ('2026', '2627') THEN 0 ELSE 1 END" in sql
    assert "s.match_start_ts <= 1798000000" in sql
    assert "done_matches" in sql
    assert "AND s.season IN" not in sql

    with pytest.raises(ValueError, match="max_matches"):
        cli.plan_sql_for_scope("all", max_matches=True)
    with pytest.raises(ValueError, match="max_matches"):
        cli.plan_sql_for_scope("all", max_matches=-1)
    with pytest.raises(ValueError, match="max_match_start_ts"):
        cli.plan_sql_for_scope("all", max_match_start_ts=True)

    captured_sqls: list[str] = []

    class _FakeManager:
        def table_exists(self, schema: str, table: str) -> bool:
            assert (schema, table) == ("bronze", "sofascore_player_heatmaps")
            return True

        def execute_query(self, query: str):
            captured_sqls.append(query)
            return [
                ("SS-17", "2526", "17", "76986", "17371068", "913654", 1700000000, 35.0, 90.0),
            ]

    plan_file = tmp_path / "plan_all.json"
    out_file = tmp_path / "plan_summary.json"
    rc = cli.run_cli(
        [
            "--mode",
            "plan",
            "--scope",
            "all",
            "--max-matches",
            "2000",
            "--plan-file",
            str(plan_file),
            "--out",
            str(out_file),
        ],
        trino_manager_factory=_FakeManager,
    )
    assert rc == 0
    assert len(captured_sqls) == 1
    assert "LIMIT 2000" in captured_sqls[0]
    assert "stats_matches AS (" in captured_sqls[0]
    assert "s.match_start_ts <=" in captured_sqls[0]
    summary = json.loads(out_file.read_text(encoding="utf-8"))
    assert summary["scope"] == "all"
    assert summary["matches_planned"] == 1
    loaded = cli.load_plan_file(plan_file)
    assert len(loaded) == 1 and loaded[0].match_id == "17371068"
