"""CLI of the refresh lane's season-page sweep (lane F, issue #1218)."""

from __future__ import annotations

import json
from contextlib import contextmanager

import pytest

from dags.scripts import run_sofascore_schedule_refresh as refresh
from dags.utils.sofascore_dq import SofaScoreDQViolation
from scrapers.sofascore.discovery import (
    DiscoveryError,
    DiscoveryHTTPError,
    DiscoverySchemaError,
)
from scrapers.sofascore.lease_client import SofascoreLeaseRejected
from scrapers.sofascore.schedule_refresh import (
    DailyEventsSchemaError,
    ScheduleSweepError,
)


SNAPSHOT = {
    "campaign_id": "c",
    "snapshot_id": "s" * 64,
    "tournaments": [
        {
            "capture_key": "SS-7",
            "unique_tournament_id": 7,
            "metadata_status": "ready",
            "seasons": [
                {"source_season_id": 96518, "start_year": 2026,
                 "canonical_season": "2627", "metadata_status": "pending"},
                {"source_season_id": 76953, "start_year": 2025,
                 "canonical_season": "2526", "metadata_status": "ready"},
            ],
        },
        {
            "capture_key": "SS-23",
            "unique_tournament_id": 23,
            "metadata_status": "ready",
            "seasons": [
                {"source_season_id": 88001, "start_year": 2026,
                 "canonical_season": "2627", "metadata_status": "pending"},
                # The season before it: what makes a rollover PROVABLE by year.
                {"source_season_id": 70001, "start_year": 2025,
                 "canonical_season": "2526", "metadata_status": "ready"},
            ],
        },
        {
            "capture_key": "SS-799",
            "unique_tournament_id": 799,
            "metadata_status": "pending",
            "seasons": [
                {"source_season_id": 76139, "start_year": 2025,
                 "canonical_season": "2526", "metadata_status": "pending"},
            ],
        },
    ],
}


def _target(tournament_id, season_id, league, canonical):
    return refresh.SeasonTarget(
        tournament_id=tournament_id, season_id=season_id,
        league=league, canonical_season=canonical,
    )


def test_missing_fixture_can_wait_seven_stale_sweeps_before_discovery():
    """A0 reproduction: an absent fixture cannot promote its season to due.

    The 2026-10-21 report had 1227 stale members and a 200-target slice.
    This synthetic inventory demonstrates the discovery gap; it does not
    reconstruct selection of every historically delayed game.
    """
    targets = [_target(i, i, f"SS-{i}", "2026") for i in range(1, 1228)]
    known = {target.partition for target in targets}
    # The fixture appears just after this season's previous visit. Bronze
    # still contains only its old finished matches: no due/overdue evidence.
    cursors = {"stale": targets[1].pair}
    predicates = refresh.sweep_predicates(known, due=set(), overdue=set())
    assert predicates["stale"](targets[0])
    assert not predicates["due"](targets[0])
    assert not predicates["overdue"](targets[0])
    for sweep in range(1, 8):
        plan, cursors, members = refresh.plan_sweep(
            targets, known, set(), cursors,
            max_due=24, max_stale=200, max_seed=40,
        )
        assert members["stale"] == 1227
        assert (targets[0] in plan["stale"]) is (sweep == 7)
    # At an eight-hour cadence this is 56h, beyond a 24h discovery target.
    assert sweep * 8 == 56


class _FakeClient:
    created: list[dict] = []

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.closed = False
        _FakeClient.created.append(kwargs)

    @property
    def stats(self):
        return {"requests": 4, "paid_proxy_bytes": 2_500_000}

    def close(self):
        self.closed = True


@pytest.fixture
def offline(monkeypatch, tmp_path):
    """No network, no gateway, no Trino: every collaborator is a stub."""

    _FakeClient.created.clear()
    for name in (
        "SOFASCORE_PROXY_CONTROL_URL", "SOFASCORE_REFRESH_MAX_DUE",
        "SOFASCORE_REFRESH_MAX_STALE", "SOFASCORE_REFRESH_MAX_SEED",
        "SOFASCORE_REFRESH_SEED_PAGES", "SOFASCORE_REFRESH_CHASE_PAGES",
        "SOFASCORE_REFRESH_WINDOW_HOURS",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(refresh, "LeaseBrowserSofaScoreClient", _FakeClient)
    monkeypatch.setattr(refresh, "with_registry_refresh", lambda snapshot: snapshot)
    calls = {"fetch": [], "writes": []}

    def partitions(window_hours):
        calls["window_hours"] = window_hours
        # Bronze answers with the newest kick-off of each known partition.
        known = {
            partition: calls.get("newest", {}).get(partition, 1_000_000)
            for partition in calls.get("known", set())
        }
        # Every known partition is assumed to owe a page unless the test says
        # otherwise: that is the strict reading of the absence check.
        return (
            known, calls.get("due", set()), calls.get("played", set(known)),
        )

    def fetch(
        client, targets, raw_store, *, max_pages=1, start_pages=None,
        resume_anchors=None, chase_before=None, owed_pages=None,
        missing_fail_share=refresh.fetch_season_schedules, failures=None,
        probe_targets=None,
    ):
        targets = list(targets)
        calls["fetch"].append({
            "targets": targets, "max_pages": max_pages,
            "start_pages": dict(start_pages or {}),
            "resume_anchors": dict(resume_anchors or {}),
            "chase_before": dict(chase_before or {}),
            "owed_pages": set(owed_pages or ()),
            "missing_fail_share": missing_fail_share,
            "probe_targets": set(probe_targets or ()),
        })
        # A season whose page broke the endpoint contract, exactly as the real
        # fetcher answers for one: its whole visit is rolled back — no event, no
        # page, no counter — and a RESUMED chain comes back in the third value
        # at the page it still owed (Sol r23: a stub that dressed this up as an
        # ordinary truncation, event and all, hid the defect).
        broken = {
            pair for pair in targets if pair in calls.get("broken", set())
        }
        served = [pair for pair in targets if pair not in broken]
        truncated = [
            (tournament, season, calls.get("truncate_at", 4),
             calls.get("anchor_at", 1_700_000))
            for tournament, season in served
            if (tournament, season) in calls.get("truncate", set())
        ] + [
            (tournament, season, (start_pages or {})[(tournament, season)],
             (resume_anchors or {}).get((tournament, season), 0))
            for tournament, season in broken
            if (start_pages or {}).get((tournament, season))
        ]
        collected = (
            [f"event-{tournament}-{season}" for tournament, season in served],
            {"targets": len(targets), "pages": len(served),
             "events": len(served), "missing": 0, "truncated": len(truncated),
             "foreign_season": 0, "resumed": 0, "chased": 0,
             "chase_settled": 0, "malformed": len(broken),
             "malformed_resumed": len(broken)},
            truncated,
        )
        # A VERDICT about the slice: the real fetcher raises it only after the
        # walk finished, and carries everything it collected on the exception.
        if set(targets) & set(calls.get("sweep_verdict", ())):
            raise ScheduleSweepError(
                "seasons that owe a page served none",
                fetched=collected[0], counters=collected[1],
                incomplete=collected[2],
            )
        return collected

    def fixtures(client, targets, raw_store, failures=None):
        targets = list(targets)
        calls.setdefault("fixtures", []).append(targets)
        broken = [pair for pair in targets if pair in calls.get("fixtures_fail", ())]
        served = [pair for pair in targets if pair not in broken]
        collected = (
            [f"fixture-{tournament}-{season}" for tournament, season in served],
            {"targets": len(targets), "pages": len(served),
             "events": len(served), "missing": 0, "foreign_season": 0,
             "malformed": len(broken), "truncated": 0},
        )
        # The real threshold needs at least two broken calendars among those
        # that answered, and the verdict CARRIES what the walk collected — a
        # stub that raised bare, on one target, hid both (Sol r28 #5).
        if len(broken) >= 2:
            raise ScheduleSweepError(
                f"{len(broken)} calendar pages broke the endpoint contract",
                fetched=collected[0], counters=collected[1],
            )
        if set(targets) & set(calls.get("fixtures_boom", ())):
            raise DiscoverySchemaError("calendar body is not an object")
        if set(targets) & set(calls.get("fixtures_transport", ())):
            raise DiscoveryHTTPError("HTTP 503 from the gateway", status_code=503)
        return collected

    def rows(events, snapshot, exclude_leagues):
        events = list(events)
        calls.setdefault("rows", []).append((events, snapshot, exclude_leagues))
        return (
            [{"game_id": index, "league": "SS-7"} for index, _ in enumerate(events)],
            {"events": len(events), "matched": len(events), "excluded": 0,
             "unknown_seasons": 0},
        )

    def write(written):
        calls["writes"].append(written)
        return "bronze.sofascore_schedule"

    monkeypatch.setattr(refresh, "bronze_partitions", partitions)
    monkeypatch.setattr(
        refresh, "overdue_partitions", lambda **kwargs: dict(calls.get(
            "recent_debt" if kwargs.get("recent") and "recent_debt" in calls else "overdue", {}
        ))
    )
    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)
    monkeypatch.setattr(refresh, "fetch_season_fixtures", fixtures)
    monkeypatch.setattr(refresh, "schedule_rows_from_events", rows)
    monkeypatch.setattr(refresh, "write_schedule_rows", write)
    snapshot = tmp_path / "snapshot.json"
    snapshot.write_text(json.dumps(SNAPSHOT))
    return {
        "calls": calls,
        "snapshot": snapshot,
        "output": tmp_path / "schedule-refresh.json",
        "cursor": tmp_path / "cursor.json",
        "incomplete": tmp_path / "incomplete.json",
        "raw_store": f"file://{tmp_path / 'raw'}",
    }


def _argv(offline, *extra):
    return [
        "--snapshot", str(offline["snapshot"]),
        "--output", str(offline["output"]),
        "--cursor", str(offline["cursor"]),
        "--incomplete", str(offline["incomplete"]),
        "--raw-store-uri", offline["raw_store"],
        *extra,
    ]


def _digest(exclude=frozenset()):
    return refresh.targets_digest(refresh.current_season_targets(SNAPSHOT, exclude))


def _cursor_file(offline, index, *, targets=None):
    offline["cursor"].write_text(json.dumps({
        "snapshot_id": SNAPSHOT["snapshot_id"],
        "targets": _digest() if targets is None else targets,
        # Anchors, not indexes: [tournament_id, season_id] or null.
        "index": index,
    }))


def _fetch_by_class(offline):
    return dict(zip(refresh.SWEEP_CLASSES, offline["calls"]["fetch"]))


def test_cold_schedule_is_discovered_within_two_budgeted_sweeps(offline, monkeypatch):
    """A0 regression: an absent fixture cannot earn Bronze due priority.

    Preserve the old combined stale/seed ceiling, but discover a newly
    finished game without waiting seven complete stale rotations.
    """
    targets = [
        refresh.SeasonTarget(i, i + 10000, f"SS-{i}", "2026")
        for i in range(1000, 2227)
    ]
    monkeypatch.setattr(refresh, "current_season_targets", lambda *_, **__: targets)
    offline["calls"]["known"] = {target.partition for target in targets}
    _cursor_file(offline, {"stale": list(targets[1].pair)})
    seen = set()
    for _ in range(2):
        offline["calls"]["fetch"].clear()
        assert refresh.main(_argv(offline, "--control-url", "http://local")) == 0
        report = json.loads(offline["output"].read_text())
        seen.update(pair for call in offline["calls"]["fetch"] for pair in call["targets"])
        assert report["planned_pages"] <= refresh.worst_case_pages(0, 200, 40, 3, 12)
        assert report["stale_full_targets"] <= 200
        assert report["stale_probe_targets"] == 680
        assert report["stale_full_targets"] == 200
        assert report["stale_discovery"]["planned_pages"] == 1480
    # This season was just visited when its fixture/result appeared. It must
    # be seen in the next two sweeps (16h in the pinned A0 model), not at56h.
    assert targets[0].pair in seen


@pytest.mark.parametrize("members,limit,chase", [
    (0, 200, 3), (1, 0, 3), (1, 1, 3), (3, 1, 1),
    (201, 200, 3), (401, 200, 3), (1227, 200, 3),
    (1227, 200, 1), (1594, 200, 3), (5000, 200, 3), (1227, 200, 7),
])
def test_stale_discovery_respects_weighted_budget_and_reports_capacity(members, limit, chase):
    targets = [_target(i, i + 10000, f"SS-{i}", "2026") for i in range(members)]
    selected, _, probes, detail = refresh.plan_stale_checks(
        targets, None, lambda _: True, full_limit=limit, chase_pages=chase,
    )
    full = len(selected) - len(probes)
    assert full <= limit
    assert full * (chase + 1) + len(probes) <= limit * (chase + 1)
    assert len({target.pair for target in selected}) == len(selected)
    assert detail["coverage_limited"] is (members > 2 * len(selected))
    if limit * (chase + 1) >= (members + 1) // 2 + ((members + 8) // 9) * (chase + 1) and members:
        assert detail["rotation_sweeps"] <= 2


def _large_stale_pool(offline, monkeypatch):
    targets = [_target(i, i + 10000, f"SS-{i}", "2026") for i in range(1000, 2227)]
    monkeypatch.setattr(refresh, "current_season_targets", lambda *_, **__: targets)
    offline["calls"]["known"] = {target.partition for target in targets}
    _cursor_file(offline, {"stale": list(targets[0].pair)})
    return targets


@pytest.mark.parametrize("resumed,new_seed", [
    (0, 17), (7, 10), (17, 0), (0, 18), (0, 19), (40, 15), (45, 15), (0, 45),
])
def test_only_unselected_seed_reserve_funds_discovery(offline, monkeypatch, resumed, new_seed):
    targets = _large_stale_pool(offline, monkeypatch)
    seeds = [_target(i, i + 10000, f"SS-{i}", "2026") for i in range(3000, 3000 + new_seed)]
    queued = [_target(i, i + 10000, f"SS-{i}", "2025") for i in range(4000, 4000 + resumed)]
    monkeypatch.setattr(refresh, "current_season_targets", lambda *_, **__: targets + seeds + queued)
    offline["calls"]["known"].update(target.partition for target in queued)
    offline["incomplete"].write_text(json.dumps({
        "seasons": [[*target.pair, 5, 1_700_000] for target in queued],
    }))
    assert refresh.main(_argv(offline, "--control-url", "http://local")) == 0
    report = json.loads(offline["output"].read_text())
    expected_seed = min(40, resumed + new_seed)
    assert report["seed_targets"] == expected_seed
    reserve = report["stale_discovery"]["unselected_seed_reserve"]
    assert reserve["reserved_targets"] == 40
    assert reserve["selected_targets"] == expected_seed
    assert reserve["available_pages"] == (40 - expected_seed) * 17
    assert 0 <= reserve["transferred_pages"] <= reserve["available_pages"]
    assert report["planned_pages"] == refresh.worst_case_pages(0, 200, 40, 3, 12)
    assert report["budget_cap_bytes"] == refresh.derive_budget_cap(0, 200, 40, 3, 12)
    detail = report["stale_discovery"]
    assert detail["planned_pages"] + expected_seed * 17 <= report["planned_pages"]
    if expected_seed <= 18:
        assert report["stale_full_targets"] == (144 if expected_seed == 17 else 140)
        assert report["stale_probe_targets"] == (615 if expected_seed == 17 else 614)
        assert detail["full_rotation_sweeps"] == 9
        assert detail["rotation_sweeps"] == 2
    else:
        assert report["stale_full_targets"] == 200
        assert report["stale_probe_targets"] == 0
        assert detail["coverage_limited"] is True


def test_insufficient_reserve_preserves_future_fixture_rotation():
    targets = [_target(i, i + 10000, f"SS-{i}", "2026") for i in range(1227)]
    selected, _, probes, detail = refresh.plan_stale_checks(
        targets, None, lambda _: True, full_limit=200, chase_pages=3,
    )
    assert len(selected) == 200
    assert not probes
    assert detail["full_rotation_sweeps"] == 7
    assert detail["full_target_sweeps"] == 9
    assert detail["coverage_limited"] is True


def test_unselected_seed_reserve_does_not_relax_byte_preflight(offline, monkeypatch):
    _large_stale_pool(offline, monkeypatch)
    # Even 40 entirely unselected seed slots cannot lower the old preflight
    # or recover paid/uncertain bytes. The original cap must still fit.
    assert refresh.main(_argv(
        offline, "--control-url", "http://local", "--budget-cap-bytes", "100000",
    )) == 1
    assert _FakeClient.created == []
    assert not offline["calls"]["fetch"]
    report = json.loads(offline["output"].read_text())
    assert "byte cap" in report["errors"][0]


@pytest.mark.parametrize("page_budget", [200, 800, 1200])
def test_seed_reserve_is_based_on_budgeted_slots(offline, monkeypatch, page_budget):
    targets = _large_stale_pool(offline, monkeypatch)
    seeds = [_target(i, i + 10000, f"SS-{i}", "2026") for i in range(3000, 3017)]
    monkeypatch.setattr(refresh, "current_season_targets", lambda *_, **__: targets + seeds)
    assert refresh.main(_argv(
        offline, "--control-url", "http://local", "--page-budget", str(page_budget),
    )) == 0
    report = json.loads(offline["output"].read_text())
    reserve = report["stale_discovery"]["unselected_seed_reserve"]
    reserved = min(40, page_budget // 17)
    assert reserve["reserved_targets"] == reserved
    assert reserve["available_pages"] == (reserved - min(reserved, 17)) * 17
    assert report["planned_pages"] <= page_budget
    assert report["stale_discovery"]["planned_pages"] + report["seed_targets"] * 17 <= page_budget


def test_probe_suffix_is_queued_after_merge_and_resumed_in_seed_share(offline, monkeypatch):
    targets = _large_stale_pool(offline, monkeypatch)
    pair = targets[300].pair
    offline["calls"].update(truncate={pair}, truncate_at=1)
    assert refresh.main(_argv(offline, "--control-url", "http://local")) == 0
    stale = _fetch_by_class(offline)["stale"]
    assert pair in stale["probe_targets"]
    assert pair not in set(sum(offline["calls"]["fixtures"], []))
    queued, _ = refresh.read_incomplete(offline["incomplete"])
    assert queued[pair][0] == 1
    assert offline["calls"]["writes"]
    # Restart from the old state format: probe chains keep the original queue,
    # overlap and signed/native identities, not another head-only visit.
    offline["calls"]["truncate"].clear()
    offline["calls"]["fetch"].clear()
    assert refresh.main(_argv(offline, "--control-url", "http://local")) == 0
    calls = _fetch_by_class(offline)
    assert pair not in calls["stale"]["targets"]
    assert calls["seed"]["start_pages"][pair] == 1
    assert calls["seed"]["resume_anchors"][pair] == 1_700_000
    assert pair not in refresh.read_incomplete(offline["incomplete"])[0]


@pytest.mark.parametrize("failure", ["merge", "transport"])
def test_failed_probe_batch_does_not_commit_unread_cursor_or_suffix(offline, monkeypatch, failure):
    targets = _large_stale_pool(offline, monkeypatch)
    initial_state = json.loads(offline["cursor"].read_text())
    initial_state["index"]["stale_full"] = list(targets[50].pair)
    offline["cursor"].write_text(json.dumps(initial_state))
    pair = targets[300].pair
    offline["calls"].update(truncate={pair}, truncate_at=1)
    if failure == "merge":
        def broken_write(_):
            raise RuntimeError("injected Bronze failure")
        monkeypatch.setattr(refresh, "write_schedule_rows", broken_write)
    else:
        original = refresh.fetch_season_schedules

        def broken_fetch(*args, **kwargs):
            if kwargs.get("probe_targets"):
                raise DiscoveryHTTPError("injected503", status_code=503)
            return original(*args, **kwargs)
        monkeypatch.setattr(refresh, "fetch_season_schedules", broken_fetch)
    assert refresh.main(_argv(offline, "--control-url", "http://local")) == 1
    assert refresh.read_cursor(offline["cursor"])["stale"] == targets[0].pair
    assert refresh.read_cursor(offline["cursor"], classes=("stale_full",))["stale_full"] == targets[50].pair
    assert pair not in refresh.read_incomplete(offline["incomplete"])[0]


def test_discovery_preserves_due_overdue_and_seed_allowances(offline, monkeypatch):
    targets = _large_stale_pool(offline, monkeypatch)
    late, due, seed = targets[:3]
    offline["calls"]["known"].remove(seed.partition)
    offline["calls"].update(due={due.partition}, overdue={late.partition: 999_999})
    assert refresh.main(_argv(offline, "--control-url", "http://local")) == 0
    calls = _fetch_by_class(offline)
    assert calls["overdue"]["targets"] == [late.pair]
    assert calls["due"]["targets"] == [due.pair]
    assert calls["seed"]["targets"] == [seed.pair]
    assert not set(target.pair for target in targets[:3]) & set(calls["stale"]["targets"])
    report = json.loads(offline["output"].read_text())
    assert report["class_limits"]["overdue"] == 1
    assert report["class_limits"]["due"] == 1
    assert report["class_limits"]["seed"] == 40
    assert report["planned_pages"] == refresh.worst_case_pages(1, 201, 40, 3, 12)


def test_discovery_capacity_deficit_is_explicit_without_borrowing_due_budget(offline, monkeypatch):
    targets = _large_stale_pool(offline, monkeypatch)
    seeds = [_target(i, i + 10000, f"SS-{i}", "2026") for i in range(3000, 3040)]
    monkeypatch.setattr(refresh, "current_season_targets", lambda *_, **__: targets + seeds)
    # All 40 seed slots are selected: no reserve may be borrowed.
    # 400 pages cannot fund two-sweep discovery and preserve full visits.
    # Fall back to the original full rotation rather than lose all fixtures.
    assert refresh.main(_argv(offline, "--control-url", "http://local", "--chase-pages", "1")) == 0
    report = json.loads(offline["output"].read_text())
    assert report["stale_discovery"]["coverage_limited"] is True
    assert report["stale_discovery"]["rotation_sweeps"] == 7
    assert report["stale_probe_targets"] == 0
    assert report["stale_full_targets"] == 200
    assert report["stale_discovery"]["planned_pages"] <= 400
    assert any("more than two sweeps" in warning for warning in report["warnings"])


@pytest.mark.parametrize("population", [1227, 1228])
@pytest.mark.parametrize("seed_count,full_sweeps", [(0, 7), (17, 9)])
def test_full_rotation_serves_every_season_across_restart_and_snapshot_refresh(
    offline, monkeypatch, population, seed_count, full_sweeps,
):
    targets = [_target(i, i + 10000, f"SS-{i}", "2026") for i in range(1000, 1000 + population)]
    seeds = [_target(i, i + 10000, f"SS-{i}", "2026") for i in range(3000, 3000 + seed_count)]
    monkeypatch.setattr(refresh, "current_season_targets", lambda *_, **__: targets + seeds)
    offline["calls"]["known"] = {target.partition for target in targets}
    _cursor_file(offline, {"stale": list(targets[0].pair)})
    full_seen = set()
    for sweep in range(9):
        if sweep == 3:
            snapshot = json.loads(offline["snapshot"].read_text())
            snapshot["snapshot_id"] = "z" * 64
            offline["snapshot"].write_text(json.dumps(snapshot))
        assert refresh.main(_argv(offline, "--control-url", "http://local")) == 0
        report = json.loads(offline["output"].read_text())
        assert report["stale_discovery"]["full_rotation_sweeps"] == full_sweeps
        assert report["stale_discovery"]["full_freshness_limited"] is False
        full_seen.update((row["tournament_id"], row["source_season_id"])
                         for row in report["stale_discovery"]["selected"] if row["mode"] == "full")
        if len(full_seen) == population:
            break
    assert full_seen == {target.pair for target in targets}
    assert sweep + 1 <= full_sweeps
    # Full coverage must actually request and publish fixtures. A counter or
    # head-only discovery cannot stand in for a refreshed future calendar.
    fixture_seen = {pair for batch in offline["calls"]["fixtures"] for pair in batch}
    assert {target.pair for target in targets} <= fixture_seen
    converted = {event for batch, _, _ in offline["calls"]["rows"] for event in batch}
    assert {f"fixture-{t.tournament_id}-{t.season_id}" for t in targets} <= converted


def test_future_fixture_capacity_deficit_is_explicit(offline, monkeypatch):
    targets = _large_stale_pool(offline, monkeypatch)
    assert refresh.main(_argv(offline, "--control-url", "http://local", "--max-stale", "100")) == 0
    report = json.loads(offline["output"].read_text())
    detail = report["stale_discovery"]
    assert report["stale_full_targets"] == 100
    assert detail["full_rotation_sweeps"] == 13
    assert detail["full_freshness_limited"] is True
    assert any("future fixtures need more than nine sweeps" in w for w in report["warnings"])
    assert len(targets) == detail["eligible_targets"]


@pytest.mark.parametrize("population", [1227, 1228])
def test_future_fixtures_stay_fresh_when_seed_reserve_changes(offline, monkeypatch, population):
    targets = [_target(i, i + 10000, f"SS-{i}", "2026") for i in range(1000, 1000 + population)]
    seeds = [_target(i, i + 10000, f"SS-{i}", "2026") for i in range(3000, 3019)]
    offline["calls"]["known"] = {target.partition for target in targets}
    _cursor_file(offline, {"stale": list(targets[0].pair)})
    full_batches = []
    previous_full_cursor = None
    for sweep in range(18):
        seed_count = (17, 19, 19)[sweep % 3]
        monkeypatch.setattr(refresh, "current_season_targets", lambda *_, **__: targets + seeds[:seed_count])
        offline["calls"]["fixtures"] = []
        assert refresh.main(_argv(offline, "--control-url", "http://local")) == 0
        report = json.loads(offline["output"].read_text())
        detail = report["stale_discovery"]
        if previous_full_cursor is not None:
            assert detail["full_cursor_start"] == previous_full_cursor
        previous_full_cursor = detail["next_full_cursor"]
        full_batches.append({pair for batch in offline["calls"]["fixtures"] for pair in batch})
        if sweep >= 8:
            assert {target.pair for target in targets} <= set().union(*full_batches[-9:])


@pytest.mark.parametrize("population", [1227, 1228])
def test_independent_full_anchor_does_not_break_two_sweep_discovery(population):
    targets = [_target(i, i + 10000, f"SS-{i}", "2026") for i in range(population)]
    cursor, full_cursor = targets[100].pair, targets[900].pair
    seen = set()
    for _ in range(2):
        selected, cursor, probes, detail = refresh.plan_stale_checks(
            targets, cursor, lambda _: True, full_limit=200, chase_pages=3,
            full_cursor=full_cursor, unselected_seed_pages=391,
        )
        full_cursor = tuple(detail["next_full_cursor"])
        seen.update(target.pair for target in selected)
        assert len(selected) - len(probes) == 144
        assert detail["planned_pages"] == 1191
    assert len(seen) == population


@pytest.mark.unit
def test_main_refreshes_due_seasons_and_seeds_unknown_ones(offline):
    # SS-7/2627 already has rows and plays now → tail page only.
    # SS-23/2627 has never been written → whole page chain.
    offline["calls"]["known"] = {("SS-7", "2627")}
    offline["calls"]["due"] = {("SS-7", "2627")}

    exit_code = refresh.main(_argv(
        offline,
        "--control-url", "http://sofascore-gw:8899",
        "--budget-cap-bytes", "44000000",
        "--seed-pages", "9",
        "--chase-pages", "2",
        "--run-id", "scheduled__2026-08-24T00:30:00+00:00",
    ))

    assert exit_code == 0
    calls = offline["calls"]
    by_class = _fetch_by_class(offline)
    assert by_class["due"]["targets"] == [(7, 96518)]
    assert by_class["due"]["max_pages"] == 2
    # A known partition carries the newest kick-off Bronze has, so the tail
    # visit can walk back to it instead of stopping at page 0.
    assert by_class["due"]["chase_before"] == {(7, 96518): 1_000_000}
    assert by_class["stale"]["targets"] == []
    assert by_class["seed"]["targets"] == [(23, 88001)]
    assert by_class["seed"]["max_pages"] == 9
    # A not-yet-started season legitimately has no page, and the seed slice is
    # full of them: absences there prove nothing and must not fail the run.
    assert by_class["seed"]["missing_fail_share"] is None
    assert by_class["seed"]["chase_before"] == {}
    assert calls["window_hours"] == 36
    # Only the classes that are not "playing right now" take the fixture page:
    # a due season is being refreshed for its result, not its calendar.  The
    # (empty here) overdue class takes it first (#1359).
    assert calls["fixtures"] == [[], [], [], [(23, 88001)]]
    client = _FakeClient.created[0]
    assert client["control_url"] == "http://sofascore-gw:8899"
    assert client["budget_cap_bytes"] == 44_000_000
    assert client["dag_id"] == "dag_refresh_sofascore_all_mens"
    assert client["task_id"] == "refresh_season_schedules"
    assert calls["writes"] == [
        # due: the tail page.  seed: the page chain plus its fixture page.
        [{"game_id": 0, "league": "SS-7"}],
        [{"game_id": 0, "league": "SS-7"}, {"game_id": 1, "league": "SS-7"}],
    ]
    report = json.loads(offline["output"].read_text())
    assert report["status"] == "success"
    assert report["targets_total"] == 2
    assert report["due_targets"] == 1
    assert report["stale_targets"] == 0
    assert report["seed_targets"] == 1
    assert report["idle"] is False
    assert report["due"]["pages"] == 1
    assert report["stale"]["pages"] == 0
    assert report["seed"]["pages"] == 1
    assert report["seed_fixtures"]["pages"] == 1
    assert report["rows_written"] == 3
    assert report["table"] == "bronze.sofascore_schedule"
    assert report["discovery"]["paid_proxy_bytes"] == 2_500_000
    assert report["errors"] == []
    cursor = json.loads(offline["cursor"].read_text())
    assert cursor == {
        "snapshot_id": SNAPSHOT["snapshot_id"],
        "targets": _digest(),
        # This run wrote rows, so the emptiness alarm is back at zero.
        "idle_runs": 0,
        # Every class was WALKED, so none of them is holding its anchor after a
        # cut-short walk (audit after Sol r28).
        "interrupted_runs": {"backlog": 0, "overdue": 0, "due": 0, "stale": 0, "seed": 0},
        # #1358: the due slice is exactly its members, so the slice is FULL and
        # its anchor moves past the one taken (the whole class is still taken
        # on every run); the other classes are wider than their one member.
        "index": {
            "backlog": [7, 96518], "overdue": [7, 96518],
            "due": [23, 88001], "stale": [7, 96518], "seed": [7, 96518],
        },
    }
    # An anchor that stayed put means the class was walked whole — which is
    # only readable next to the size of the class itself.
    assert report["class_members"] == {"backlog": 0, "overdue": 0, "due": 1, "stale": 0, "seed": 1}
    assert report["idle_runs"] == 0


@pytest.mark.unit
def test_daily_registry_leagues_are_swept_alongside_the_daily(offline):
    # #1370: Eredivisie (37) is enabled in the daily registry, yet the all-men
    # lane sweeps and writes it too — both run side by side until the daily goes.
    snapshot = json.loads(offline["snapshot"].read_text())
    snapshot["tournaments"].append({
        "capture_key": "SS-37",
        "unique_tournament_id": 37,
        "metadata_status": "ready",
        "seasons": [
            {"source_season_id": 77012, "start_year": 2025,
             "canonical_season": "2526", "metadata_status": "ready"},
        ],
    })
    offline["snapshot"].write_text(json.dumps(snapshot))
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    assert (37, 77012) in _fetch_by_class(offline)["seed"]["targets"]
    assert {frozenset(exclude) for _, _, exclude in offline["calls"]["rows"]} == {frozenset()}
    report = json.loads(offline["output"].read_text())
    assert report["excluded_tournaments"] == 0


@pytest.mark.unit
def test_every_class_is_merged_before_the_next_one_is_fetched(offline, monkeypatch):
    # Sol r4 #4: a failure in the low-priority classes must not throw away the
    # due rows that were already paid for.
    snapshot = json.loads(offline["snapshot"].read_text())
    snapshot["tournaments"].append({
        "capture_key": "SS-31",
        "unique_tournament_id": 31,
        "metadata_status": "ready",
        "seasons": [
            {"source_season_id": 90001, "start_year": 2026,
             "canonical_season": "2627", "metadata_status": "pending"},
        ],
    })
    offline["snapshot"].write_text(json.dumps(snapshot))
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-31", "2627")}
    offline["calls"]["due"] = {("SS-7", "2627")}
    order: list[str] = []
    stub_fetch = refresh.fetch_season_schedules
    stub_write = refresh.write_schedule_rows

    def fetch(client, targets, raw_store, **kwargs):
        targets = list(targets)
        order.append(f"fetch:{len(targets)}")
        if targets == [(23, 88001)]:
            raise RuntimeError("gateway said 429")
        return stub_fetch(client, targets, raw_store, **kwargs)

    def write(rows):
        order.append("write")
        return stub_write(rows)

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)
    monkeypatch.setattr(refresh, "write_schedule_rows", write)

    assert refresh.main(_argv(offline, "--control-url", "http://gw", "--max-due", "1")) == 1

    # due fetched and written, stale fetched and written, seed exploded — and the due rows
    # are in Bronze all the same.
    # (#1359: the empty overdue slice is walked first and writes nothing.)
    assert order == ["fetch:0", "fetch:1", "write", "fetch:0", "fetch:1", "write", "fetch:1"]
    assert offline["calls"]["writes"][0] == [{"game_id": 0, "league": "SS-7"}]
    report = json.loads(offline["output"].read_text())
    assert report["status"] == "failed"
    assert report["due_rows"] == 1
    # Sol r5 #1: the classes that finished commit their own cursor; a class
    # that keeps failing must not freeze the ones that work.
    saved = json.loads(offline["cursor"].read_text())["index"]
    assert saved["due"] == [23, 88001] and saved["seed"] is None


@pytest.mark.unit
def test_seed_slice_walks_its_own_cursor_over_unseeded_seasons(offline):
    _cursor_file(offline, {"due": None, "stale": None, "seed": [23, 88001]})

    assert refresh.main(_argv(
        offline, "--control-url", "http://gw", "--max-seed", "1",
    )) == 0

    assert _fetch_by_class(offline)["seed"]["targets"] == [(23, 88001)]
    # One member, cap of one: the anchor lands back on the target itself.
    assert json.loads(offline["cursor"].read_text())["index"]["seed"] == [7, 96518]


@pytest.mark.unit
def test_a_lone_due_season_does_not_drag_the_other_cursors(offline):
    # Sol r4 #1: with one shared cursor a single due season far down the
    # sequence pushed the cursor past everything else, and from then on the
    # sweep replayed one slice forever.  Each class walks its own queue.
    targets = [_target(n, n, f"SS-{n}", "2627") for n in range(10)]
    known = {target.partition for target in targets[:6]}
    due = {targets[5].partition}

    plan, cursors, members = refresh.plan_sweep(
        targets, known, due, {"due": None, "stale": None, "seed": None},
        max_due=10, max_stale=2, max_seed=2,
    )

    assert [target.pair for target in plan["due"]] == [(5, 5)]
    assert [target.pair for target in plan["stale"]] == [(0, 0), (1, 1)]
    assert [target.pair for target in plan["seed"]] == [(6, 6), (7, 7)]
    # The due class has fewer members than its cap, so its anchor stays at the
    # head; stale and seed stopped right behind their own slices.
    assert cursors == {
        "backlog": (0, 0), "overdue": (0, 0), "due": (0, 0), "stale": (2, 2), "seed": (8, 8),
    }

    plan, cursors, members = refresh.plan_sweep(
        targets, known, due, cursors, max_due=10, max_stale=2, max_seed=2,
    )

    assert [target.pair for target in plan["stale"]] == [(2, 2), (3, 3)]
    assert [target.pair for target in plan["seed"]] == [(8, 8), (9, 9)]


@pytest.mark.unit
def test_a_failed_run_leaves_the_cursor_where_it_was(offline, monkeypatch):
    _cursor_file(offline, {"due": None, "stale": None, "seed": [23, 88001]})

    def fetch(client, targets, raw_store, **kwargs):
        raise RuntimeError("gateway said 429")

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    cursor = json.loads(offline["cursor"].read_text())
    # The anchors are exactly where they were: the walk did not finish, so no
    # class may claim to have covered its slice.
    assert cursor["index"] == {
        "backlog": None, "overdue": None, "due": None, "stale": None, "seed": [23, 88001],
    }
    # ...but the interruption is COUNTED now.  Escaping the class loop before
    # this line meant the anti-wedge counter never grew, so a target with a
    # permanent 403 froze its class for ever (code review of PR #1216).
    # (The first class walked is ``overdue`` since #1359.)
    assert cursor["interrupted_runs"][refresh.SWEEP_CLASSES[0]] == 1
    report = json.loads(offline["output"].read_text())
    assert report["status"] == "failed"
    assert report["errors"] == ["RuntimeError: gateway said 429"]
    assert report["discovery"]["requests"] == 4
    assert offline["calls"]["writes"] == []


@pytest.mark.unit
@pytest.mark.parametrize(
    "case", ["clean", "interrupted", "empty", "uncertain", "other_code", "other_status", "text_only"]
)
def test_pending_close_only_warns_after_a_clean_nonempty_sweep(offline, monkeypatch, case):
    class PendingClient(_FakeClient):
        @property
        def stats(self):
            return {
                "paid_proxy_bytes": 4096,
                "accounting_status": "unresolved_close" if self.closed or case == "uncertain" else "verified",
            }

        def close(self):
            self.closed = True
            if case == "text_only":
                raise DiscoveryError("HTTP 409 lease_close_pending")
            try:
                raise SofascoreLeaseRejected(
                    "counters are not final",
                    status_code=503 if case == "other_status" else 409,
                    code="other" if case == "other_code" else "lease_close_pending",
                )
            except SofascoreLeaseRejected as exc:
                raise DiscoveryError("lease did not close cleanly") from exc

    monkeypatch.setattr(refresh, "LeaseBrowserSofaScoreClient", PendingClient)
    if case == "interrupted":
        # Stale rows reach Bronze before the seed calendar is interrupted.
        offline["calls"]["known"] = {(7, 76953)}
        offline["calls"]["fixtures_transport"] = {(23, 88001)}
    elif case == "empty":
        _mute_everything(monkeypatch)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == (0 if case == "clean" else 1)
    report = json.loads(offline["output"].read_text())
    if case == "empty":
        assert report["rows_written"] == 0
    else:
        assert report["rows_written"] > 0
    assert report["discovery"]["accounting_status"] == "unresolved_close"
    assert report["discovery"]["paid_proxy_bytes"] == 4096
    if case == "clean":
        assert report["status"] == "success"
        assert report["errors"] == []
        assert report["accounting_status"] == "unresolved_close"
        assert report["warnings"] == ["DiscoveryError: lease did not close cleanly"]
    else:
        assert report["status"] == "failed"
        assert report["errors"]
        assert not report.get("warnings")
        if case == "interrupted":
            assert "HTTP 503" in report["errors"][0]


@pytest.mark.unit
def test_failed_request_and_refused_close_reach_the_json_report(offline, monkeypatch):
    from types import SimpleNamespace

    from scrapers.sofascore.discovery import LeaseBrowserSofaScoreClient
    from scrapers.sofascore.lease_client import _DiscoveryLeaseProvider

    lease_token = "report-lease-secret"
    control_token = "report-control-secret" * 2
    gateway = {
        "accounting_uncertain": True,
        "accounting_uncertain_reason": "budget_exhausted_without_eof",
        "max_bytes": 4096,
        "total_bytes": 1234,
        "active_tunnels": 0,
        "reserved_bytes": 512,
    }

    class Session:
        def request(self, method, url, **kwargs):
            if method == "POST":
                return SimpleNamespace(status_code=201, json=lambda: {
                    "id": "report-lease", "token": lease_token,
                    "proxy_url": "http://proxy_filter:8900",
                    "max_bytes": 4096, "expires_at": 2_000_000_000,
                })
            assert method == "DELETE"
            return SimpleNamespace(status_code=409, json=lambda: {
                **gateway, "code": "lease_close_pending",
                "error": f"counters are not final for {lease_token} {control_token}",
                "token": lease_token,
            })

    @contextmanager
    def capture(**kwargs):
        def fetch(path):
            raise RuntimeError(f"browser request failed for {lease_token} {control_token}")

        yield SimpleNamespace(warm_exact_json=lambda url: None, fetch_api_json=fetch)

    def client(**kwargs):
        return LeaseBrowserSofaScoreClient(
            **kwargs,
            lease_provider=_DiscoveryLeaseProvider(
                "http://gw", control_token=control_token, session=Session(),
            ),
            capture_factory=capture,
            rate_limiter=SimpleNamespace(acquire=lambda: True),
            sleeper=lambda seconds: None,
        )

    original_fixtures = refresh.fetch_season_fixtures

    def fixtures(client, targets, raw_store, **kwargs):
        targets = list(targets)
        if (23, 88001) in targets:
            client.get_json("/unique-tournament/23/season/88001/events/last/0")
        return original_fixtures(client, targets, raw_store, **kwargs)

    monkeypatch.setattr(refresh, "LeaseBrowserSofaScoreClient", client)
    monkeypatch.setattr(refresh, "fetch_season_fixtures", fixtures)
    offline["calls"]["known"] = {(7, 76953)}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    text = offline["output"].read_text()
    report = json.loads(text)
    assert report["status"] == "failed"
    assert report["rows_written"] > 0
    assert "browser request failed" in " ".join(report["errors"])
    assert "counters are not final" in " ".join(report["errors"])
    assert lease_token not in text
    assert control_token not in text
    stats = report["discovery"]
    assert stats["accounting_status"] == "unresolved_close"
    assert stats["paid_proxy_bytes"] == 4096
    assert stats["unmeasured_charge_bytes"] == 4096
    assert stats["measured_proxy_bytes"] == 0
    [failure] = stats["close_failures"]
    assert failure["gateway"] == gateway
    assert failure["close_status_code"] == 409
    assert failure["close_code"] == "lease_close_pending"
    assert "browser request failed" in failure["request_error"]
    assert "counters are not final" in failure["close_error"]


@pytest.mark.unit
def test_the_work_of_a_finished_class_survives_a_failed_lease_close(
    offline, monkeypatch
):
    # A run is judged by the work it RECORDED (lesson #11): a lease that fails
    # to close makes the run red and leaves its byte accounting uncertain, but
    # repeating the slice does not make it certain — it just pays for the same
    # pages again, while the rows are in Bronze either way (Sol r25).
    class _RudeClient(_FakeClient):
        def close(self):
            raise RuntimeError("lease close failed")

    monkeypatch.setattr(refresh, "LeaseBrowserSofaScoreClient", _RudeClient)
    offline["calls"]["truncate"] = {(23, 88001)}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert report["status"] == "failed"
    assert "lease close failed" in report["errors"][0]
    assert json.loads(offline["cursor"].read_text())["index"] == report["cursor_next"]
    assert report["cursor_next"]["stale"] is not None
    # ...and so is the chain the run cut short: its rows already reached
    # Bronze, which makes the partition "known", and losing the resume point
    # here would strand the rest of that season for good (cross-check).
    assert json.loads(offline["incomplete"].read_text())["seasons"] == [
        [23, 88001, 4, 1_700_000, 0]
    ]


@pytest.mark.unit
def test_a_stale_sequence_digest_does_not_reset_the_walk(offline):
    # Configuring a league into the daily ingest changes the sequence, but the
    # anchor is a source pair: the walk resumes at the first target behind it
    # instead of starting the round over.
    _cursor_file(
        offline,
        {"due": None, "stale": None, "seed": [23, 88001]},
        targets="a sequence that no longer matches",
    )

    assert refresh.main(_argv(
        offline, "--control-url", "http://gw", "--max-seed", "1",
    )) == 0

    assert _fetch_by_class(offline)["seed"]["targets"] == [(23, 88001)]


@pytest.mark.unit
def test_a_known_season_outside_the_window_is_still_revisited():
    # Sol r3 #1: ``schedule_last`` serves finished matches only, so a weekly
    # league leaves the [-36h, +6h] window days before its next round.  If the
    # only classes were "playing now" and "never seeded", that season would be
    # green-and-invisible forever and the lag would be unbounded.
    targets = [_target(n, n, f"SS-{n}", "2627") for n in range(1, 4)]
    known = {target.partition for target in targets}

    plan, cursors, members = refresh.plan_sweep(
        targets, known, due=set(), cursors={}, max_due=10, max_stale=2,
        max_seed=10,
    )

    assert plan["due"] == [] and plan["seed"] == []
    assert [target.pair for target in plan["stale"]] == [(1, 1), (2, 2)]
    # The cursor stops behind the slice, so the next run takes the third one.
    assert cursors["stale"] == (3, 3)


@pytest.mark.unit
def test_plan_sweep_splits_due_from_known_and_never_seeded():
    targets = [
        _target(7, 96518, "SS-7", "2627"),
        _target(23, 88001, "SS-23", "2627"),
        _target(31, 90001, "SS-31", "2627"),
    ]
    known = {("SS-7", "2627"), ("SS-31", "2627")}
    due = {("SS-7", "2627")}

    plan, _, _ = refresh.plan_sweep(
        targets, known, due, {}, max_due=10, max_stale=10, max_seed=10
    )

    assert [target.pair for target in plan["due"]] == [(7, 96518)]
    assert [target.pair for target in plan["stale"]] == [(31, 90001)]
    assert [target.pair for target in plan["seed"]] == [(23, 88001)]


@pytest.mark.unit
def test_a_capped_due_list_continues_where_its_cursor_stopped():
    # A busy day can have more due seasons than the cap: taking the same first
    # N every run would starve the tail for good.
    targets = [_target(n, n, f"SS-{n}", "2627") for n in range(1, 6)]
    due = {target.partition for target in targets}

    plan, cursors, members = refresh.plan_sweep(
        targets, known=set(), due=due, cursors={"due": (4, 4)}, max_due=2,
        max_stale=10, max_seed=10,
    )

    assert [target.pair for target in plan["due"]] == [(4, 4), (5, 5)]
    assert cursors["due"] == (1, 1)
    # Everything is due, so nothing is left for the other classes.
    assert plan["stale"] == [] and plan["seed"] == []


@pytest.mark.unit
def test_take_slice_wraps_around_the_sequence():
    targets = [_target(n, n, f"SS-{n}", "2627") for n in range(5)]

    picked, cursor = refresh.take_slice(
        targets, (3, 3), 3, lambda target: True
    )

    assert [target.pair for target in picked] == [(3, 3), (4, 4), (0, 0)]
    assert cursor == (1, 1)


@pytest.mark.unit
def test_take_slice_keeps_its_cursor_when_the_class_is_smaller_than_the_cap():
    targets = [_target(n, n, f"SS-{n}", "2627") for n in range(5)]

    picked, cursor = refresh.take_slice(
        targets, (2, 2), 3, lambda target: target.tournament_id == 4
    )

    assert [target.pair for target in picked] == [(4, 4)]
    assert cursor == (2, 2)


@pytest.mark.unit
def test_the_cursor_survives_a_target_that_disappeared():
    # The anchor is a source pair, so a target removed from the sequence (a
    # league configured into the daily ingest, a season rolled over) does not
    # send the walk back to the head — it resumes at the next target behind it.
    targets = [_target(n, n, f"SS-{n}", "2627") for n in (0, 1, 3, 4)]

    picked, cursor = refresh.take_slice(
        targets, (2, 2), 2, lambda target: True
    )

    assert [target.pair for target in picked] == [(3, 3), (4, 4)]
    assert cursor == (0, 0)


@pytest.mark.unit
def test_current_season_targets_take_the_newest_season_that_is_not_excluded():
    snapshot = {
        "tournaments": [
            {
                "capture_key": "SS-5",
                "unique_tournament_id": 5,
                "metadata_status": "ready",
                "seasons": [
                    {"source_season_id": 3, "start_year": 2026,
                     "canonical_season": "2627", "metadata_status": "excluded"},
                    {"source_season_id": 2, "start_year": 2025,
                     "canonical_season": "2526", "metadata_status": "ready"},
                ],
            },
            {
                "capture_key": "SS-6",
                "unique_tournament_id": 6,
                "metadata_status": "ready",
                "seasons": [
                    {"source_season_id": 9, "start_year": 2026,
                     "canonical_season": "2627", "metadata_status": "excluded"},
                ],
            },
        ]
    }

    targets = refresh.current_season_targets(snapshot, frozenset())

    assert [target.pair for target in targets] == [(5, 2)]
    assert targets[0].partition == ("SS-5", "2526")


@pytest.mark.unit
def test_current_season_targets_skip_configured_and_unready_tournaments():
    targets = refresh.current_season_targets(SNAPSHOT, frozenset({23}))

    assert [target.pair for target in targets] == [(7, 96518)]


@pytest.mark.unit
def test_targets_digest_changes_with_the_sequence():
    first = refresh.current_season_targets(SNAPSHOT, frozenset({23}))
    second = refresh.current_season_targets(SNAPSHOT, frozenset())

    assert refresh.targets_digest(first) == refresh.targets_digest(list(first))
    assert refresh.targets_digest(first) != refresh.targets_digest(second)


@pytest.mark.unit
@pytest.mark.parametrize(
    "payload",
    [
        None,
        '{"index": 4}',
        '{"index": {"due": 4}}',
        '{"index": {"due": [7]}}',
        '{"index": {"due": [7, true]}}',
        "not json",
        "[]",
    ],
)
def test_a_cursor_that_is_not_an_anchor_starts_from_the_head(tmp_path, payload):
    path = tmp_path / "cursor.json"
    if payload is not None:
        path.write_text(payload)

    assert refresh.read_cursor(path) == {
        "backlog": None, "overdue": None, "due": None, "stale": None, "seed": None,
    }


@pytest.mark.unit
def test_the_cursor_outlives_a_reissued_snapshot(tmp_path):
    # The campaign rewrites its snapshot continuously, and an index-based cursor
    # had to be dropped every time — which reset ``stale`` to the head of the
    # sequence long before its ~7-run round completed, so the same first few
    # hundred seasons were refreshed forever and the rest never (cross-check).
    path = tmp_path / "cursor.json"
    path.write_text(json.dumps({
        "snapshot_id": "a totally different snapshot",
        "targets": "a totally different sequence",
        "index": {"due": [7, 96518], "stale": [23, 88001], "seed": None},
    }))

    assert refresh.read_cursor(path) == {
        "backlog": None, "overdue": None, "due": (7, 96518), "stale": (23, 88001), "seed": None,
    }


@pytest.mark.unit
def test_knobs_default_from_the_environment(offline, monkeypatch):
    monkeypatch.setenv("SOFASCORE_PROXY_CONTROL_URL", "http://env-gw:8899")
    monkeypatch.setenv("SOFASCORE_REFRESH_DISCOVERY_BUDGET_BYTES", "60000000")
    monkeypatch.setenv("SOFASCORE_REFRESH_MAX_SEED", "1")
    monkeypatch.setenv("SOFASCORE_REFRESH_SEED_PAGES", "4")
    monkeypatch.setenv("SOFASCORE_REFRESH_CHASE_PAGES", "5")
    monkeypatch.setenv("SOFASCORE_REFRESH_WINDOW_HOURS", "12")
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "manual__env")

    assert refresh.main(_argv(offline)) == 0

    client = _FakeClient.created[0]
    assert client["control_url"] == "http://env-gw:8899"
    assert client["budget_cap_bytes"] == 60_000_000
    assert client["run_id"] == "manual__env"
    assert offline["calls"]["window_hours"] == 12
    by_class = _fetch_by_class(offline)
    assert by_class["seed"]["max_pages"] == 4
    assert len(by_class["seed"]["targets"]) == 1
    assert by_class["due"]["max_pages"] == 5


@pytest.mark.unit
@pytest.mark.parametrize(
    "flag", ["--max-due", "--max-stale", "--max-seed", "--seed-pages",
             "--chase-pages"]
)
def test_main_fails_closed_on_a_non_positive_bound(offline, flag):
    assert refresh.main(_argv(offline, "--control-url", "http://gw", flag, "0")) == 1

    report = json.loads(offline["output"].read_text())
    assert flag in report["errors"][0]
    assert _FakeClient.created == []


@pytest.mark.unit
def test_a_chain_cut_short_is_finished_by_the_next_run(offline):
    # The first pages already make the partition "known", so without the retry
    # list the rest of that season's chain would never be fetched again.
    offline["calls"]["truncate"] = {(23, 88001)}
    offline["calls"]["truncate_at"] = 9

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    stored = json.loads(offline["incomplete"].read_text())
    assert stored == {"seasons": [[23, 88001, 9, 1_700_000, 0]], "fresh_seasons": [], "cursor": None}
    report = json.loads(offline["output"].read_text())
    assert report["incomplete_seasons"] == 1

    # Second run: Bronze now knows both partitions, but the truncated season
    # comes back through the retry list — resuming at the page it stopped at,
    # not at page 0 — and drops off the list once the chain completes.
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["truncate"] = set()
    offline["calls"]["fetch"].clear()

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    seed_call = _fetch_by_class(offline)["seed"]
    assert seed_call["targets"] == [(23, 88001)]
    # The owed page as saved: the one-page overlap is the fetcher's business,
    # and doing it here made ``--seed-pages 1`` never advance.
    assert seed_call["start_pages"] == {(23, 88001): 9}
    assert json.loads(offline["incomplete"].read_text())["seasons"] == []
    assert json.loads(offline["output"].read_text())["resumed_targets"] == 1


@pytest.mark.unit
def test_an_unfinished_chain_is_kept_when_a_later_class_fails(offline, monkeypatch):
    # Sol r6 #1: the partition of a cut-short chain is already "known" (and can
    # be "due" as well), so the tail classes used to take it — walking from
    # page 0, not from where the chain stopped — and retire its resume point on
    # the way.  When the seed phase then failed, that tail was gone for good.
    offline["incomplete"].write_text(
        json.dumps({"seasons": [[23, 88001, 5, 1_700_000]]})
    )
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["due"] = {("SS-23", "2627")}
    stub_fetch = refresh.fetch_season_schedules
    seeded: list[list[tuple[int, int]]] = []

    def fetch(client, targets, raw_store, **kwargs):
        targets = list(targets)
        if kwargs.get("start_pages"):
            seeded.append(targets)
            raise RuntimeError("gateway said 429")
        return stub_fetch(client, targets, raw_store, **kwargs)

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    by_class = _fetch_by_class(offline)
    # The pinned season belongs to the seed phase alone, even though Bronze
    # calls its partition due.
    assert by_class["due"]["targets"] == []
    assert by_class["stale"]["targets"] == [(7, 96518)]
    assert seeded == [[(23, 88001)]]
    assert json.loads(offline["incomplete"].read_text())["seasons"] == [
        [23, 88001, 5, 1_700_000, 0]
    ]
    # The seed class banked its interruption before the run failed: without
    # that the anti-wedge counter never grew and the escape hatch could not
    # fire (code review of PR #1216).  The attempt count of the chain stays 0 —
    # a visit that never happened is not a fruitless visit.
    assert json.loads(offline["cursor"].read_text())["interrupted_runs"]["seed"] == 1


@pytest.mark.unit
def test_the_fetcher_is_told_which_seasons_owe_a_page_in_source_ids(offline):
    # Sol r8 #1: Bronze speaks (league, canonical season), the source speaks
    # (tournament id, season id).  Handing the fetcher the Bronze keys made
    # every membership test false, and the absence check silently ran with an
    # empty denominator — the very hole round 7 was supposed to close.
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["due"] = {("SS-7", "2627")}
    # Bronze holds a kicked-off match of SS-7 only.
    offline["calls"]["played"] = {("SS-7", "2627")}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    by_class = _fetch_by_class(offline)
    # Source ids, not Bronze keys — and SS-23, whose first match is still
    # ahead, owes nothing.  Both tail classes share the one set.
    assert by_class["due"]["owed_pages"] == {(7, 96518)}
    assert by_class["stale"]["owed_pages"] == {(7, 96518)}
    assert by_class["seed"]["owed_pages"] == set()


@pytest.mark.unit
def test_a_postponed_or_canceled_game_does_not_make_a_page_owed():
    # Sol r8 #2: those two statuses are terminally unplayed, and the capture
    # probe already excludes them.  A canceled fixture must not turn a legitimate
    # 404 into evidence of drift.
    sql = refresh.KNOWN_PARTITIONS_SQL.format(grace=refresh.PLAYED_GRACE_HOURS)

    assert "NOT IN ('postponed', 'canceled')" in sql
    assert f"- {refresh.PLAYED_GRACE_HOURS} * 3600" in sql
    # Sol r9 #3: a NULL kick-off counts as owed — only evidence buys a quiet
    # zero, exactly as the capture probe reads it.
    assert "start_timestamp IS NULL" in sql


@pytest.mark.unit
def test_bronze_partitions_splits_the_anchor_from_what_owes_a_page(monkeypatch, tmp_path):
    import time
    import pandas as pd
    pytest.importorskip("pyiceberg")
    from pyiceberg.catalog.sql import SqlCatalog
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
    from scrapers.sofascore import iceberg_writer
    from scrapers.sofascore.scraper import SofaScoreScraper

    monkeypatch.delenv("SOFASCORE_BRONZE_WRITER", raising=False)
    monkeypatch.setenv("SOFASCORE_WRITER_LOCK", "0")
    monkeypatch.setattr(
        refresh,
        "_trino_rows",
        lambda _sql: (_ for _ in ()).throw(AssertionError("Trino must not be called")),
    )

    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=lambda: SqlCatalog(
            "bronze_partitions_test",
            uri=f"sqlite:///{db_path}",
            warehouse=warehouse.as_uri(),
        )
    )
    monkeypatch.setattr(
        iceberg_writer,
        "get_sofascore_pyiceberg_writer",
        lambda **kwargs: pywriter,
    )

    now = int(time.time())
    due_finished_ts = now - 3600
    owed_unplayed_ts = now - 72 * 3600
    future_fixture_ts = now + 7 * 86_400

    SofaScoreScraper(leagues=["ENG-Premier League"], seasons=[2025]).save_to_iceberg(
        df=pd.DataFrame(
            [
                # finished match inside 36h window -> anchor, due, and played
                {
                    "league": "SS-7",
                    "season": "2627",
                    "game_id": 101,
                    "status_type": "finished",
                    "start_timestamp": float(due_finished_ts),
                },
                # kicked-off non-finished fixture outside 36h window -> played/known with None anchor
                {
                    "league": "SS-23",
                    "season": "2627",
                    "game_id": 201,
                    "status_type": "notstarted",
                    "start_timestamp": float(owed_unplayed_ts),
                },
                # nothing has kicked off yet -> neither known nor played
                {
                    "league": "SS-31",
                    "season": "2627",
                    "game_id": 301,
                    "status_type": "notstarted",
                    "start_timestamp": float(future_fixture_ts),
                },
            ]
        ),
        table_name="sofascore_schedule",
        natural_keys=["league", "season", "game_id"],
        partition_cols=["league", "season"],
    )

    known, due, played = refresh.bronze_partitions(36)

    assert known == {
        ("SS-7", "2627"): due_finished_ts,
        ("SS-23", "2627"): None,
    }
    assert due == {("SS-7", "2627")}
    assert played == {("SS-7", "2627"), ("SS-23", "2627")}


@pytest.mark.unit
def test_the_known_partitions_query_parses_as_trino_and_says_what_it_means():
    # Sol r10 #3: substring checks do not prove the query runs.  Parsing it with
    # the Trino dialect does prove its shape, and the columns are asserted from
    # the parse tree rather than from the text.
    import sqlglot
    from sqlglot import exp

    sql = refresh.KNOWN_PARTITIONS_SQL.format(grace=refresh.PLAYED_GRACE_HOURS)
    tree = sqlglot.parse_one(sql, dialect="trino")

    assert [projection.alias_or_name for projection in tree.expressions] == [
        "league", "season", "newest", "owed",
    ]
    assert tree.args["group"] is not None
    assert isinstance(tree.find(exp.Table).this, exp.Identifier)
    assert {table.sql(dialect="trino") for table in tree.find_all(exp.Table)} >= {
        "latest", "iceberg.bronze.sofascore_schedule",
    }
    # Sol r11 #3: substring checks pass for the wrong query too — ``IN
    # ('postponed')`` instead of the exclusion, or ``<> 'finished'`` instead of
    # the equality.  Every clause below is asserted from the parse tree.
    owed = tree.expressions[3]
    counter = owed.this
    # ``owed`` is the conditional COUNT itself, not a column that happens to
    # mention the words.
    assert isinstance(counter, exp.CountIf)
    condition = counter.this
    assert isinstance(condition, exp.And)
    # Left: no kick-off time at all, or one that passed more than the grace ago.
    # A row without a time is a debt, not an excuse — fail-closed.
    kick_off = condition.this.unnest()
    assert isinstance(kick_off, exp.Or)
    assert isinstance(kick_off.this, exp.Is)
    assert kick_off.this.this.name == "start_timestamp"
    assert isinstance(kick_off.this.expression, exp.Null)
    assert isinstance(kick_off.expression, exp.LT)
    assert kick_off.expression.this.name == "start_timestamp"
    grace = kick_off.expression.expression
    assert isinstance(grace, exp.Sub) and isinstance(grace.this, exp.TimeToUnix)
    # ``to_unixtime`` of NOW, not of some column that happens to be a time.
    assert isinstance(grace.this.this, exp.CurrentTimestamp)
    # Hours times seconds — ``6 + 3600`` in brackets reads the same to a
    # literal-collecting assertion and means something else entirely
    # (Sol r12 #5).
    hours = grace.expression.unnest()
    assert isinstance(hours, exp.Mul)
    assert [int(side.name) for side in (hours.this, hours.expression)] == [
        refresh.PLAYED_GRACE_HOURS, 3600,
    ]
    assert not any(side.is_string for side in (hours.this, hours.expression))
    # Right: the unplayable statuses are EXCLUDED, and an absent status is not
    # one of them.
    excluded = condition.expression
    assert isinstance(excluded, exp.Not)
    membership = excluded.this
    assert isinstance(membership, exp.In)
    assert isinstance(membership.this, exp.Coalesce)
    assert membership.this.this.name == "status_type"
    # The fallback has to be a status that is NOT in the exclusion list, or a
    # row with no status at all would stop owing a page (Sol r12 #5).
    fallback = membership.this.expressions[0]
    assert isinstance(fallback, exp.Literal) and fallback.is_string
    assert fallback.name == "unknown"
    assert all(
        isinstance(literal, exp.Literal) and literal.is_string
        for literal in membership.expressions
    )
    assert sorted(literal.name for literal in membership.expressions) == [
        "canceled", "postponed",
    ]
    assert fallback.name not in {literal.name for literal in membership.expressions}
    # And the anchor is the newest FINISHED kick-off — an equality, so a
    # negated or widened comparison would not pass here.
    newest = tree.expressions[2].this
    assert isinstance(newest, exp.Max)
    branch = newest.this.args["ifs"][0]
    assert isinstance(branch.this, exp.EQ)
    assert branch.this.this.name == "status_type"
    # A bare identifier named ``finished`` has the same ``.name`` as the string
    # literal and compares a column to a column (Sol r12 #5).
    finished = branch.this.expression
    assert isinstance(finished, exp.Literal) and finished.is_string
    assert finished.name == "finished"
    assert isinstance(branch.args["true"], exp.Column)
    assert branch.args["true"].name == "start_timestamp"
    assert newest.this.args.get("default") is None


@pytest.mark.unit
def test_a_seed_slice_mute_on_both_endpoints_is_reported_not_fatal(
    offline, monkeypatch
):
    # Sol r11 #1: a season mute on both endpoints never produces a row, so its
    # partition never becomes ``known`` and it never leaves ``seed`` — the mute
    # ones accumulate until an all-mute slice is the normal state of the class.
    # Failing on it would arm a bomb that goes off on every later run, so the
    # muteness is reported (both ``missing`` counters) and the run stands.
    def fetch(client, targets, raw_store, **kwargs):
        targets = list(targets)
        return [], {"targets": len(targets), "pages": 0, "events": 0,
                    "missing": len(targets), "truncated": 0, "foreign_season": 0,
                    "resumed": 0, "chased": 0, "chase_settled": 0}, []

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)
    monkeypatch.setattr(
        refresh, "fetch_season_fixtures",
        lambda client, targets, raw_store, **_: (
            [], {"targets": len(list(targets)), "pages": 0, "events": 0,
                 "missing": len(list(targets)), "foreign_season": 0},
        ),
    )

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    report = json.loads(offline["output"].read_text())
    assert report["status"] == "success" and report["rows_written"] == 0
    # The evidence an operator needs is in the report, target by target.
    assert report["seed"]["missing"] == report["seed"]["targets"] > 0
    assert (
        report["seed_fixtures"]["missing"] == report["seed_fixtures"]["targets"] > 0
    )
    # And the drift this used to guard against still fails the run where it
    # cannot be confused with a season that has not kicked off: the tail
    # classes, whose targets Bronze holds a kicked-off match of.
    assert offline["cursor"].exists()


@pytest.mark.unit
def test_the_retry_queue_rotates_even_when_its_head_keeps_failing(
    offline, monkeypatch
):
    # Sol r7 #3: the queue used to be sliced from the head every run, so one
    # entry that keeps failing hid everything behind it forever.
    snapshot = json.loads(offline["snapshot"].read_text())
    snapshot["tournaments"].append({
        "capture_key": "SS-31",
        "unique_tournament_id": 31,
        "metadata_status": "ready",
        "seasons": [
            {"source_season_id": 90001, "start_year": 2026,
             "canonical_season": "2627", "metadata_status": "pending"},
        ],
    })
    offline["snapshot"].write_text(json.dumps(snapshot))
    offline["calls"]["known"] = {
        ("SS-7", "2627"), ("SS-23", "2627"), ("SS-31", "2627"),
    }
    offline["incomplete"].write_text(json.dumps({"seasons": [
        [7, 96518, 3, 1_700_000],
        [23, 88001, 5, 1_700_000],
        [31, 90001, 7, 1_700_000],
    ]}))
    seeded: list[list[tuple[int, int]]] = []

    def fetch(client, targets, raw_store, **kwargs):
        targets = list(targets)
        if kwargs.get("start_pages"):
            seeded.append(targets)
            raise RuntimeError("gateway said 429")
        return [], {"targets": 0, "pages": 0, "events": 0, "missing": 0,
                    "truncated": 0, "foreign_season": 0, "resumed": 0,
                    "chased": 0, "chase_settled": 0}, []

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)

    for _ in range(3):
        assert refresh.main(_argv(
            offline, "--control-url", "http://gw", "--max-seed", "1",
        )) == 1

    # Three runs, three different heads — and nothing dropped off the queue,
    # because none of them finished.
    assert seeded == [[(7, 96518)], [(23, 88001)], [(31, 90001)]]
    stored = json.loads(offline["incomplete"].read_text())
    assert len(stored["seasons"]) == 3 and stored["cursor"] == [7, 96518]


@pytest.mark.unit
def test_fixture_events_without_a_single_row_fail_the_run(offline, monkeypatch):
    # Sol r7 #4: "green but empty" had a hole on the fixture page.  A calendar
    # served full of another season's events produced no row, moved the cursor
    # on and passed — the tail-page guard never looked at it.
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}

    def fetch(client, targets, raw_store, **kwargs):
        return [], {"targets": len(list(targets)), "pages": 0, "events": 0,
                    "missing": 1, "truncated": 0, "foreign_season": 0,
                    "resumed": 0, "chased": 0, "chase_settled": 0}, []

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)
    monkeypatch.setattr(
        refresh, "fetch_season_fixtures",
        # The page came back with events, every one of another season.
        lambda *a, **_: ([], {"targets": 1, "pages": 1, "events": 12, "missing": 0,
                         "foreign_season": 12}),
    )

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert "produced no schedule row" in report["errors"][0]
    assert report["stale_fixtures"]["foreign_season"] == 12


@pytest.mark.unit
def test_worst_case_pays_a_warm_up_for_every_lease():
    # Sol r7 #5: the warm-ups were a hardcoded guess.  The client re-mints its
    # lease at 90 % of the lease ceiling, so a small ceiling means many of them.
    knobs = (
        refresh.DEFAULT_MAX_DUE, refresh.DEFAULT_MAX_STALE,
        refresh.DEFAULT_MAX_SEED, refresh.DEFAULT_CHASE_PAGES,
        refresh.DEFAULT_SEED_PAGES,
    )

    assert (
        refresh.worst_case_bytes(*knobs, 1024 * 1024)
        > refresh.worst_case_bytes(*knobs, 8 * 1024 * 1024)
    )
    # Sol r8 #3: a response cannot be split across leases, so a lease with no
    # room for a page after its warm-up can never serve one — 100 KiB leaves
    # ~10 KiB against a measured 27 KiB page.
    with pytest.raises(ValueError, match="no room for a"):
        refresh.worst_case_bytes(*knobs, 100 * 1024)


@pytest.mark.unit
def test_the_default_plan_fits_the_page_budget_and_its_derived_cap():
    # Sol r6 #5: the estimate counts the fixture page of every stale and
    # seeded season and the step-back allowance of a resumed chain.  #1358:
    # whatever the classes hold, their slices are cut to the page budget, and
    # the byte cap is derived from exactly those pages.
    limits = refresh.budget_class_limits(
        {"due": 5000, "stale": 5000, "seed": 5000},
        page_budget=refresh.DEFAULT_PAGE_BUDGET,
        chase_pages=refresh.DEFAULT_CHASE_PAGES,
        seed_pages=refresh.DEFAULT_SEED_PAGES,
        max_due=refresh.DEFAULT_MAX_DUE,
        max_stale=refresh.DEFAULT_MAX_STALE,
        max_seed=refresh.DEFAULT_MAX_SEED,
    )
    knobs = (
        limits["due"], limits["stale"], limits["seed"],
        refresh.DEFAULT_CHASE_PAGES, refresh.DEFAULT_SEED_PAGES,
    )

    # 2 400 pages hold 800 due seasons at 3 pages each; nothing is left.
    assert limits == {"backlog": 0, "overdue": 0, "due": 800, "seed": 0, "stale": 0}
    assert refresh.worst_case_pages(*knobs) <= refresh.DEFAULT_PAGE_BUDGET
    cap = refresh.derive_budget_cap(*knobs)
    assert refresh.worst_case_bytes(*knobs, refresh.DISCOVERY_LEASE_MAX_BYTES, cap) < cap


@pytest.mark.unit
def test_budget_limits_take_due_first_then_seed_then_shrink_stale():
    costs = refresh.class_page_costs(3, 12)
    assert costs == {"backlog": 4, "overdue": 4, "due": 3, "stale": 4, "seed": 17}

    limits = refresh.budget_class_limits(
        {"due": 205, "stale": 1200, "seed": 60},
        page_budget=2400, chase_pages=3, seed_pages=12,
        max_due=4096, max_stale=200, max_seed=40,
    )

    # due = the number of due seasons, seed its whole share, stale what fits.
    assert limits["due"] == 205
    assert limits["seed"] == 40
    assert limits["stale"] == min(200, (2400 - 205 * 3 - 40 * 17) // 4)
    # A heavy due day squeezes stale instead of refusing the run.
    heavy = refresh.budget_class_limits(
        {"due": 700, "stale": 1200, "seed": 60},
        page_budget=2400, chase_pages=3, seed_pages=12,
        max_due=4096, max_stale=200, max_seed=40,
    )
    assert heavy == {"backlog": 0, "overdue": 0, "due": 700, "seed": 17, "stale": 2}
    # The emergency bound still bounds due.
    capped = refresh.budget_class_limits(
        {"due": 700, "stale": 0, "seed": 0},
        page_budget=2400, chase_pages=3, seed_pages=12,
        max_due=100, max_stale=200, max_seed=40,
    )
    assert capped["due"] == 100


@pytest.mark.unit
def test_an_oversized_stale_override_shrinks_instead_of_refusing(offline):
    # #1358: an override that asks for more stale seasons than the budget holds
    # no longer blocks the run — the slice is cut to the pages left.
    assert refresh.main(_argv(
        offline, "--control-url", "http://gw", "--max-stale", "4000",
        "--page-budget", "60",
    )) == 0

    report = json.loads(offline["output"].read_text())
    assert report["planned_pages"] <= 60
    assert report["class_limits"]["stale"] < 4000
    client = _FakeClient.created[0]
    assert client["budget_cap_bytes"] == report["budget_cap_bytes"]


@pytest.mark.unit
def test_a_plan_too_big_for_an_explicit_cap_never_reaches_the_gateway(offline):
    # An operator's explicit byte cap is still honoured: a plan that cannot
    # fit it fails before the first paid request, not halfway through.
    assert refresh.main(_argv(
        offline, "--control-url", "http://gw", "--budget-cap-bytes", "100000",
    )) == 1

    report = json.loads(offline["output"].read_text())
    assert "byte cap" in report["errors"][0]
    assert _FakeClient.created == []


@pytest.mark.unit
def test_the_unfinished_chain_survives_a_new_campaign_snapshot(offline):
    # Sol r3 #3: the ids are the source's own.  Dropping the list whenever the
    # snapshot is reissued would lose the tail of every season that survived
    # into the new one — its partition is already "known", so nothing else
    # would ever ask for the rest of its pages.
    offline["incomplete"].write_text(
        json.dumps({"seasons": [[23, 88001, 5, 1_700_000]]})
    )
    snapshot = json.loads(offline["snapshot"].read_text())
    snapshot["snapshot_id"] = "n" * 64
    offline["snapshot"].write_text(json.dumps(snapshot))
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    seed_call = _fetch_by_class(offline)["seed"]
    assert seed_call["targets"] == [(23, 88001)]
    assert seed_call["start_pages"] == {(23, 88001): 5}


@pytest.mark.unit
def test_a_queued_chain_that_never_moves_is_given_up_on(offline):
    # Sol r22 #1: a chain whose page breaks the endpoint contract now comes
    # back on the queue at the page it owed, because its earlier pages are in
    # Bronze and nothing else would ever ask for the rest.  A page that is
    # broken for good would then be paid for on every run for ever, and such
    # chains would pile up until they dominate a seed slice and fail it — the
    # self-arming shape of round 11.  Three fruitless visits, and the lane
    # drops the chain and says so in the report instead.
    offline["incomplete"].write_text(
        json.dumps({"seasons": [[23, 88001, 9, 1_700_000]]})
    )
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    # Broken the way the source breaks it: the page fails the endpoint contract,
    # the visit is rolled back whole and the chain comes back at the very page
    # it owed — every run.
    offline["calls"]["broken"] = {(23, 88001)}

    for attempts in (1, 2):
        offline["calls"]["fetch"].clear()
        assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0
        stored = json.loads(offline["incomplete"].read_text())
        assert stored["seasons"] == [[23, 88001, 9, 1_700_000, attempts]]
        assert json.loads(offline["output"].read_text())["abandoned_chains"] == []

    offline["calls"]["fetch"].clear()
    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    assert json.loads(offline["incomplete"].read_text())["seasons"] == []
    # Not silently: the rest of that season stays unread, and the report is
    # what says so.
    assert json.loads(offline["output"].read_text())["abandoned_chains"] == [
        [23, 88001, 9, 1_700_000]
    ]


@pytest.mark.unit
def test_a_broken_calendar_fails_the_run_only_after_the_class_banks_its_work(
    offline,
):
    # Sol r24: the calendar walk is an extra on top of tail pages that are
    # already paid for.  Raising as soon as it failed threw those away AND left
    # the class before its cursor moved and before the resume queue was written
    # — so the next run rebuilt the same slice and broke on the same page, for
    # ever.  The run still fails; it just banks what it has first.
    offline["incomplete"].write_text(
        json.dumps({"seasons": [[23, 88001, 9, 1_700_000]]})
    )
    # Both targets are new, so BOTH sit in the seed class: the calendar verdict
    # needs two broken pages among those that answered, exactly as in
    # production (Sol r28 #5 — the stub used to raise on a single target).  The
    # queued season's own page breaks too, which is what puts it back on the
    # queue at the page it owed, and the failure therefore lands on the seed
    # class AFTER the chain came back from the fetcher (Sol r25).
    offline["calls"]["broken"] = {(23, 88001)}
    offline["calls"]["fixtures_fail"] = {(23, 88001), (7, 96518)}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert report["status"] == "failed"
    assert "ScheduleSweepError" in report["errors"][0]
    # The tail pages this class paid for reached Bronze...
    assert report["seed_rows"] > 0 and offline["calls"]["writes"]
    # ...the seed cursor moved, so the next run takes the NEXT slice...
    assert json.loads(offline["cursor"].read_text())["index"]["seed"] is not None
    # ...and the chain is queued again WITH its attempt counted, which is what
    # ages a permanently broken page out instead of paying for it for ever.
    assert json.loads(offline["incomplete"].read_text())["seasons"] == [
        [23, 88001, 9, 1_700_000, 1]
    ]


@pytest.mark.unit
def test_a_sweep_verdict_is_banked_before_the_run_fails(offline):
    # Sol r27 #1: the final thresholds of the tail walk raise AFTER the whole
    # slice was walked but BEFORE the rows and the cut-short chains are
    # returned, so MERGE, cursor and queue never happened and the next run
    # rebuilt the identical slice — for ever.  The verdict now carries what the
    # walk collected, and the class banks it first.
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["sweep_verdict"] = {(7, 96518)}
    offline["calls"]["truncate"] = {(7, 96518)}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert report["status"] == "failed"
    assert "ScheduleSweepError" in report["errors"][0]
    # The rows the walk did collect reached Bronze — the verdict carried the
    # events it had already paid for, they were not thrown away with it...
    handed = [event for call in offline["calls"]["rows"] for event in call[0]]
    assert "event-7-96518" in handed
    assert report["stale_rows"] > 0 and offline["calls"]["writes"]
    # ...the cursor moved, so the next run takes the NEXT slice...
    assert json.loads(offline["cursor"].read_text())["index"]["stale"] is not None
    # ...and the chain it cut short is queued, not lost.
    assert json.loads(offline["incomplete"].read_text())["seasons"] == [
        [7, 96518, 4, 1_700_000, 0]
    ]


@pytest.mark.unit
def test_a_row_verdict_is_banked_and_writes_nothing(offline, monkeypatch):
    # Sol r27 #2: the verdicts of the row builder (and the DQ gate behind it)
    # left the class the same way — before MERGE, cursor and queue.  Nothing may
    # be written (those rows never passed validation), but the class still banks
    # its cursor, or the same slice comes back for ever.
    def boom(*_args):
        raise DailyEventsSchemaError(
            "events of ready tournaments lack id or season.id",
            counters={"events": 5, "matched": 0, "malformed": 5},
        )

    monkeypatch.setattr(refresh, "schedule_rows_from_events", boom)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert "DailyEventsSchemaError" in report["errors"][0]
    assert offline["calls"]["writes"] == [] and report["rows_written"] == 0
    # (the row builder is called for every class, so the first one carries it)
    assert report["due_counters"]["malformed"] == 5
    assert json.loads(offline["cursor"].read_text())["index"]["due"] is not None


@pytest.mark.unit
def test_a_queued_chain_of_a_tournament_out_of_sight_stays_queued(offline):
    # Sol r27 #3: dropping every entry outside the target list treats "the
    # tournament is not in this snapshot" (not ready yet, momentarily missing)
    # as a rollover, and loses the tail of a season that is merely out of sight.
    # Only a tournament that IS a target, with another season, proves a rollover.
    offline["incomplete"].write_text(
        json.dumps({"seasons": [[404, 55001, 3, 1_500_000]]})
    )
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    assert json.loads(offline["incomplete"].read_text())["seasons"] == [
        [404, 55001, 3, 1_500_000, 0]
    ]
    assert json.loads(offline["output"].read_text())["abandoned_chains"] == []


@pytest.mark.unit
def test_abandoned_chains_reach_the_report_even_when_the_run_fails(offline):
    # Sol r27 #4: the trimmed queue was already on disk while the report said
    # nothing, because a deferred verdict raises before the end of the sweep.
    offline["incomplete"].write_text(
        json.dumps({"seasons": [[23, 70001, 4, 1_600_000]]})
    )
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["sweep_verdict"] = {(7, 96518)}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert report["status"] == "failed"
    assert report["abandoned_chains"] == [[23, 70001, 4, 1_600_000]]
    assert json.loads(offline["incomplete"].read_text())["seasons"] == []


@pytest.mark.unit
def test_a_calendar_failure_that_is_not_a_verdict_keeps_the_anchor(offline):
    # Sol r28 #1: a failure that is NOT a verdict about the slice (a 200 whose
    # body is not an object, a non-404 transport failure, a bug) means the walk
    # did not finish — the anchor may NOT move, or the lane would step over a
    # slice it never covered.  What was already PAID FOR is still banked: the
    # tail rows reach Bronze and the queue is written, because throwing them
    # away costs the run twice (Sol rounds 26-28).
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["fixtures_boom"] = {(7, 96518)}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert report["status"] == "failed"
    assert "DiscoverySchemaError" in report["errors"][0]
    assert report["stale_rows"] > 0 and offline["calls"]["writes"]
    assert json.loads(offline["cursor"].read_text())["index"]["stale"] is None


@pytest.mark.unit
def test_a_queued_chain_of_a_season_that_rolled_over_leaves_the_queue(offline):
    # Code review after Sol r26: the retry slice is taken from the CURRENT
    # target list, so an entry outside it can never be attempted — it ages
    # neither forward nor out.  After a season rollover the previous season
    # stops being the tournament's current one, and its entry would sit in the
    # file for ever, growing it by a campaign a year.
    offline["incomplete"].write_text(
        json.dumps({"seasons": [[23, 88001, 9, 1_700_000], [23, 70001, 4, 1_600_000]]})
    )
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    # 88001 is the current season of tournament 23 and was resumed; 70001 is
    # not a target at all any more.
    assert json.loads(offline["incomplete"].read_text())["seasons"] == []
    assert json.loads(offline["output"].read_text())["abandoned_chains"] == [
        [23, 70001, 4, 1_600_000]
    ]


@pytest.mark.unit
def test_a_calendar_transport_failure_keeps_the_anchor_too(offline):
    # Sol r28 #5: the non-404 transport path was never exercised, and it is the
    # one the gateway actually produces (429/409/503).  It is not a verdict:
    # rows and queue are banked, the anchor stays.
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["fixtures_transport"] = {(7, 96518)}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert "DiscoveryHTTPError" in report["errors"][0]
    assert report["stale_rows"] > 0 and offline["calls"]["writes"]
    assert json.loads(offline["cursor"].read_text())["index"]["stale"] is None


@pytest.mark.unit
def test_a_dq_refusal_is_a_verdict_and_writes_nothing(offline, monkeypatch):
    # Sol r28 #5: the DQ gate is a REAL failure mode of the row builder
    # (validate_schedule_rows(...).require()), and the test that claimed to
    # cover it raised a schema error instead.
    def refuse(*_args):
        raise SofaScoreDQViolation("bronze.sofascore_schedule gate failed")

    monkeypatch.setattr(refresh, "schedule_rows_from_events", refuse)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert "SofaScoreDQViolation" in report["errors"][0]
    assert offline["calls"]["writes"] == [] and report["rows_written"] == 0
    # A verdict about the slice: the anchor moves, or the same slice comes back
    # for ever...
    assert json.loads(offline["cursor"].read_text())["index"]["due"] is not None


@pytest.mark.unit
def test_a_class_that_wrote_no_row_does_not_move_its_chains(offline, monkeypatch):
    # Sol r28 #3: the fresh queue entry points at the page AFTER the ones just
    # read, so banking it when the rows were NOT written skips a prefix that
    # never reached Bronze.
    offline["incomplete"].write_text(
        json.dumps({"seasons": [[23, 88001, 9, 1_700_000]]})
    )
    # Only the queued season is known, so BOTH targets land in the seed class:
    # the verdict therefore lands on the class that actually carries the chain.
    offline["calls"]["known"] = {("SS-23", "2627")}
    offline["calls"]["truncate"] = {(23, 88001)}
    offline["calls"]["truncate_at"] = 14
    monkeypatch.setattr(
        refresh, "schedule_rows_from_events",
        lambda *a: ([], {"events": 3, "matched": 0, "excluded": 3,
                         "unknown_seasons": 0}),
    )

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    # The chain still owes page 9, not 14: nothing of pages 9-13 is in Bronze.
    assert json.loads(offline["incomplete"].read_text())["seasons"] == [
        [23, 88001, 9, 1_700_000, 0]
    ]


@pytest.mark.unit
def test_a_bug_in_the_row_builder_is_not_dressed_up_as_a_verdict(offline, monkeypatch):
    # Sol r28 #2: catching every exception around the row builder turned a
    # programming error into a "verdict" that banks a cursor.  A bug must fail
    # the run outright, with nothing committed.
    def boom(*_args):
        raise TypeError("normalize_event got a str")

    monkeypatch.setattr(refresh, "schedule_rows_from_events", boom)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert "TypeError" in report["errors"][0]
    assert offline["calls"]["writes"] == []
    assert not offline["cursor"].exists()


@pytest.mark.unit
def test_an_airflow_retry_counts_its_dagrun_interruption_once(offline):
    # #2107: ``refresh_season_schedules`` retries once in the same DagRun; a
    # second cut-short walk of that DagRun must not age the class twice
    # towards MAX_INTERRUPTED_RUNS.
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["fixtures_transport"] = {(7, 96518)}

    def interrupted_after(run_id):
        argv = _argv(offline, "--control-url", "http://gw", "--run-id", run_id)
        assert refresh.main(argv) == 1
        return json.loads(offline["cursor"].read_text())["interrupted_runs"]["stale"]

    assert interrupted_after("scheduled__a") == 1
    assert interrupted_after("scheduled__a") == 1
    assert interrupted_after("scheduled__b") == 2


@pytest.mark.unit
def test_a_class_stuck_on_a_cut_short_walk_eventually_moves_on(offline):
    # Audit after Sol r28: holding the anchor is right for a wobble, but with no
    # bound one season whose calendar answers 403 every run pins ``stale`` on
    # the same slice for ever — and starves every class after it, because the
    # sweep stops there.  After MAX_INTERRUPTED_RUNS the class moves on and says
    # so in the report.
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["fixtures_transport"] = {(7, 96518)}

    for run in range(refresh.MAX_INTERRUPTED_RUNS - 1):
        offline["calls"]["fetch"].clear()
        assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1
        cursor = json.loads(offline["cursor"].read_text())
        assert cursor["index"]["stale"] is None
        assert cursor["interrupted_runs"]["stale"] == run + 1
        assert "skipped_slices" not in json.loads(offline["output"].read_text())

    offline["calls"]["fetch"].clear()
    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    cursor = json.loads(offline["cursor"].read_text())
    assert cursor["index"]["stale"] is not None
    assert cursor["interrupted_runs"]["stale"] == 0
    assert json.loads(offline["output"].read_text())["skipped_slices"] == ["stale"]


@pytest.mark.unit
def test_a_tie_on_the_newest_start_year_is_reported_not_hidden():
    """Two seasons stamped with the same start year: the pick is a coin toss.

    ``current_season_targets`` keeps whichever the snapshot lists first, and
    ``rolled_over_chains`` refuses to rank them at all ("``season_id`` alone
    says nothing about time").  So the lane can pin a tournament on the
    finished half of the pair and never ask for the season being played —
    silently, with nothing in the report naming it.  31 ready tournaments of
    the live campaign were in that state on 2026-08-26.
    """

    snapshot = {"tournaments": [
        {
            "capture_key": "SS-29", "unique_tournament_id": 29,
            "metadata_status": "ready",
            "seasons": [
                {"source_season_id": 97020, "start_year": 2026,
                 "canonical_season": "2627"},
                {"source_season_id": 80163, "start_year": 2026,
                 "canonical_season": "2026"},
            ],
        },
        {
            "capture_key": "SS-8", "unique_tournament_id": 8,
            "metadata_status": "ready",
            "seasons": [
                {"source_season_id": 61627, "start_year": 2026,
                 "canonical_season": "2627"},
                {"source_season_id": 52186, "start_year": 2025,
                 "canonical_season": "2526"},
            ],
        },
    ]}

    assert refresh.ambiguous_current_seasons(snapshot, frozenset()) == [
        [29, 2026, [80163, 97020]]
    ]
    # An excluded tournament is not the lane's business.
    assert refresh.ambiguous_current_seasons(snapshot, frozenset({29})) == []


@pytest.mark.unit
def test_a_class_whose_tail_walk_keeps_dying_eventually_moves_on(
    offline, monkeypatch
):
    """The anti-wedge counter has to cover the TAIL walk too.

    A failure there that is not a verdict escaped the class loop outright: it
    ran past every line that banks the class, so the cursor did not move AND
    ``interrupted_runs`` never grew — the escape hatch could not fire, and one
    season answering 403 froze its class, and every class after it, for ever.
    The calendar walk got this handling in Sol rounds 26-28; the tail walk did
    not (code review of PR #1216).
    """

    offline["calls"]["known"] = {("SS-7", "2627")}
    stub_fetch = refresh.fetch_season_schedules

    def fetch(client, targets, raw_store, **kwargs):
        targets = list(targets)
        if targets == [(7, 96518)]:
            raise RuntimeError("gateway said 403")
        return stub_fetch(client, targets, raw_store, **kwargs)

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)

    for run in range(refresh.MAX_INTERRUPTED_RUNS - 1):
        offline["calls"]["fetch"].clear()
        assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1
        cursor = json.loads(offline["cursor"].read_text())
        assert cursor["index"]["stale"] is None
        assert cursor["interrupted_runs"]["stale"] == run + 1
        assert "skipped_slices" not in json.loads(offline["output"].read_text())

    offline["calls"]["fetch"].clear()
    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    cursor = json.loads(offline["cursor"].read_text())
    assert cursor["index"]["stale"] is not None
    assert cursor["interrupted_runs"]["stale"] == 0
    assert json.loads(offline["output"].read_text())["skipped_slices"] == ["stale"]


@pytest.mark.unit
def test_a_walked_class_forgets_the_wobbles_it_survived(offline):
    # The count is about being stuck, not about having ever wobbled: one clean
    # walk puts the class back to zero.
    _cursor_file(offline, {"due": 0, "stale": 0, "seed": 1})
    cursor = json.loads(offline["cursor"].read_text())
    cursor["interrupted_runs"] = {"stale": 2}
    cursor["index"] = {"due": None, "stale": None, "seed": None}
    offline["cursor"].write_text(json.dumps(cursor))
    offline["calls"]["known"] = {("SS-7", "2627")}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    assert json.loads(offline["cursor"].read_text())["interrupted_runs"]["stale"] == 0


@pytest.mark.unit
def test_a_verdict_in_one_class_does_not_stop_the_others(offline, monkeypatch):
    # Audit after Sol r28: a verdict is about ONE class and its own cursor.
    # Raising it immediately meant a bad ``due`` slice starved ``stale`` and
    # ``seed`` of every run for as long as it lasted.
    offline["calls"]["known"] = {("SS-7", "2627")}
    offline["calls"]["due"] = {("SS-7", "2627")}
    real_rows = refresh.schedule_rows_from_events
    seen: list[str] = []

    def rows(events, snapshot, exclude_leagues):
        events = list(events)
        if not seen:
            seen.append("due")
            raise DailyEventsSchemaError("events lack id or season.id",
                                         counters={"events": len(events)})
        return real_rows(events, snapshot, exclude_leagues)

    monkeypatch.setattr(refresh, "schedule_rows_from_events", rows)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert "DailyEventsSchemaError" in report["errors"][0]
    # The classes after the verdict still ran and still wrote their rows.
    by_class = _fetch_by_class(offline)
    assert by_class["seed"]["targets"] == [(23, 88001)]
    assert report["seed_rows"] > 0


@pytest.mark.unit
def test_the_emptiness_counter_is_honest_when_the_run_fails(offline, monkeypatch):
    # Audit after Sol r28: the counter was recomputed only after the sweep, so
    # a run that MERGEd rows and then failed wrote the OLD value back — the
    # alarm could fire on a lane that was working.
    _cursor_file(offline, {"due": 0, "stale": 0, "seed": 1})
    cursor = json.loads(offline["cursor"].read_text())
    cursor["idle_runs"] = 4
    cursor["index"] = {"due": None, "stale": None, "seed": None}
    offline["cursor"].write_text(json.dumps(cursor))
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["fixtures_transport"] = {(7, 96518)}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    # Rows reached Bronze on this run, so the alarm is back at zero even though
    # the run itself failed.
    assert offline["calls"]["writes"]
    assert json.loads(offline["cursor"].read_text())["idle_runs"] == 0


@pytest.mark.unit
def test_what_the_source_served_is_counted_in_events_not_pages(offline, monkeypatch):
    # Sol r13: an empty 200 is the legitimate answer of a season that owes no
    # page, so counting PAGES made a normal pre-season answer look like drift
    # and killed the run on its first class.  Unpinned until now (audit after
    # Sol r28): a slice of pages that carried no event at all must stay green.
    def fetch(client, targets, raw_store, **kwargs):
        targets = list(targets)
        offline["calls"]["fetch"].append({"targets": targets, **kwargs})
        return ([], {"targets": len(targets), "pages": len(targets), "events": 0,
                     "missing": 0, "truncated": 0, "foreign_season": 0,
                     "resumed": 0, "chased": 0, "chase_settled": 0}, [])

    def fixtures(client, targets, raw_store, failures=None):
        return ([], {"targets": len(list(targets)), "pages": 0, "events": 0,
                     "missing": 0, "foreign_season": 0})

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)
    monkeypatch.setattr(refresh, "fetch_season_fixtures", fixtures)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    report = json.loads(offline["output"].read_text())
    assert report["status"] == "success" and report["rows_written"] == 0


@pytest.mark.unit
def test_a_class_writes_its_queue_before_the_run_can_fail(offline, monkeypatch):
    # Audit after Sol r28: deleting the in-loop write of the resume queue left
    # the suite green — the ``finally`` write hid it — yet a lease that fails to
    # close after the MERGE would then take the chain with it.
    offline["calls"]["truncate"] = {(7, 96518)}
    real_atomic = refresh._atomic_json
    written: list[str] = []

    def spy(path, value):
        written.append(path.name)
        real_atomic(path, value)

    monkeypatch.setattr(refresh, "_atomic_json", spy)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    assert written.count("incomplete.json") >= 3
    assert written.index("cursor.json") > written.index("incomplete.json")


@pytest.mark.unit
def test_a_queued_chain_that_moves_forward_starts_its_count_over(offline):
    # The count is about a chain that does not MOVE, not about how long it has
    # been queued: a season longer than the page bound is resumed run after run
    # and must never be given up on while it is making progress.
    offline["incomplete"].write_text(
        json.dumps({"seasons": [[23, 88001, 9, 1_700_000, 2]]})
    )
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["truncate"] = {(23, 88001)}
    offline["calls"]["truncate_at"] = 12

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    stored = json.loads(offline["incomplete"].read_text())
    assert stored["seasons"] == [[23, 88001, 12, 1_700_000, 0]]
    assert json.loads(offline["output"].read_text())["abandoned_chains"] == []


@pytest.mark.unit
def test_the_queue_keeps_the_chains_this_run_did_not_visit():
    # A chain the retry slice did not reach keeps its entry AND its count; one
    # that was visited and did not come back is finished and drops off.
    seasons, abandoned = refresh.requeue_chains(
        {(1, 2): (5, 100, 2), (3, 4): (7, 200, 0)}, {(3, 4)}, (),
    )

    assert seasons == [[1, 2, 5, 100, 2]] and abandoned == []


@pytest.mark.unit
@pytest.mark.parametrize(
    "payload", ["not json", '{"seasons": "nope"}', '{"seasons": [[1, 2]]}',
                '{"seasons": [["a", "b", "c", "d"]]}',
                '{"seasons": [[1, 2, 0, 5]]}',
                '{"seasons": [[1, 2, "3", 5]]}',
                '{"seasons": [[1, 2, true, 5]]}',
                '{"seasons": [[1, 2, 3.5, 5]]}',
                # The attempt count is the fifth field and nothing beyond it.
                '{"seasons": [[1, 2, 3, 5, -1]]}',
                '{"seasons": [[1, 2, 3, 5, "1"]]}',
                '{"seasons": [[1, 2, 3, 5, 1, 9]]}'],
)
def test_an_unreadable_unfinished_list_fails_the_run(offline, payload):
    # Sol r4 #6: treating a corrupt file as "no unfinished chains" would let
    # this run overwrite it and lose those tails for good.
    offline["incomplete"].write_text(payload)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert "incomplete.json" in report["errors"][0]
    assert _FakeClient.created == []
    assert offline["incomplete"].read_text() == payload


@pytest.mark.unit
def test_the_unfinished_chain_is_written_before_the_cursor(offline, monkeypatch):
    # Sol r3 #4: two renames are not one transaction.  A crash between them
    # must leave the sweep repeating a slice (MERGE makes that harmless), never
    # step over a chain whose tail nothing else would ask for.
    offline["calls"]["truncate"] = {(23, 88001)}
    written: list[str] = []
    real_atomic = refresh._atomic_json

    def atomic(path, value):
        written.append(path.name)
        if path.name == "cursor.json":
            raise OSError("disk went away")
        real_atomic(path, value)

    monkeypatch.setattr(refresh, "_atomic_json", atomic)

    with pytest.raises(OSError):
        refresh.main(_argv(offline, "--control-url", "http://gw"))

    # The unfinished list is written as each class finishes — before its rows
    # can make the partition "known" without a way back — and the cursor only
    # at the end.
    assert written[0] == "incomplete.json"
    assert written[-1] == "cursor.json"
    assert "cursor.json" not in written[:-1]
    assert json.loads(offline["incomplete"].read_text())["seasons"] == [
        [23, 88001, 4, 1_700_000, 0]
    ]
    assert not offline["cursor"].exists()


@pytest.mark.unit
def test_a_fully_seeded_campaign_keeps_revisiting_its_seasons(offline):
    # Everything is in Bronze and nothing is playing right now: the run is not
    # idle, it walks the cursor slice of known seasons.  This is the lane's
    # only guarantee that a match played tomorrow is ever noticed.
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["due"] = set()

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    stale_call = _fetch_by_class(offline)["stale"]
    assert stale_call["targets"] == [(7, 96518), (23, 88001)]
    assert stale_call["chase_before"] == {
        (7, 96518): 1_000_000, (23, 88001): 1_000_000,
    }
    report = json.loads(offline["output"].read_text())
    assert report["idle"] is False
    assert report["stale_targets"] == 2
    assert report["due_targets"] == 0 and report["seed_targets"] == 0
    assert report["status"] == "success"


@pytest.mark.unit
def test_an_empty_plan_over_a_non_empty_campaign_is_a_failure(offline, monkeypatch):
    # Every season is playing, known or new, so an empty plan means the split
    # is broken — and a green run that fetched nothing looks exactly like a
    # working one.
    monkeypatch.setattr(
        refresh, "plan_sweep",
        lambda *args, **kwargs: (
            {"backlog": [], "overdue": [], "due": [], "stale": [], "seed": []}, {},
            {"backlog": 0, "overdue": 0, "due": 0, "stale": 0, "seed": 0},
        ),
    )

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert report["idle"] is True
    assert "sweep plan is empty" in report["errors"][0]
    assert offline["calls"]["fetch"] == []


@pytest.mark.unit
def test_main_fails_closed_without_a_gateway_url(offline):
    exit_code = refresh.main(_argv(offline))

    assert exit_code == 1
    assert _FakeClient.created == []
    assert offline["calls"]["fetch"] == []
    report = json.loads(offline["output"].read_text())
    assert report["status"] == "failed"
    assert "control-url" in report["errors"][0]


@pytest.mark.unit
def test_main_fails_closed_when_the_snapshot_has_no_ready_season(offline):
    offline["snapshot"].write_text(json.dumps({"snapshot_id": "s", "tournaments": []}))

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert "no ready tournament season" in report["errors"][0]
    assert _FakeClient.created == []


@pytest.mark.unit
def test_report_reads_the_client_stats_after_close(offline, monkeypatch):
    # Sol r2 #4: the bytes of the current lease are billed to paid_proxy_bytes
    # only when the lease closes, so the report must read stats after close().
    class _LateBytesClient(_FakeClient):
        @property
        def stats(self):
            return {"requests": 4, "paid_proxy_bytes": 2_500_000 if self.closed else 0}

    monkeypatch.setattr(refresh, "LeaseBrowserSofaScoreClient", _LateBytesClient)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0
    report = json.loads(offline["output"].read_text())
    assert report["discovery"]["paid_proxy_bytes"] == 2_500_000


@pytest.mark.unit
def test_pages_that_produce_no_row_fail_the_run(offline, monkeypatch):
    # Sol r3 #5: the lane asks for the pages of its OWN targets, so pages
    # without a single row means the snapshot and the source drifted apart.
    # Green-with-zero-rows would keep the cursor moving over that drift.
    monkeypatch.setattr(
        refresh, "schedule_rows_from_events",
        lambda *a: ([], {"events": 5, "matched": 0, "excluded": 5,
                         "unknown_seasons": 0}),
    )

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1
    assert offline["calls"]["writes"] == []
    report = json.loads(offline["output"].read_text())
    assert report["rows_written"] == 0
    assert "produced no schedule row" in report["errors"][0]
    # ...but the class that hit the drift still BANKED its cursor before the
    # run failed: ``served`` counts events the fetcher itself drops (a page of
    # a neighbour season's tail, a season the snapshot does not know yet), so a
    # thin slice can hit this legitimately — and raising before the cursor
    # moved made the next run rebuild the identical slice and fail identically,
    # for ever (code review after Sol r26).
    # (every target of this fixture is new, so the drift lands on ``seed``)
    index = json.loads(offline["cursor"].read_text())["index"]
    assert index["seed"] is not None


@pytest.mark.unit
def test_a_slice_of_seasons_that_have_not_started_is_not_a_failure(
    offline, monkeypatch
):
    # No page came back at all (every seed season answers 404 before kick-off):
    # zero rows is the honest outcome, and the cursor moves on.
    # The counters are what the real fetchers would return: ``targets`` counts
    # every target it was handed, and a slice of seasons before kick-off is
    # missing all of them (Sol r11 #1 — the old stub said ``targets=0,
    # missing=1``, a shape the fetcher cannot produce).
    def fetch(client, targets, raw_store, **kwargs):
        targets = list(targets)
        return [], {"targets": len(targets), "pages": 0, "events": 0,
                    "missing": len(targets), "truncated": 0, "foreign_season": 0,
                    "resumed": 0, "chased": 0, "chase_settled": 0}, []

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)
    monkeypatch.setattr(
        refresh, "fetch_season_fixtures",
        lambda client, targets, raw_store, **_: (
            [], {"targets": len(list(targets)), "pages": 0, "events": 0,
                 "missing": len(list(targets)), "foreign_season": 0},
        ),
    )

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0
    assert offline["calls"]["writes"] == []
    report = json.loads(offline["output"].read_text())
    assert report["rows_written"] == 0 and report["status"] == "success"
    assert offline["cursor"].exists()


@pytest.mark.unit
def test_write_schedule_rows_merges_by_game_inside_the_writer_lock(monkeypatch, tmp_path):
    pytest.importorskip("pyiceberg")
    from pyiceberg.catalog.sql import SqlCatalog
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
    from scrapers.base.trino_manager import TrinoTableManager
    from scrapers.sofascore import iceberg_writer
    import scrapers.sofascore.writer_lock as writer_lock

    monkeypatch.delenv("SOFASCORE_BRONZE_WRITER", raising=False)
    monkeypatch.setattr(
        TrinoTableManager,
        "__init__",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("Trino must not be called")),
    )
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=lambda: SqlCatalog(
            "write_schedule_rows_test",
            uri=f"sqlite:///{db_path}",
            warehouse=warehouse.as_uri(),
        )
    )
    monkeypatch.setattr(
        iceberg_writer,
        "get_sofascore_pyiceberg_writer",
        lambda **kwargs: pywriter,
    )

    events = []
    real_commit = pywriter.commit_batch

    def tracked_commit(rows, spec):
        events.append(("commit", spec.database, spec.table, spec.mode, spec.natural_key, dict(spec.scope_filter), len(rows)))
        return real_commit(rows, spec)

    monkeypatch.setattr(pywriter, "commit_batch", tracked_commit)

    @contextmanager
    def lock():
        events.append("lock:enter")
        yield True
        events.append("lock:exit")

    monkeypatch.setattr(writer_lock, "bronze_writer_lock", lock)

    table = refresh.write_schedule_rows([
        {"game_id": 1, "league": "SS-7", "season": "2627", "home_score": 0},
        {"game_id": 2, "league": "SS-7", "season": "2627", "home_score": 1},
    ])

    assert table == "iceberg.bronze.sofascore_schedule"
    assert events == [
        "lock:enter",
        (
            "commit",
            "bronze",
            "sofascore_schedule",
            "upsert_scope",
            ("league", "season", "game_id"),
            {"league": "SS-7", "season": "2627"},
            2,
        ),
        "lock:exit",
    ]
    # Upserting game 1 updates in place via copy-on-write with zero positional delete files.
    refresh.write_schedule_rows([
        {"game_id": 1, "league": "SS-7", "season": "2627", "home_score": 3},
    ])
    target = pywriter.load_table("bronze", "sofascore_schedule")
    assert target.current_snapshot().summary.additional_properties["dpf.operation"] == "upsert-scope"
    assert target.current_snapshot().summary.additional_properties.get("total-position-deletes", "0") == "0"
    assert set(target.inspect.files()["content"].to_pylist()) == {0}
    scanned = sorted(
        pywriter.scan_table("bronze", "sofascore_schedule").to_pylist(),
        key=lambda r: r["game_id"],
    )
    assert [(r["game_id"], r["home_score"]) for r in scanned] == [(1, 3), (2, 1)]


@pytest.mark.parametrize("fail_second", [False, True])
def test_schedule_merge_batches_bound_scope_and_stop_on_failure(monkeypatch, tmp_path, fail_second):
    pytest.importorskip("pyiceberg")
    from pyiceberg.catalog.sql import SqlCatalog
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteResult
    from scrapers.base.trino_manager import TrinoTableManager
    from scrapers.sofascore import iceberg_writer
    from scrapers.sofascore.scraper import SofaScoreScraper
    import scrapers.sofascore.writer_lock as writer_lock

    monkeypatch.delenv("SOFASCORE_BRONZE_WRITER", raising=False)
    monkeypatch.setattr(
        TrinoTableManager,
        "__init__",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("Trino must not be called")),
    )
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=lambda: SqlCatalog(
            "schedule_batches_test",
            uri=f"sqlite:///{db_path}",
            warehouse=warehouse.as_uri(),
        )
    )
    monkeypatch.setattr(
        iceberg_writer,
        "get_sofascore_pyiceberg_writer",
        lambda **kwargs: pywriter,
    )

    locked = False
    batches = []
    batch_specs = []
    metadata = []
    lock_spans = []

    @contextmanager
    def lock():
        nonlocal locked
        assert not locked
        locked = True
        lock_spans.append(len(batches))
        try:
            yield True
        finally:
            locked = False

    real_add_metadata = SofaScoreScraper._add_metadata
    real_save = SofaScoreScraper.save_to_iceberg
    real_commit_scopes = pywriter.commit_upsert_scopes

    def spy_add_metadata(self, frame, entity_type):
        metadata.append((entity_type, len(frame)))
        return real_add_metadata(self, frame, entity_type)

    def spy_save(self, **kwargs):
        assert locked
        batches.append(kwargs["df"])
        batch_specs.append([])
        if fail_second and len(batches) == 2:
            raise RuntimeError("second batch failed")
        return real_save(self, **kwargs)

    def spy_commit_scopes(scopes, **kwargs):
        assert locked
        batch_specs[-1].append((kwargs["natural_key"], [dict(sf) for sf, _ in scopes]))
        if len(batches) == 1:
            return real_commit_scopes(scopes, **kwargs)
        total_rows = sum(len(r) for _, r in scopes)
        return WriteResult(
            table_fqn=f"{kwargs['database']}.{kwargs['table']}",
            mode="upsert_scope",
            rows_input=total_rows,
            rows_deduped=total_rows,
            rows_written=total_rows,
            existing_scope_rows=0,
            skipped_idempotent=False,
            snapshot_id=1,
            batch_id="batch-fast",
        )

    monkeypatch.setattr(SofaScoreScraper, "_add_metadata", spy_add_metadata)
    monkeypatch.setattr(SofaScoreScraper, "save_to_iceberg", spy_save)
    monkeypatch.setattr(pywriter, "commit_upsert_scopes", spy_commit_scopes)
    monkeypatch.setattr(writer_lock, "bronze_writer_lock", lock)

    pairs = [(f"SS-{i // 2 + 1}", str(2025 + i % 2)) for i in range(250)]
    rows = [
        {"league": league, "season": season, "game_id": i + offset, "score": 1}
        for offset in (0, 250)
        for i, (league, season) in enumerate(pairs)
    ]
    if fail_second:
        with pytest.raises(RuntimeError, match="second batch failed"):
            refresh.write_schedule_rows(rows)
    else:
        assert refresh.write_schedule_rows(rows) == "iceberg.bronze.sofascore_schedule"
    assert not locked
    assert metadata == [("schedule", 500)]
    assert [len(batch) for batch in batches] == ([200, 200] if fail_second else [200, 200, 100])
    # #2062: one lock span per batch (bounded hold), not one for all batches.
    assert lock_spans == list(range(len(batches)))
    committed_batch_count = 1 if fail_second else 3
    for index in range(committed_batch_count):
        batch = batches[index]
        specs = batch_specs[index]
        expected_pairs = pairs[index * 100:(index + 1) * 100]
        assert list(batch[["league", "season"]].drop_duplicates().itertuples(
            index=False, name=None,
        )) == expected_pairs
        assert len(specs) == 1
        nk, scope_filters = specs[0]
        assert nk == ("league", "season", "game_id")
        assert [(sf["league"], sf["season"]) for sf in scope_filters] == expected_pairs
    assert sorted(game for batch in batches for game in batch["game_id"]) == (
        list(range(200)) + list(range(250, 450)) if fail_second else list(range(500))
    )


def _mute_everything(monkeypatch):
    """Both endpoints answer 404 for every target — the lane writes nothing."""

    def fetch(client, targets, raw_store, **kwargs):
        targets = list(targets)
        return [], {"targets": len(targets), "pages": 0, "events": 0,
                    "missing": len(targets), "truncated": 0, "foreign_season": 0,
                    "resumed": 0, "chased": 0, "chase_settled": 0}, []

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)
    monkeypatch.setattr(
        refresh, "fetch_season_fixtures",
        lambda client, targets, raw_store, **_: (
            [], {"targets": len(list(targets)), "pages": 0, "events": 0,
                 "missing": len(list(targets)), "foreign_season": 0},
        ),
    )


@pytest.mark.unit
def test_a_lane_that_writes_nothing_for_too_long_fails(offline, monkeypatch):
    # Sol r12 #1: dropping the per-slice muteness check left a lane that can be
    # green and empty forever.  A per-slice rule cannot close that (mute seed
    # targets accumulate until an all-mute slice is normal), but the LANE
    # writing nothing at all for days is never normal.
    offline["calls"]["known"] = {("SS-7", "2627")}
    _mute_everything(monkeypatch)

    for run in range(1, 6):
        assert refresh.main(_argv(
            offline, "--control-url", "http://gw", "--max-idle-runs", "6",
        )) == 0
        report = json.loads(offline["output"].read_text())
        assert report["idle_runs"] == run
        assert json.loads(offline["cursor"].read_text())["idle_runs"] == run

    # The sixth empty run in a row is the alarm.
    assert refresh.main(_argv(
        offline, "--control-url", "http://gw", "--max-idle-runs", "6",
    )) == 1
    report = json.loads(offline["output"].read_text())
    assert "written no schedule row for 6 runs" in report["errors"][0]
    # The count is still saved, so the lane keeps complaining until it is fixed
    # — and the classes it did walk kept their cursors.
    assert json.loads(offline["cursor"].read_text())["idle_runs"] == 6


@pytest.mark.unit
def test_one_row_clears_the_emptiness_alarm(offline, monkeypatch):
    # The guard has to let go by itself: a source that comes back must not need
    # an operator to reset a counter.
    offline["calls"]["known"] = {("SS-7", "2627")}
    _mute_everything(monkeypatch)
    for _ in range(3):
        assert refresh.main(_argv(
            offline, "--control-url", "http://gw", "--max-idle-runs", "6",
        )) == 0
    assert json.loads(offline["cursor"].read_text())["idle_runs"] == 3

    # The source answers again on the next run.
    offline["calls"]["fetch"].clear()

    def answering(client, targets, raw_store, **kwargs):
        targets = list(targets)
        return (
            [f"event-{tournament}-{season}" for tournament, season in targets],
            {"targets": len(targets), "pages": len(targets),
             "events": len(targets), "missing": 0, "truncated": 0,
             "foreign_season": 0, "resumed": 0, "chased": 0, "chase_settled": 0},
            [],
        )

    monkeypatch.setattr(refresh, "fetch_season_schedules", answering)
    monkeypatch.setattr(
        refresh, "fetch_season_fixtures",
        lambda client, targets, raw_store, **_: (
            [f"fixture-{pair}" for pair in list(targets)],
            {"targets": len(list(targets)), "pages": len(list(targets)),
             "events": len(list(targets)), "missing": 0, "foreign_season": 0},
        ),
    )
    assert refresh.main(_argv(
        offline, "--control-url", "http://gw", "--max-idle-runs", "6",
    )) == 0
    report = json.loads(offline["output"].read_text())
    assert report["rows_written"] > 0 and report["idle_runs"] == 0
    assert json.loads(offline["cursor"].read_text())["idle_runs"] == 0


@pytest.mark.unit
def test_the_emptiness_guard_can_be_turned_off_and_never_blocks_a_start(
    offline, monkeypatch
):
    # ``--max-idle-runs 0`` disables it, and a garbled counter reads as zero:
    # this guard must never be the reason a healthy lane cannot run.
    offline["calls"]["known"] = {("SS-7", "2627")}
    _mute_everything(monkeypatch)
    offline["cursor"].write_text(json.dumps({
        "snapshot_id": SNAPSHOT["snapshot_id"], "targets": _digest(),
        "idle_runs": "many", "index": {},
    }))

    assert refresh.read_idle_runs(offline["cursor"]) == 0
    assert refresh.main(_argv(
        offline, "--control-url", "http://gw", "--max-idle-runs", "0",
    )) == 0
    assert json.loads(offline["output"].read_text())["idle_runs"] == 1


@pytest.mark.unit
@pytest.mark.parametrize(
    "members, limit",
    [
        (set(), 3),          # класс пуст
        ({4}, 3),            # один член, срез шире класса
        ({2, 4}, 2),         # класс ровно в размер среза, разрежен
        ({5, 6}, 2),         # класс ровно в размер среза, в хвосте
        ({1, 2, 3, 4}, 2),   # класс больше среза
        ({1, 2}, 0),         # срез нулевой (очередь недосева забрала весь seed)
    ],
)
def test_the_anchor_moves_whenever_the_class_outgrows_its_slice(members, limit):
    # Sol r12 #9 asked for an exact cursor rule and Sol r13 #2 showed the
    # obvious one is wrong: a class of exactly ``limit`` members scattered
    # through the sequence is walked WHOLE and still leaves the anchor
    # somewhere else, and a zero slice leaves it put with members waiting.
    # Only one direction holds, and it is the one acceptance needs: a class
    # that does not fit its slice is guaranteed to advance.
    sequence = [
        _target(index, 1, f"SS-{index}", "2627") for index in range(1, 7)
    ]
    wanted = lambda target: target.tournament_id in members  # noqa: E731
    start = sequence[0].pair

    picked, anchor = refresh.take_slice(sequence, start, limit, wanted)

    assert len(picked) == min(len(members), max(limit, 0))
    if len(members) > limit > 0:
        assert anchor != start
    # The converse is NOT asserted: an anchor that moved says nothing on its
    # own, which is why the report carries ``class_members`` next to it.


@pytest.mark.unit
def test_the_report_says_which_limit_each_class_was_sliced_with(
    offline, monkeypatch
):
    # Sol r13 #3: the seed slice is what is LEFT of --max-seed after the retry
    # queue took its share, so comparing the class against the configured
    # number compares it against a limit that was never used.  Sol r14 #2: and
    # asserting the arithmetic again proves nothing — the report has to be
    # checked against the limit ``take_slice`` was REALLY called with, or a
    # regression to ``args.max_seed`` stays green on a one-member fixture.
    limits: list[int] = []
    real_take_slice = refresh.take_slice

    def spy(targets, start, limit, wanted):
        limits.append(limit)
        return real_take_slice(targets, start, limit, wanted)

    monkeypatch.setattr(refresh, "take_slice", spy)
    offline["calls"]["known"] = {("SS-7", "2627")}
    offline["incomplete"].write_text(json.dumps({
        "seasons": [[23, 88001, 3, 1_700_000]], "cursor": None,
    }))

    assert refresh.main(_argv(
        offline, "--control-url", "http://gw", "--max-seed", "2",
    )) == 0

    report = json.loads(offline["output"].read_text())
    # The retry queue is sliced first, with the whole --max-seed; then the
    # three classes, in order, and seed gets what the queue left.
    queue_limit, *class_limits = limits
    assert queue_limit == 2
    assert dict(zip(refresh.SWEEP_CLASSES, class_limits)) == report["class_limits"]
    assert report["class_limits"]["seed"] == 1 == 2 - report["retry_targets"]
    # #1358: the due slice is exactly the due seasons of the run.
    assert report["class_limits"]["due"] == report["class_members"]["due"]


@pytest.mark.unit
def test_the_estimate_counts_the_leases_that_shrink_with_the_budget(
    offline, tmp_path, monkeypatch
):
    # Sol r14 #1: the client asks for min(per-lease ceiling, what is LEFT of
    # the budget), so the last leases of a run are smaller and serve fewer
    # pages each.  Dividing the payload by one fixed lease size undercounted
    # the warm-ups of exactly the plans that sit against the cap.
    # The knobs are EXACTLY the ones ``main`` is called with below: measuring
    # one plan and asking the runner for another is how the old version of this
    # test stayed green under a mutation (Sol r15 #3).
    max_due, max_stale, max_seed, chase_pages, seed_pages = 488, 1, 1, 1, 1
    knobs = (max_due, max_stale, max_seed, chase_pages, seed_pages)
    lease = 8 * 1024 * 1024
    # This plan is 496 pages; at a constant lease ceiling that is two warm-ups
    # and lands EXACTLY on the cap below, which is how it used to pass.
    flat = refresh.worst_case_bytes(*knobs, lease)
    assert refresh.worst_case_pages(*knobs) == 496

    honest = refresh.worst_case_bytes(*knobs, lease, flat)

    # With the shrinking ceiling the same plan needs more leases, so it does
    # NOT fit a cap equal to the flat estimate — and the preflight says so.
    assert honest > flat
    # NEVER /dev/null for these: the report, the cursor and the retry queue are
    # written with ``os.replace``, which would swap the device node for a plain
    # file and break every ``2>/dev/null`` on the machine (Sol r15 #1 — it did).
    # #1358: the plan ``main`` checks is its BUDGETED slices; pin them to the
    # knobs measured above.
    monkeypatch.setattr(
        refresh, "budget_class_limits",
        lambda members, **_: {
            "backlog": 0, "overdue": 0, "due": max_due, "stale": max_stale, "seed": max_seed,
        },
    )
    output = offline["output"]
    argv = _argv(
        offline,
        "--control-url", "http://gw",
        "--chase-pages", str(chase_pages),
        "--seed-pages", str(seed_pages),
        "--per-lease-max-bytes", str(lease), "--budget-cap-bytes", str(flat),
    )

    assert refresh.main(argv) == 1

    # And it is the CAP that stopped it, not the missing snapshot: the preflight
    # runs first and names the plan it refused (Sol r15 #3 — the old test asked
    # main for a different plan than the one it had measured, so dropping the
    # cap from the call still failed, for the wrong reason).
    report = json.loads(output.read_text())
    assert f"{refresh.worst_case_pages(*knobs)} pages" in report["errors"][0]
    assert "over the" in report["errors"][0]
    # And the derived cap (#1358) is one the same plan DOES fit under.
    derived = refresh.derive_budget_cap(*knobs, lease)
    assert refresh.worst_case_bytes(*knobs, lease, derived) < derived


@pytest.mark.unit
def test_a_lease_carries_the_page_that_crosses_the_remint_mark_but_not_one_that_overflows():
    # Two limits bound a lease and the estimate has to honour BOTH.
    knobs = (1, 1, 1, 1, 1)
    assert refresh.worst_case_pages(*knobs) == 9

    # (a) The client checks the 90 % mark BEFORE the request, so the page that
    # crosses it rides the old lease.  Rounding that down said these nine pages
    # need two leases and refused a plan that fits (Sol r15 #2).
    roomy = 8 * 1024 * 1024
    one_lease = refresh._LEASE_WARMUP_BYTES + 9 * refresh._PAGE_BYTES
    assert refresh.worst_case_bytes(*knobs, roomy, 336_896) == one_lease == 330_752

    # (b) But the gateway stops at ``lease.max_bytes``, so a page that does not
    # FIT cannot be served whole, however far the mark is (Sol r16 #1) — and it
    # is not free either: the client, still under the mark, asks for it anyway
    # and the gateway serves the prefix that fits before cutting, leaving the
    # lease billed to its ceiling (Sol r17 #1; ``filter_proxy`` ``_pump``, whose
    # own test asserts ``lease.total_bytes == lease.max_bytes``).
    tight = 128 * 1024
    room_left = tight - refresh._LEASE_WARMUP_BYTES - refresh._PAGE_BYTES
    assert 0 < room_left < refresh._PAGE_BYTES  # one page fits, a second does not
    # Eight leases are drained to the ceiling by that cut-off attempt; the
    # ninth has nothing left to ask for and stops after its page.
    assert refresh.worst_case_bytes(*knobs, tight) == (
        8 * tight + refresh._LEASE_WARMUP_BYTES + refresh._PAGE_BYTES
    ) == 1_158_144
    # Which is why a cap sized as "nine clean leases" is refused: the run would
    # have burnt through it halfway.
    nine_clean_leases = 9 * (refresh._LEASE_WARMUP_BYTES + refresh._PAGE_BYTES)
    assert refresh.worst_case_bytes(*knobs, tight, nine_clean_leases) > nine_clean_leases

    # (c) The re-mint mark is 9/10 of the ceiling and the client compares with
    # ``>=``, so a FRACTIONAL mark decides the same way an integer one does not:
    # at 121 743 bytes the mark is 109 568.7 and the client sits on 109 568 —
    # below it — so it asks for another page and burns the lease out.  Rounding
    # the mark down to 109 568 called that a clean re-mint and accepted a cap
    # the run cannot live within (Sol r18 #1).
    fractional = 121_743
    assert refresh._LEASE_WARMUP_BYTES + refresh._PAGE_BYTES < 0.9 * fractional
    assert refresh.worst_case_bytes(*knobs, fractional) == (
        8 * fractional + refresh._LEASE_WARMUP_BYTES + refresh._PAGE_BYTES
    ) == 1_083_512
    assert refresh.worst_case_bytes(*knobs, fractional, nine_clean_leases) > (
        nine_clean_leases
    )


@pytest.mark.unit
def test_a_lease_that_would_end_exactly_on_its_ceiling_is_refused(
    offline, tmp_path, monkeypatch
):
    # Sol r19/r20: a lease drained to its final byte never lets the gateway read
    # the provider EOF — the down pump takes the allowance check at the top of
    # its loop, finds nothing left and breaks before the zero-length read, so
    # the lease is closed accounting-uncertain with its escrow retained.  It can
    # happen on ANY lease of the plan, so the layout is refused outright.
    lease = 320_000
    with pytest.raises(ValueError, match="exactly on its ceiling"):
        refresh.worst_case_bytes(1, 1, 1, 1, 1, lease, 412_672)
    # One byte of slack changes the layout and the same plan is fine.
    assert refresh.worst_case_bytes(1, 1, 1, 1, 1, lease, 412_673) == 412_672
    # And it is not only the last, budget-shrunk lease that matters: here the
    # FIRST lease of the plan is the one that would land on its ceiling, and a
    # check that only looked at the tail would let this through (Sol r21 #6).
    with pytest.raises(ValueError, match="exactly on its ceiling"):
        refresh.worst_case_bytes(1, 1, 1, 1, 1, 275_456, 412_673)

    # #1358: the preflight checks the plan's BUDGETED slices, so it runs once
    # they are cut — still before a single paid request.
    monkeypatch.setattr(
        refresh, "budget_class_limits",
        lambda members, **_: {"backlog": 0, "overdue": 0, "due": 1, "stale": 1, "seed": 1},
    )
    argv = _argv(
        offline,
        "--control-url", "http://gw",
        "--chase-pages", "1", "--seed-pages", "1",
        "--per-lease-max-bytes", str(lease), "--budget-cap-bytes", "412672",
    )

    assert refresh.main(argv) == 1

    # And the run says so before a single paid request, not halfway through.
    report = json.loads(offline["output"].read_text())
    assert "exactly on its ceiling" in report["errors"][0]
    # Refused before a single paid request: no client was ever built.
    assert _FakeClient.created == []


@pytest.mark.unit
def test_overdue_seasons_are_read_first_with_their_fixture_page(offline):
    # #1359: a season whose kicked-off game still has no final status is read
    # before everything else — tail visit plus fixture page, like stale — and
    # it does not ALSO ride in due.
    offline["calls"]["known"] = {("SS-7", "2627")}
    offline["calls"]["due"] = {("SS-7", "2627")}
    # The stuck game kicked off before the newest finished one (1 000 000):
    # the chase goes back past it (Astra #1359 r3, finding 2).
    offline["calls"]["overdue"] = {("SS-7", "2627"): 999_000}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    by_class = _fetch_by_class(offline)
    assert by_class["overdue"]["targets"] == [(7, 96518)]
    assert by_class["overdue"]["chase_before"] == {(7, 96518): 998_999}
    assert by_class["due"]["targets"] == []
    assert offline["calls"]["fixtures"][0] == [(7, 96518)]
    report = json.loads(offline["output"].read_text())
    assert report["overdue_partitions"] == 1
    assert report["overdue_targets"] == 1
    assert report["class_limits"]["overdue"] == 1
    assert report["class_members"]["overdue"] == 1
    assert report["overdue_fixtures"]["pages"] == 1
    # overdue costs a tail visit and a fixture page, inside the page budget.
    assert report["planned_pages"] <= report["page_budget"]


@pytest.mark.unit
def test_overdue_takes_its_pages_before_due():
    limits = refresh.budget_class_limits(
        {"overdue": 100, "due": 800, "stale": 1000, "seed": 60},
        page_budget=2400, chase_pages=3, seed_pages=12,
        max_due=4096, max_stale=200, max_seed=40,
    )

    assert limits["overdue"] == 100
    assert limits["due"] == (2400 - 100 * 4) // 3
    assert limits["seed"] == 0 and limits["stale"] == 0


@pytest.mark.unit
def test_the_overdue_query_shares_the_owed_predicate(monkeypatch, tmp_path):
    import importlib.util
    import time
    import pandas as pd

    if importlib.util.find_spec("pyiceberg") is not None:
        from pyiceberg.catalog.sql import SqlCatalog
        from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
        from scrapers.sofascore import iceberg_writer
        from scrapers.sofascore.scraper import SofaScoreScraper

        monkeypatch.delenv("SOFASCORE_BRONZE_WRITER", raising=False)
        monkeypatch.setenv("SOFASCORE_WRITER_LOCK", "0")
        monkeypatch.setattr(
            refresh,
            "_trino_rows",
            lambda _sql: (_ for _ in ()).throw(AssertionError("Trino must not be called")),
        )
        warehouse = tmp_path / "warehouse"
        warehouse.mkdir(parents=True, exist_ok=True)
        db_path = tmp_path / "catalog.db"
        pywriter = PyIcebergBronzeWriter(
            catalog_factory=lambda: SqlCatalog(
                "overdue_pred_test",
                uri=f"sqlite:///{db_path}",
                warehouse=warehouse.as_uri(),
            )
        )
        monkeypatch.setattr(
            iceberg_writer,
            "get_sofascore_pyiceberg_writer",
            lambda **kwargs: pywriter,
        )
        slug = sorted(refresh.current_season_slugs())[0]
        overdue_ts = int(time.time()) - 2 * 86_400
        SofaScoreScraper(leagues=["ENG-Premier League"], seasons=[2025]).save_to_iceberg(
            df=pd.DataFrame(
                [
                    {
                        "league": "SS-7",
                        "season": slug,
                        "game_id": 1,
                        "status_type": "notstarted",
                        "start_timestamp": float(overdue_ts),
                    },
                    {
                        "league": "SS-8",
                        "season": slug,
                        "game_id": 2,
                        "status_type": "postponed",
                        "start_timestamp": float(overdue_ts),
                    },
                ]
            ),
            table_name="sofascore_schedule",
            natural_keys=["league", "season", "game_id"],
            partition_cols=["league", "season"],
        )
        assert refresh.overdue_partitions() == {("SS-7", slug): overdue_ts}

    # Verify explicit Trino fallback SQL predicate parity.
    monkeypatch.setenv("SOFASCORE_BRONZE_WRITER", "trino")
    executed = []
    monkeypatch.setattr(
        refresh, "_trino_rows",
        lambda sql: executed.append(sql)
        or [("SS-7", "2627", 1_787_000_000), ("SS-8", 2026, None)],
    )

    assert refresh.overdue_partitions() == {
        ("SS-7", "2627"): 1_787_000_000, ("SS-8", "2026"): None,
    }

    sql = executed[0]
    assert refresh.OWED_STATUS_SQL in sql
    assert refresh.OWED_STATUS_SQL in refresh.KNOWN_PARTITIONS_SQL
    assert "<> 'finished'" in sql
    assert f"- {refresh.PLAYED_GRACE_HOURS} * 3600" in sql
    assert f"- {refresh.OVERDUE_LOOKBACK_DAYS} * 86400" not in sql
    assert "PARTITION BY league, season, game_id ORDER BY _ingested_at DESC" in sql
    assert sql.index("rn = 1") < sql.index("<> 'finished'")
    import sqlglot

    sqlglot.parse_one(sql, read="trino")


@pytest.mark.unit
def test_overdue_chase_keeps_the_known_boundary_when_it_is_deeper(offline):
    offline["calls"]["known"] = {("SS-7", "2627")}
    offline["calls"]["overdue"] = {("SS-7", "2627"): 2_000_000}

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    by_class = _fetch_by_class(offline)
    assert by_class["overdue"]["chase_before"] == {(7, 96518): 1_000_000}


@pytest.mark.unit
def test_a_refused_season_is_named_in_the_report_and_the_run_goes_on(
    offline, monkeypatch
):
    # #1359: the fetcher skips a season the source refused; the report says
    # which one, and the run stays green.
    offline["calls"]["known"] = {("SS-7", "2627")}
    stub_fetch = refresh.fetch_season_schedules

    def fetch(client, targets, raw_store, **kwargs):
        targets = list(targets)
        if targets == [(7, 96518)]:
            kwargs["failures"].append({
                "tournament_id": 7, "season_id": 96518, "status": 403,
                "error": "HTTP 403",
            })
        return stub_fetch(client, targets, raw_store, **kwargs)

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0
    report = json.loads(offline["output"].read_text())
    assert report["status"] == "success"
    assert report["stale_failed_targets"] == [{
        "tournament_id": 7, "season_id": 96518, "status": 403, "error": "HTTP 403",
    }]


@pytest.mark.unit
def test_a_refusal_streak_banks_what_the_walk_paid_for(offline, monkeypatch):
    # Sol #1359 r1: a streak of refusals stops the walk (the cursor stays), but
    # the pages served before it are written, not thrown away (lesson 94).
    from scrapers.sofascore.schedule_refresh import SweepRefusedError

    offline["calls"]["known"] = {("SS-7", "2627")}
    stub_fetch = refresh.fetch_season_schedules

    def fetch(client, targets, raw_store, **kwargs):
        targets = list(targets)
        events, counters, cut = stub_fetch(client, targets, raw_store, **kwargs)
        if targets == [(7, 96518)]:
            assert events
            raise SweepRefusedError(
                "3 season pages in a row refused", status_code=403,
                fetched=events, counters=counters, incomplete=cut,
            )
        return events, counters, cut

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1
    assert offline["calls"]["writes"] and offline["calls"]["writes"][-1]
    cursor = json.loads(offline["cursor"].read_text())
    assert cursor["index"]["stale"] is None
    assert cursor["interrupted_runs"]["stale"] == 1
    report = json.loads(offline["output"].read_text())
    assert "SweepRefusedError" in report["errors"][0]
    assert report["rows_written"] > 0


@pytest.mark.unit
def test_a_refusal_streak_keeps_the_seed_chains_it_never_reached(
    offline, monkeypatch
):
    # Sol #1359 r2: the banked rows made the class "queue safe", which marked
    # the whole retry slice as attempted — a chain the streak cut off before
    # it was visited fell off the queue for good.  Only a tail walk that ran to
    # the end may retire the chains of its slice.
    from scrapers.sofascore.schedule_refresh import SweepRefusedError

    offline["calls"]["known"] = {("SS-7", "2627")}
    offline["incomplete"].write_text(json.dumps({"seasons": [
        [7, 96518, 3, 1_700_000],
    ]}))
    stub_fetch = refresh.fetch_season_schedules

    def fetch(client, targets, raw_store, **kwargs):
        targets = list(targets)
        if kwargs.get("start_pages"):
            events, counters, _ = stub_fetch(
                client, targets, raw_store,
                **{**kwargs, "start_pages": None, "resume_anchors": None},
            )
            assert events
            # Paid pages come back, the queued chain is NOT in ``incomplete``:
            # the streak stopped the walk before it got there.
            raise SweepRefusedError(
                "3 season pages in a row refused", status_code=403,
                fetched=events, counters=counters, incomplete=[],
            )
        return stub_fetch(client, targets, raw_store, **kwargs)

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1
    stored = json.loads(offline["incomplete"].read_text())
    assert [entry[:3] for entry in stored["seasons"]] == [[7, 96518, 3]]


def _real_refusal_sweep(
    offline, monkeypatch, *, completed_prefix=False, overdue=False, status=403,
    interrupt_at=None, interruption=None,
):
    """Exercise real fetch/parse/row conversion with only I/O boundaries fake."""
    import re
    from pathlib import Path
    from scrapers.sofascore import schedule_refresh as real

    root = Path(__file__).resolve().parents[3]
    ids = [1, 2, 3, 4, 5]
    snapshot = {
        "campaign_id": "c", "snapshot_id": "s" * 64,
        "tournaments": [
            {
                "capture_key": f"SS-{i}", "unique_tournament_id": i,
                "metadata_status": "ready",
                "seasons": [{
                    "source_season_id": 100 + i, "start_year": 2026,
                    "canonical_season": "2627", "metadata_status": "pending",
                }],
            }
            for i in ids
        ],
    }
    offline["snapshot"].write_text(json.dumps(snapshot))
    offline["calls"]["known"] = {(f"SS-{i}", "2627") for i in ids}
    if interrupt_at is not None:
        # #2107: the whole slice is ``overdue`` and the contour fails mid-class.
        offline["calls"]["overdue"] = {
            (f"SS-{i}", "2627"): 1_000_000 for i in ids
        }
    elif overdue:
        offline["calls"]["overdue"] = {("SS-1", "2627"): 1_000_000}
    else:
        offline["incomplete"].write_text(json.dumps({
            "seasons": [[i, 100 + i, 3, 1_700_000, 0] for i in ids],
        }))
    fixture = root / "tests/fixtures/sofascore_season_76986_schedule_last_0.json"
    template = json.loads(fixture.read_text())["events"][0]
    visited = []

    class Client(_FakeClient):
        def get_json_bytes(self, path):
            match = re.search(r"unique-tournament/(\d+)/season/(\d+)", path)
            tid, sid = map(int, match.groups())
            visited.append((tid, path))
            if tid == interrupt_at:
                raise interruption
            refused_ids = set() if interrupt_at is not None else {1} if overdue else (
                {2, 3, 4} if completed_prefix else {1, 2, 3}
            )
            if tid in refused_ids:
                raise DiscoveryHTTPError(
                    f"HTTP {status} fixture refusal", status_code=status,
                )
            event = json.loads(json.dumps(template))
            event.update(
                id=tid + 90000, tournament={"uniqueTournament": {"id": tid}},
                season={"id": sid, "name": "2026/27"}, startTimestamp=1_700_000,
            )
            payload = {"events": [event], "hasNextPage": False}
            return json.dumps(payload).encode(), payload
    monkeypatch.setattr(refresh, "LeaseBrowserSofaScoreClient", Client)
    monkeypatch.setattr(refresh, "fetch_season_schedules", real.fetch_season_schedules)
    monkeypatch.setattr(refresh, "fetch_season_fixtures", real.fetch_season_fixtures)
    monkeypatch.setattr(
        refresh, "schedule_rows_from_events", real.schedule_rows_from_events,
    )
    return visited


def _contour_failure_report(offline):
    cursor_start = (
        json.loads(offline["cursor"].read_text())["index"]
        if offline["cursor"].exists() else {}
    )
    assert refresh.main(_argv(offline, "--control-url", "http://offline")) == 1
    report = json.loads(offline["output"].read_text())
    cursor = json.loads(offline["cursor"].read_text())
    assert report["status"] == "failed"
    assert cursor["index"].get("overdue") == cursor_start.get("overdue")
    assert cursor["interrupted_runs"]["overdue"] == 1
    written = {
        row["league"] for batch in offline["calls"]["writes"] for row in batch
    }
    return report, written


@pytest.mark.unit
def test_a_gateway_failure_mid_class_banks_the_seasons_already_read(
    offline, monkeypatch
):
    # #2107 (01.11): the lease meter timed out after 41 paid ``overdue``
    # pages; the run wrote nothing.  The seasons read whole go to Bronze and
    # into ``visits``, the step still fails and the cursor stays.
    _real_refusal_sweep(
        offline, monkeypatch, interrupt_at=3,
        interruption=DiscoveryError(
            "SofaScore discovery lease meter unavailable: Read timed out"
        ),
    )
    report, written = _contour_failure_report(offline)
    assert report["errors"][0].startswith(
        "SweepRefusedError: sweep interrupted: SofaScore discovery lease meter"
    )
    assert report["overdue_rows"] > 0 and report["rows_written"] > 0
    assert written == {"SS-1", "SS-2"}
    visits = json.dumps(report["visits"])
    assert "SS-1" in visits and "SS-2" in visits and "SS-3" not in visits


@pytest.mark.unit
def test_a_gateway_failure_on_the_first_request_still_fails_with_nothing(
    offline, monkeypatch
):
    # #2107 (02.11): twelve leases without a working exit, nothing navigated.
    _real_refusal_sweep(
        offline, monkeypatch, interrupt_at=1,
        interruption=DiscoveryHTTPError("lease has no exit", status_code=None),
    )
    report, written = _contour_failure_report(offline)
    assert report["rows_written"] == 0 and written == set()


@pytest.mark.unit
def test_three_refused_retries_age_without_rows(offline, monkeypatch):
    _real_refusal_sweep(offline, monkeypatch)
    assert refresh.main(_argv(offline, "--control-url", "http://offline")) == 1
    queue = json.loads(offline["incomplete"].read_text())["seasons"]
    assert [row[4] for row in queue] == [1, 1, 1, 0, 0]


@pytest.mark.unit
def test_completed_prefix_retires_and_unvisited_tail_survives(offline, monkeypatch):
    _real_refusal_sweep(offline, monkeypatch, completed_prefix=True)
    assert refresh.main(_argv(offline, "--control-url", "http://offline")) == 1
    queue = json.loads(offline["incomplete"].read_text())["seasons"]
    assert [row[0] for row in queue] == [2, 3, 4, 5]
    assert [row[4] for row in queue] == [1, 1, 1, 0]


@pytest.mark.unit
def test_actual_overdue_http403_is_recorded_and_later_class_writes(offline, monkeypatch):
    visited = _real_refusal_sweep(offline, monkeypatch, overdue=True)
    assert refresh.main(_argv(offline, "--control-url", "http://offline")) == 0
    report = json.loads(offline["output"].read_text())
    assert report["overdue_failed_targets"][0]["status"] == 403
    assert report["overdue_rows"] == 0
    assert report["stale_rows"] > 0
    written_leagues = {
        row["league"] for batch in offline["calls"]["writes"] for row in batch
    }
    assert written_leagues == {"SS-2", "SS-3", "SS-4", "SS-5"}
    assert any(tid == 5 for tid, _ in visited)


@pytest.mark.unit
def test_repeated_refusal_streak_abandons_the_attempted_retries(offline, monkeypatch):
    _real_refusal_sweep(offline, monkeypatch)
    # All selected retry targets refuse, so seed commits no rows each round.
    initial = [[i, 100 + i, 3, 1_700_000, 0] for i in (1, 2, 3)]
    offline["incomplete"].write_text(json.dumps({"seasons": initial}))
    for attempt in range(1, refresh.MAX_CHAIN_ATTEMPTS + 1):
        assert refresh.main(_argv(offline, "--control-url", "http://offline")) == 1
        queue = json.loads(offline["incomplete"].read_text())["seasons"]
        if attempt < refresh.MAX_CHAIN_ATTEMPTS:
            assert [row[4] for row in queue] == [attempt] * 3
        else:
            assert queue == []
            report = json.loads(offline["output"].read_text())
            assert report["abandoned_chains"] == [row[:4] for row in initial]


@pytest.mark.unit
@pytest.mark.parametrize("status", [407, 409, 429, 500, 502, 503])
def test_infrastructure_error_keeps_all_retry_chains(offline, monkeypatch, status):
    visited = _real_refusal_sweep(
        offline, monkeypatch, completed_prefix=True, status=status,
    )
    initial = json.loads(offline["incomplete"].read_text())["seasons"]
    assert refresh.main(_argv(offline, "--control-url", "http://offline")) == 1
    # #2107: chain 1 was read whole before the failure and is banked, so it
    # retires; the chain the failure cut and the unread tail are kept unaged.
    assert json.loads(offline["incomplete"].read_text())["seasons"] == initial[1:]
    report = json.loads(offline["output"].read_text())
    assert any(f"HTTP {status}" in error for error in report["errors"])
    assert "seed_failed_targets" not in report
    assert [tid for tid, _ in visited] == [1, 2]


@pytest.mark.unit
def test_refusal_streak_with_uncommitted_rows_keeps_all_retries(offline, monkeypatch):
    _real_refusal_sweep(offline, monkeypatch, completed_prefix=True)
    initial = json.loads(offline["incomplete"].read_text())["seasons"]

    def reject(events, *_args):
        if events:
            raise SofaScoreDQViolation("bronze.sofascore_schedule gate failed")
        return [], {}

    monkeypatch.setattr(refresh, "schedule_rows_from_events", reject)
    assert refresh.main(_argv(offline, "--control-url", "http://offline")) == 1
    assert json.loads(offline["incomplete"].read_text())["seasons"] == initial
    assert offline["calls"]["writes"] == []


@pytest.mark.parametrize("status", ["notstarted", "inprogress", "interrupted"])
def test_old_status_debt_uses_latest_natural_key(monkeypatch, tmp_path, status):
    import time
    from datetime import datetime, timedelta, timezone
    import pandas as pd
    pytest.importorskip("pyiceberg")
    from pyiceberg.catalog.sql import SqlCatalog
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
    from scrapers.sofascore import iceberg_writer
    from scrapers.sofascore.scraper import SofaScoreScraper

    monkeypatch.delenv("SOFASCORE_BRONZE_WRITER", raising=False)
    monkeypatch.setenv("SOFASCORE_WRITER_LOCK", "0")
    monkeypatch.setattr(
        refresh,
        "_trino_rows",
        lambda _sql: (_ for _ in ()).throw(AssertionError("Trino must not be called")),
    )
    warehouse = tmp_path / "warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "catalog.db"
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=lambda: SqlCatalog(
            "old_debt_latest_nk_test",
            uri=f"sqlite:///{db_path}",
            warehouse=warehouse.as_uri(),
        )
    )
    monkeypatch.setattr(
        iceberg_writer,
        "get_sofascore_pyiceberg_writer",
        lambda **kwargs: pywriter,
    )

    now = int(time.time())
    season = str(datetime.now(timezone.utc).year)
    t1 = datetime(2026, 8, 1, 10, 0, 0)
    t2 = t1 + timedelta(hours=1)
    writer = SofaScoreScraper(leagues=["ENG-Premier League"], seasons=[2025])._iceberg_writer
    # Append two historical snapshots of SS-8 game 2 (stale nonterminal t1, then finished t2)
    writer.write_dataframe(
        df=pd.DataFrame(
            [
                {
                    "league": "SS-7",
                    "season": season,
                    "game_id": 1,
                    "start_timestamp": float(now - 20 * 86400),
                    "status_type": status,
                    "_ingested_at": t1,
                },
                {
                    "league": "SS-8",
                    "season": season,
                    "game_id": 2,
                    "start_timestamp": float(now - 20 * 86400),
                    "status_type": status,
                    "_ingested_at": t1,
                },
                {
                    "league": "SS-9",
                    "season": season,
                    "game_id": 3,
                    "start_timestamp": float(now - 20 * 86400),
                    "status_type": "canceled",
                    "_ingested_at": t1,
                },
                {
                    "league": "SS-10",
                    "season": season,
                    "game_id": 4,
                    "start_timestamp": float(now - 20 * 86400),
                    "status_type": "postponed",
                    "_ingested_at": t1,
                },
                {
                    "league": "SS-11",
                    "season": "1920",
                    "game_id": 5,
                    "start_timestamp": float(now - 20 * 86400),
                    "status_type": status,
                    "_ingested_at": t1,
                },
            ]
        ),
        database="bronze",
        table="sofascore_schedule",
        partition_spec=[("league", "identity"), ("season", "identity")],
        add_metadata=False,
    )
    writer.write_dataframe(
        df=pd.DataFrame(
            [
                {
                    "league": "SS-8",
                    "season": season,
                    "game_id": 2,
                    "start_timestamp": float(now - 20 * 86400),
                    "status_type": "finished",
                    "_ingested_at": t2,
                }
            ]
        ),
        database="bronze",
        table="sofascore_schedule",
        partition_spec=[("league", "identity"), ("season", "identity")],
        add_metadata=False,
    )

    assert refresh.overdue_partitions() == {("SS-7", season): now - 20 * 86400}
    assert refresh.overdue_partitions(recent=True) == {}


def test_old_debt_second_season_chases_and_resumes_under_budget(offline, monkeypatch):
    import re
    from pathlib import Path
    from scrapers.sofascore import schedule_refresh as real

    calls = offline["calls"]
    calls.update(known={("SS-7", "2526"), ("SS-23", "2627")},
                 due={("SS-23", "2627")},
                 overdue={("SS-7", "2526"): 100_000}, recent_debt={})
    template = json.loads((Path("tests/fixtures") /
                          "sofascore_season_76986_schedule_last_0.json").read_text())["events"][0]
    visited = []

    class Client(_FakeClient):
        def get_json_bytes(self, path):
            tid, sid = map(int, re.search(r"unique-tournament/(\d+)/season/(\d+)", path).groups())
            page = int(path.rsplit("/", 1)[1])
            visited.append((tid, sid, page))
            event = json.loads(json.dumps(template))
            event.update(id=tid * 1000 + sid + page,
                         tournament={"uniqueTournament": {"id": tid}}, season={"id": sid},
                         startTimestamp=1_000_000 - page * 500_000)
            payload = {"events": [event], "hasNextPage": sid == 76953 and page < 2}
            return json.dumps(payload).encode(), payload

    monkeypatch.setattr(refresh, "LeaseBrowserSofaScoreClient", Client)
    monkeypatch.setattr(refresh, "fetch_season_schedules", real.fetch_season_schedules)
    for sweep in range(3):
        visited.clear()
        assert refresh.main(_argv(offline, "--control-url", "http://offline",
                                  "--page-budget", "24", "--chase-pages", "1",
                                  "--seed-pages", "1", "--max-seed", "1")) == 0
        report = json.loads(offline["output"].read_text())
        assert report["planned_pages"] <= 24
        assert report["status_debt_uncovered_partitions"] == []
        assert (23, 88001, 0) in visited  # Fresh traffic still runs every time.
        if sweep == 0:
            assert report["backlog_targets"] == 1
            assert json.loads(offline["incomplete"].read_text())["seasons"][0][:3] == [7, 76953, 1]
        if sweep == 2:
            assert (7, 76953, 2) in visited
            assert not json.loads(offline["incomplete"].read_text())["seasons"]


def test_backlog_rotates_without_spending_fresh_or_resume_reserve():
    targets = [_target(i, i, f"SS-{i}", "2627") for i in range(1, 6)]
    debt = {target.partition for target in targets[1:]}
    limits = refresh.budget_class_limits(
        {"overdue": 1, "due": 1, "backlog": 4}, page_budget=30,
        chase_pages=1, seed_pages=1, max_due=1, max_stale=1, max_seed=1,
    )
    assert limits["overdue"] == limits["due"] == limits["seed"] == limits["backlog"] == 1
    cursors = {}
    seen = set()
    for _ in range(4):
        plan, cursors, _ = refresh.plan_sweep(
            targets, set(debt), set(), cursors, 1, 0, 0,
            overdue=debt | {targets[0].partition}, max_overdue=1,
            backlog=debt, max_backlog=limits["backlog"],
        )
        assert plan["overdue"] == [targets[0]]
        seen.update(target.pair for target in plan["backlog"])
    assert seen == {target.pair for target in targets[1:]}


def test_queued_debt_retains_a_slot_when_fresh_traffic_fills_budget(offline, monkeypatch):
    calls = offline["calls"]
    targets = [_target(i, i, f"SS-{i}", "2627") for i in range(1, 20)]
    monkeypatch.setattr(refresh, "current_season_targets", lambda *_, **__: targets)
    calls.update(known={target.partition for target in targets},
                 overdue={targets[0].partition: 1}, recent_debt={},
                 truncate={targets[0].pair}, truncate_at=2)
    argv = _argv(offline, "--control-url", "http://offline", "--page-budget", "24",
                 "--chase-pages", "1", "--seed-pages", "1", "--max-seed", "1")
    assert refresh.main(argv) == 0
    calls["overdue"].update({target.partition: 1_000_000 for target in targets[1:]})
    calls["recent_debt"] = {target.partition: 1_000_000 for target in targets[1:]}
    for page in (3, 4, 5):
        calls["truncate_at"] = page
        assert refresh.main(argv) == 0
        report = json.loads(offline["output"].read_text())
        assert report["class_members"]["backlog"] == 0  # All old debt is pinned.
        assert report["retry_targets"] == 1
        assert report["planned_pages"] <= 24
        assert json.loads(offline["incomplete"].read_text())["seasons"][0][2] == page


def test_pinned_mixed_debt_refreshes_head_without_rewinding_queue(offline, monkeypatch):
    calls = offline["calls"]
    calls.update(known={("SS-7", "2627")}, overdue={("SS-7", "2627"): 100},
                 recent_debt={("SS-7", "2627"): 900_000}, truncate={(7, 96518)},
                 truncate_at=2)
    offline["incomplete"].write_text(json.dumps({
        "seasons": [[7, 96518, 7, 500_000, 0]],
    }))
    stub_fetch = refresh.fetch_season_schedules

    def fetch(client, targets, raw_store, **kwargs):
        if kwargs.get("start_pages"):
            raise RuntimeError("continuation transport failed")
        return stub_fetch(client, targets, raw_store, **kwargs)

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)
    assert refresh.main(_argv(offline, "--control-url", "http://offline")) == 1
    head = calls["fetch"][0]
    assert head["targets"] == [(7, 96518)]
    assert head["chase_before"] == {(7, 96518): 899_999}
    queue = json.loads(offline["incomplete"].read_text())["seasons"]
    # A successful head revisit cannot rewind page 7 to page 2, even when
    # the subsequent seed continuation fails before collecting anything.
    assert queue == [[7, 96518, 7, 500_000, 0]]


def test_fresh_overdue_continuation_survives_beside_deep_queue(offline, monkeypatch):
    pair = (7, 96518)
    calls = offline["calls"]
    calls.update(known={("SS-7", "2627")}, overdue={("SS-7", "2627"): 100},
                 recent_debt={("SS-7", "2627"): 900_000}, truncate={pair},
                 truncate_at=3)
    offline["incomplete"].write_text(json.dumps({
        "seasons": [[*pair, 7, 500_000, 0]],
    }))
    stub_fetch = refresh.fetch_season_schedules

    def fetch(client, targets, raw_store, **kwargs):
        if kwargs.get("start_pages"):
            raise RuntimeError("continuation transport failed")
        return stub_fetch(client, targets, raw_store, **kwargs)

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)
    assert refresh.main(_argv(offline, "--control-url", "http://offline")) == 1
    saved = json.loads(offline["incomplete"].read_text())
    assert saved["seasons"] == [[*pair, 7, 500_000, 0]]
    assert saved.get("fresh_seasons") == [[*pair, 3, 1_700_000, 0]]

    # The next run reaches page 3 through the fresh queue, before page 7.
    calls["truncate"].clear()
    calls["fetch"].clear()
    monkeypatch.setattr(refresh, "fetch_season_schedules", stub_fetch)
    assert refresh.main(_argv(offline, "--control-url", "http://offline")) == 0
    seed = next(call for call in calls["fetch"] if call["start_pages"])
    assert seed["start_pages"] == {pair: 3}
    saved = json.loads(offline["incomplete"].read_text())
    assert saved["seasons"] == [[*pair, 7, 500_000, 0]]
    assert saved["fresh_seasons"] == []
    calls["fetch"].clear()
    calls["overdue"].clear()
    calls["recent_debt"].clear()
    assert refresh.main(_argv(offline, "--control-url", "http://offline")) == 0
    seed = next(call for call in calls["fetch"] if call["start_pages"])
    assert seed["start_pages"] == {pair: 7}


@pytest.mark.unit
def test_main_sweeps_the_daily_registry_leagues(offline, monkeypatch):
    # #1370: the daily leagues join the sweep under the same campaign snapshot.
    from scrapers.sofascore.all_mens_campaign import with_registry_refresh

    monkeypatch.setattr(refresh, "with_registry_refresh", with_registry_refresh)
    seen = []
    real = refresh.current_season_targets
    monkeypatch.setattr(
        refresh, "current_season_targets",
        lambda snapshot, *a, **k: seen.append(snapshot) or real(snapshot, *a, **k),
    )

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    keys = {row["capture_key"] for row in seen[0]["tournaments"]}
    assert {"SS-8", "SS-16", "SS-17", "SS-34", "SS-35", "SS-203"} <= keys
    assert seen[0]["campaign_id"] == SNAPSHOT["campaign_id"]


def _fetched(pair, target_id, fetched_at, start):
    from scrapers.sofascore.raw_store import RawPayloadRecord
    from scrapers.sofascore.schedule_refresh import FetchedEvent

    raw = RawPayloadRecord(
        manifest_version="1", source="sofascore",
        source_tournament_id=str(pair[0]), source_season_id=str(pair[1]),
        target_type="t", target_id=target_id, endpoint="e", freshness_key="f",
        request_url="u", http_status=200, response_headers={}, content_type=None,
        content_hash="h", hash_algorithm="sha256", blob_key="b", compression="none",
        fetched_at=fetched_at, fetcher_version="v", decoded_bytes=1, encoded_bytes=1,
    )
    return FetchedEvent(event={"id": start, "startTimestamp": start}, raw=raw)


def _visit_events(offline, monkeypatch):
    # The due class reads two tail pages of SS-7 and only the calendar of SS-23.
    offline["calls"]["known"] = {("SS-7", "2627"), ("SS-23", "2627")}
    offline["calls"]["due"] = {("SS-7", "2627"), ("SS-23", "2627")}
    stub = refresh.fetch_season_schedules

    def fetch(client, targets, raw_store, **kwargs):
        events, counters, cut_short = stub(client, targets, raw_store, **kwargs)
        if list(targets) == [(7, 96518), (23, 88001)]:
            events = [
                _fetched((7, 96518), "last-0", "2026-11-02T08:41:05Z", 300),
                _fetched((7, 96518), "last-1", "2026-11-02T08:41:03Z", 200),
                _fetched((23, 88001), "next-0", "2026-11-02T08:41:00Z", 100),
            ]
        return events, counters, cut_short

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)


@pytest.mark.unit
def test_report_lists_banked_visits_per_partition(offline, monkeypatch):
    # #2094: when each partition's tail pages were read, how deep, and how far
    # back they reached — the evidence for "who was late with a match".
    _visit_events(offline, monkeypatch)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    report = json.loads(offline["output"].read_text())
    assert report["visits"] == {
        "SS-7": {"2627": ["2026-11-02T08:41:03Z", 2, 200]},
    }


@pytest.mark.unit
def test_visits_are_not_reported_for_a_class_whose_rows_were_not_written(
    offline, monkeypatch,
):
    # A page the source served but Bronze never got would read as the source
    # being late, so an unwritten class reports no visit.
    _visit_events(offline, monkeypatch)
    real = refresh.schedule_rows_from_events

    def refuse(events, snapshot, exclude):
        if any(hasattr(item, "raw") for item in events):
            raise ScheduleSweepError("events of this slice broke the contract")
        return real(events, snapshot, exclude)

    monkeypatch.setattr(refresh, "schedule_rows_from_events", refuse)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 1

    report = json.loads(offline["output"].read_text())
    assert "visits" not in report


@pytest.mark.unit
def test_a_visit_covers_only_the_unbroken_chain_from_the_head_page(offline, monkeypatch):
    # Review r1 #1: a resumed chain starts deep (last-6), so its old kick-offs
    # say nothing about the head page.  Only last-0, last-1, ... in a row prove
    # that a match newer than their oldest kick-off was not served.
    _visit_events(offline, monkeypatch)
    stub = refresh.fetch_season_schedules

    def fetch(client, targets, raw_store, **kwargs):
        events, counters, cut_short = stub(client, targets, raw_store, **kwargs)
        if list(targets) == [(7, 96518), (23, 88001)]:
            events = [
                _fetched((7, 96518), "last-0", "2026-11-02T08:41:03Z", 300),
                _fetched((7, 96518), "last-2", "2026-11-02T08:41:04Z", 100),
                _fetched((23, 88001), "last-6", "2026-11-02T08:41:05Z", 50),
            ]
        return events, counters, cut_short

    monkeypatch.setattr(refresh, "fetch_season_schedules", fetch)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    report = json.loads(offline["output"].read_text())
    assert report["visits"] == {
        "SS-7": {"2627": ["2026-11-02T08:41:03Z", 1, 300]},
        "SS-23": {"2627": ["2026-11-02T08:41:05Z", 0, None]},
    }


@pytest.mark.unit
def test_a_partition_of_two_source_seasons_proves_no_coverage(offline, monkeypatch):
    # Review r1 #2: SS-155/2025-like partitions hold two source seasons; a
    # visit to one of them says nothing about a match of the other.
    snapshot = json.loads(offline["snapshot"].read_text())
    snapshot["tournaments"][0]["seasons"].append(
        {"source_season_id": 96000, "start_year": 2025,
         "canonical_season": "2627", "metadata_status": "ready"},
    )
    offline["snapshot"].write_text(json.dumps(snapshot))
    _visit_events(offline, monkeypatch)

    assert refresh.main(_argv(offline, "--control-url", "http://gw")) == 0

    report = json.loads(offline["output"].read_text())
    assert report["visits"] == {
        "SS-7": {"2627": ["2026-11-02T08:41:03Z", 2, None]},
    }
