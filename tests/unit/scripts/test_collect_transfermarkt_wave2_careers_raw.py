"""Offline tests for the repository copy of the Wave 2 career raw collector (TM-2)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyarrow import fs as pafs

from dags.scripts import collect_transfermarkt_wave2_careers_raw as collector
from dags.scripts.collect_transfermarkt_wave2_careers_raw import (
    CareerTarget,
    collect_careers_raw,
    load_wave1_done_players,
    load_wave2_targets,
    player_career_requests,
)
from scrapers.transfermarkt.careers_replay import build_wave2_career_plans
from scrapers.transfermarkt.client import SourceStreamPaused
from scrapers.transfermarkt.models import FetchOutcome, FetchStatus
from scrapers.transfermarkt.raw_store import RawResponseStore

pytestmark = pytest.mark.unit

TMAPI = "https://tmapi.transfermarkt.technology"
CEAPI = "https://www.transfermarkt.com/ceapi"


class _Client:
    """Gateway stand-in: archives every answer in a real local raw store."""

    def __init__(self, raw_store: RawResponseStore, handler) -> None:
        self.raw_store = raw_store
        self.handler = handler
        self.calls: list[str] = []
        self.closed = False

    def fetch(self, url, *, as_json, max_attempts, label, context):
        assert (as_json, max_attempts) == (True, 4)
        assert context["scope_id"].startswith("wave2-career-")
        self.calls.append(url)
        result = self.handler(url)
        if isinstance(result, BaseException):
            raise result
        status_code, payload = result
        if status_code == 0:
            return FetchOutcome(status=FetchStatus.RETRY_EXHAUSTED, status_code=None, error="circuit")
        body = json.dumps(payload).encode("utf-8")
        cap = self.raw_store.store_attempt(
            url=url,
            body=body,
            status_code=status_code,
            headers={"content-type": "application/json"},
            fetched_at="2026-12-29T06:00:00+00:00",
            cycle_id=context["cycle_id"],
            scope_id=context["scope_id"],
            endpoint=label,
            attempt=len(self.calls),
        )
        return FetchOutcome(
            status=FetchStatus.OK if status_code == 200 else FetchStatus.BLOCKED,
            value=payload,
            status_code=status_code,
            error=None if status_code == 200 else f"HTTP {status_code}",
            raw_capture_id=cap.capture_id,
        )

    def close(self) -> None:
        self.closed = True


def _run(targets, checkpoint, client, saves=None, **kwargs):
    return collect_careers_raw(
        targets,
        checkpoint,
        client_factory=lambda: client,
        close_client=lambda c: c.close(),
        save_checkpoint=lambda data: (saves if saves is not None else []).append(
            json.loads(json.dumps(data))
        ),
        log=lambda _line: None,
        **kwargs,
    )


def test_player_career_requests_keep_the_wave2_six_endpoint_plan():
    plan = player_career_requests(CareerTarget("1000273", "MLS1", "2026", "2025"))
    assert plan == (
        ("market_value_points", f"{CEAPI}/marketValueDevelopment/graph/1000273"),
        ("transfer_events", f"{CEAPI}/transferHistory/list/1000273"),
        ("player_achievement", f"{TMAPI}/player/1000273/achievement"),
        ("player_injury_history", f"{TMAPI}/player/1000273/injury"),
        ("player_absence_history", f"{TMAPI}/player/1000273/absence"),
        ("national_career", f"{TMAPI}/player/1000273/national-career-history"),
    )
    fenced = player_career_requests(CareerTarget("192279", "GB1", "2627", "2026"))
    assert [label for label, _ in fenced] == [
        "player_achievement",
        "player_injury_history",
        "player_absence_history",
        "national_career",
    ]


def _write(path: Path, payload) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def test_targets_follow_plan_order_skip_wave1_players_and_dedupe(tmp_path):
    wave1, wave2 = tmp_path / "wave1", tmp_path / "wave2"
    _write(wave1 / "wave1-clubs.json", {"by_competition": {"GB1": {"edition_id": "2026", "club_ids": ["631"]}}})
    _write(wave1 / "wave1-squads-checkpoint.json", {"631:2026": {"players": ["8198"]}})
    _write(
        wave2 / "wave2-plan.json",
        {
            "scopes": [
                {"competition_id": "PO1", "edition_id": "2026", "canonical_season": "2627"},
                {"competition_id": "BRA1", "edition_id": "2025", "canonical_season": "2026"},
                {"competition_id": "XX9", "edition_id": "2026", "canonical_season": "2627"},
            ]
        },
    )
    _write(
        wave2 / "wave2-clubs.json",
        {
            "by_competition": {
                "PO1": {"edition_id": "2026", "club_ids": ["294", "720"]},
                "BRA1": {"edition_id": "2025", "club_ids": ["10010"]},
            }
        },
    )
    _write(
        wave2 / "wave2-squads-checkpoint.json",
        {
            "294:2026": {"players": ["8198", "52896"]},
            "720:2026": {"players": ["67144"]},
            "10010:2025": {"players": ["52896", "122155"]},
        },
    )

    targets = load_wave2_targets(wave2, skip_players=load_wave1_done_players(wave1))

    assert targets == [
        CareerTarget("52896", "PO1", "2627", "2026"),
        CareerTarget("67144", "PO1", "2627", "2026"),
        CareerTarget("122155", "BRA1", "2026", "2025"),
    ]


def test_waf_202_stops_the_run_at_once_and_the_next_run_resumes(tmp_path):
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    targets = [
        CareerTarget("1000273", "MLS1", "2026", "2025"),
        CareerTarget("52896", "BRA1", "2026", "2025"),
        CareerTarget("122155", "BRA1", "2026", "2025"),
    ]
    waf_url = f"{TMAPI}/player/52896/achievement"

    def waf_on_second_player(url):
        return (202, {"challenge": "aws-waf"}) if url == waf_url else (200, {"data": []})

    checkpoint: dict = {}
    saves: list = []
    first_client = _Client(raw_store, waf_on_second_player)
    first = _run(targets, checkpoint, first_client, saves=saves)

    assert first.stopped_reason == "challenge_stop: 202 HTTP 202"
    assert first.players_completed_run == 1
    assert first_client.calls[-1] == waf_url and len(first_client.calls) == 9
    assert first_client.closed
    assert checkpoint["1000273"]["complete"] is True
    partial = saves[-1]["52896"]
    assert partial["complete"] is False
    assert sorted(meta["label"] for meta in partial["captures"].values()) == [
        "market_value_points",
        "transfer_events",
    ]
    assert "122155" not in checkpoint

    second_client = _Client(raw_store, lambda _url: (200, {"data": []}))
    second = _run(targets, checkpoint, second_client)

    assert second.stopped_reason is None
    assert second.complete_total == 3
    assert len(second_client.calls) == 4 + 6
    assert not any("1000273" in url for url in second_client.calls)
    plans = {p.player_id: p for p in build_wave2_career_plans(checkpoint)}
    assert sorted(plans) == ["1000273", "122155", "52896"]
    assert len(plans["52896"].captures) == 6
    assert plans["52896"].scope_id == "wave2-career-BRA1-52896"


def test_transport_stop_saves_partial_player_without_marking_it_complete(tmp_path):
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    targets = [CareerTarget("52896", "BRA1", "2026", "2025")]

    def pause_after_first(url):
        if url.endswith("/transferHistory/list/52896"):
            return SourceStreamPaused(1798000000.0)
        return (200, {"data": []})

    checkpoint: dict = {}
    summary = _run(targets, checkpoint, _Client(raw_store, pause_after_first))

    assert summary.stopped_reason.startswith("stop_signal: SourceStreamPaused")
    assert checkpoint["52896"]["complete"] is False
    assert len(checkpoint["52896"]["captures"]) == 1


def test_failed_fetch_without_capture_stays_incomplete_and_run_continues(tmp_path):
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    targets = [
        CareerTarget("52896", "BRA1", "2026", "2025"),
        CareerTarget("122155", "BRA1", "2026", "2025"),
    ]

    def circuit_on_national(url):
        return (0, None) if url == f"{TMAPI}/player/52896/national-career-history" else (200, {"data": []})

    checkpoint: dict = {}
    summary = _run(targets, checkpoint, _Client(raw_store, circuit_on_national))

    assert summary.stopped_reason is None
    assert checkpoint["52896"]["complete"] is False
    assert checkpoint["52896"]["last_error"].startswith("national_career: retry_exhausted")
    assert checkpoint["122155"]["complete"] is True


def test_max_players_bounds_the_run_and_signal_stop_is_honoured(tmp_path):
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    targets = [CareerTarget(pid, "BRA1", "2026", "2025") for pid in ("52896", "122155", "67144")]
    client = _Client(raw_store, lambda _url: (200, {"data": []}))

    bounded = _run(targets, {}, client, max_players=1)
    assert (bounded.players_attempted, bounded.stopped_reason) == (1, None)

    stopped = _run(targets, {}, _Client(raw_store, lambda _url: (200, {"data": []})), stop_requested=lambda: True)
    assert (stopped.players_attempted, stopped.stopped_reason) == (0, "signal_stop")


def test_cli_collect_requires_transport_permission_and_plan_is_offline(tmp_path, capsys):
    wave1, wave2 = tmp_path / "wave1", tmp_path / "wave2"
    _write(wave1 / "wave1-clubs.json", {"by_competition": {}})
    _write(wave1 / "wave1-squads-checkpoint.json", {})
    _write(wave2 / "wave2-plan.json", {"scopes": [{"competition_id": "BRA1", "edition_id": "2025", "canonical_season": "2026"}]})
    _write(wave2 / "wave2-clubs.json", {"by_competition": {"BRA1": {"edition_id": "2025", "club_ids": ["10010"]}}})
    _write(wave2 / "wave2-squads-checkpoint.json", {"10010:2025": {"players": ["52896", "122155"]}})
    _write(wave2 / collector.CHECKPOINT_FILE, {"52896": {"complete": True}})
    common = ["--wave2-dir", str(wave2), "--wave1-dir", str(wave1)]

    assert collector.main(["collect", *common]) == 2
    assert collector.main(["plan", *common]) == 0
    assert json.loads(capsys.readouterr().out.strip().splitlines()[-1]) == {
        "complete": 1,
        "remaining": 1,
        "targets_total": 2,
    }


@pytest.mark.parametrize("web_failure", ["pause", "waf_202"])
def test_dual_lane_keeps_tmapi_running_when_web_stops_and_resumes_only_ceapi(tmp_path, web_failure):
    raw_store = RawResponseStore(pafs.LocalFileSystem(), str(tmp_path / "raw"))
    targets = [
        CareerTarget("1000273", "MLS1", "2026", "2025"),
        CareerTarget("52896", "BRA1", "2026", "2025"),
        CareerTarget("122155", "BRA1", "2026", "2025"),
    ]
    tmapi_client = _Client(raw_store, lambda _url: (200, {"data": []}))

    def failing_web(url):
        if web_failure == "pause":
            return SourceStreamPaused(1798000000.0)
        return (202, {"challenge": "aws-waf"})

    web_client = _Client(raw_store, failing_web)
    checkpoint_path = tmp_path / "wave2-compact.json"
    checkpoint: dict = {}

    first = collect_careers_raw(
        targets,
        checkpoint,
        tmapi_client_factory=lambda: tmapi_client,
        web_client_factory=lambda: web_client,
        close_client=lambda c: c.close(),
        save_checkpoint=lambda data: collector._save_compact_checkpoint(checkpoint_path, data),
        log=lambda _line: None,
    )

    assert first.tmapi_stopped_reason is None
    assert first.web_stopped_reason is not None
    assert first.tmapi_captures_run == 12
    assert first.web_captures_run == 0
    assert len(tmapi_client.calls) == 12
    assert all(collector.is_tmapi_url(u) for u in tmapi_client.calls)
    assert len(web_client.calls) == 1
    assert not collector.is_tmapi_url(web_client.calls[0])
    assert tmapi_client.closed and web_client.closed
    raw_text = checkpoint_path.read_text(encoding="utf-8")
    assert "\n" not in raw_text  # compact single-line JSON

    # Second run resumes ONLY the missing 6 ceapi URLs (0 duplicate tmapi requests).
    tmapi_2 = _Client(raw_store, lambda _url: (200, {"data": []}))
    web_2 = _Client(raw_store, lambda _url: (200, {"data": []}))
    second = collect_careers_raw(
        targets,
        json.loads(raw_text),
        tmapi_client_factory=lambda: tmapi_2,
        web_client_factory=lambda: web_2,
        close_client=lambda c: c.close(),
        save_checkpoint=lambda data: collector._save_compact_checkpoint(checkpoint_path, data),
        log=lambda _line: None,
    )
    assert second.stopped_reason is None
    assert second.complete_total == 3
    assert tmapi_2.calls == []
    assert len(web_2.calls) == 6
    assert all(not collector.is_tmapi_url(u) for u in web_2.calls)
