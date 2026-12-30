"""Offline history queue, leases and bounded execution regressions (#1480)."""
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from scrapers.whoscored import history, history_state as state
from scrapers.whoscored.catalog import CatalogCompetition, CatalogSeason, WhoScoredCatalog
from scrapers.whoscored.domain import WhoScoredScope
from scrapers.whoscored.parsers import PARSER_VERSION
from scrapers.whoscored.raw_store import profile_page_target
from scrapers.whoscored.repository import WhoScoredRepository
from scrapers.whoscored.service import WhoScoredIngestService
from scrapers.whoscored.transport import TransportBudgets, TransportResponse, TransportRoute

NOW = datetime(2026, 10, 27, tzinfo=timezone.utc)


def season(league="ENG-Premier League", label="2526", source=100):
    return CatalogSeason(WhoScoredScope(league, label, "split_year"),
                         source_season_id=source, stage_ids=(1,), end=date(2026, 6, 1))


def catalog(*competitions):
    return WhoScoredCatalog(tuple(CatalogCompetition(league, tuple(seasons), True,
                                tournament_id=tid) for league, tid, seasons in competitions))


def coverage(**changes):
    result = dict(schedule_ready=True, closeable=100, closed=0, unknown_stages=0, closed_day=0, stage_ids=(1,))
    result.update(changes)
    return result


def test_wave_order_source_ids_and_calendar_gap():
    eng = [season(label=s, source=i) for s, i in
           [("2627", 400), ("2526", 300), ("2425", 200), ("1516", 100), ("1415", 90)]]
    mls = [CatalogSeason(WhoScoredScope("MLS", s, "single_year"), source_season_id=i)
           for s, i in [("2026", 450), ("2025", 350), ("2024", 250)]]
    queued = state.queue(catalog(("ENG-Premier League", 2, eng), ("MLS", 85, mls)), today=NOW.date())
    assert [s["season"].scope.season_id for s in queued if s["wave"] == 1] == ["2627", "2526", "2026", "2025"]
    assert [s["season"].scope.season_id for s in queued if s["wave"] == 2] == ["2425", "1516", "2024"]
    assert all(s["wave"] in {1, 2} for s in queued)


@pytest.mark.parametrize(("label", "fmt", "source_label", "start", "allowed"), [
    ("2014", "single_year", None, None, False),
    ("2015", "single_year", None, None, True),
    ("1415", "split_year", None, None, False),
    ("1415", "split_year", "2014/2015", date(2015, 1, 8), False),
    ("1516-split-ws7", "split_year", None, None, True),
    ("9899", "split_year", None, None, False),
    ("1516-split-ws7", "split_year", "1915/1916", None, False),
    ("1416", "multi_year", "2014/2016", None, False),
    ("1517", "multi_year", "2015/2017", None, True),
    ("1516", "split_year", None, date(1915, 8, 1), False),
])
def test_sparse_catalog_respects_oldest_history_season(label, fmt, source_label, start, allowed):
    league = "ENG-Premier League"
    candidate = CatalogSeason(WhoScoredScope(league, label, fmt), source_season_id=7,
                              source_label=source_label, start=start)
    scopes = state.queue(catalog((league, 2, [candidate])), today=NOW.date())
    assert [item["key"] for item in scopes] == ([candidate.scope.spec] if allowed else [])


@pytest.mark.parametrize(("source_label", "start", "end", "allowed"), [
    (None, None, date(1916, 6, 1), False),
    ("2015/16", date(2014, 12, 20), date(2016, 6, 1), True),
    (None, date(2014, 12, 20), date(2016, 6, 1), True),
    ("2015/16", None, date(1916, 6, 1), False),
])
def test_history_boundary_uses_nominal_season_and_catalog_dates(source_label, start, end, allowed):
    league = "ENG-Premier League"
    candidate = CatalogSeason(WhoScoredScope(league, "1516", "split_year"), source_season_id=7,
                              source_label=source_label, start=start, end=end)
    scopes = state.queue(catalog((league, 2, [candidate])), today=NOW.date())
    assert bool(scopes) is allowed


def test_historical_season_with_high_source_id_does_not_take_a_recent_slot():
    seasons = [season(label=label, source=source_id) for label, source_id in
               [("1415", 100), ("2324", 90), ("2223", 80)]]
    queue = state.queue(catalog((seasons[0].scope.competition_id, 2, seasons)), today=NOW.date())
    assert [(item["season"].scope.season_id, item["wave"]) for item in queue] == [
        ("2324", 1), ("2223", 1),
    ]


@pytest.mark.parametrize("changes, ready", [
    ({"closed": 99}, True), ({"closed": 98}, False),
    ({"closed": 100, "unknown_stages": 1}, False),
    ({"closed": 100, "schedule_ready": False}, False),
])
def test_wave_gate_keeps_delayed_retries_and_unknown_stages(changes, ready):
    assert state.first_wave_ready([{"wave": 1, "coverage": coverage(**changes)}]) is ready


def test_atomic_reservation_park_a_work_b_then_retry_a(tmp_path):
    checkpoint = state.HistoryState(tmp_path / "history.sqlite")
    scopes = [{"key": "A"}, {"key": "B"}]
    a, token = checkpoint.reserve(scopes, now=0)
    assert a["key"] == "A"
    second = state.HistoryState(checkpoint.path)
    assert second.reserve(scopes, now=0)[0]["key"] == "B"
    checkpoint.release("A", token, now=1, failed=True, duration=1)
    assert checkpoint.reserve(scopes, now=2) is None
    assert checkpoint.reserve(scopes, now=3601)[0]["key"] == "A"
    with pytest.raises(RuntimeError, match="lease was lost"):
        checkpoint.release("A", token, now=3602, failed=False, duration=1)


def test_crashed_lease_is_parked_before_recovery(tmp_path):
    checkpoint = state.HistoryState(tmp_path / "history.sqlite")
    scopes = [{"key": "A"}, {"key": "B"}]
    checkpoint.reserve(scopes, now=0)
    assert checkpoint.reserve(scopes, now=state.LEASE_SECONDS)[0]["key"] == "B"
    assert checkpoint.reserve(scopes, now=state.LEASE_SECONDS + state.COOLDOWN_SECONDS)[0]["key"] == "A"


def setup_chunk(tmp_path):
    s = season()
    cat = catalog((s.scope.competition_id, 2, [s]))
    repo = MagicMock()
    repo.history_coverage.return_value = {(s.scope.competition_id, s.scope.season_id): coverage()}
    repo.list_match_candidates.return_value = [SimpleNamespace(game_id=1)]
    repo.list_preview_candidates.return_value = []
    repo.list_profile_candidates.return_value = []
    service = MagicMock()
    service.__enter__.return_value = service
    service.sync_matches.return_value = SimpleNamespace(
        attempted=25, metadata={"history_match_ids": list(range(25))})
    service_class = MagicMock(return_value=service)
    checkpoint = state.HistoryState(tmp_path / "history.sqlite")
    kwargs = dict(catalog=cat, repository=repo, checkpoint=checkpoint, service_cls=service_class,
                  enabled=lambda: True, current_running=lambda: False, consume=lambda r: None, now=NOW)
    return kwargs, s, repo, service


def test_chunk_bound_and_reselection_from_journal(tmp_path):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    report = history.run_chunk(**kwargs)
    service.sync_matches.assert_called_once_with(limit=25, lane="history")
    service.sync_previews.assert_not_called()
    repo.list_profile_candidates.assert_called_once_with(scopes=[s.scope], limit=25, once=True)
    assert report["pace"]["alert"] is True
    assert repo.history_coverage.call_count == 2
    # No remembered match IDs or success marker: next chunk queries again.
    kwargs["now"] = datetime(2026, 10, 28, tzinfo=timezone.utc)
    history.run_chunk(**kwargs)
    assert service.sync_matches.call_count == 2


@pytest.mark.parametrize(("has_second_wave", "boundary_due"), [
    (True, False), (False, False), (True, True),
])
def test_history_stops_at_2015_16(tmp_path, monkeypatch, has_second_wave, boundary_due):
    kwargs, _, repo, service = setup_chunk(tmp_path)
    labels = ["2627", "2526"] + (["1516"] if has_second_wave else []) + ["1415"]
    seasons = [season(label=label, source=100 - index) for index, label in enumerate(labels)]
    league = seasons[0].scope.competition_id
    kwargs["catalog"] = catalog((league, 2, seasons))
    repo.history_coverage.return_value = {
        (league, label): coverage(closed=100) for label in labels
        if label != "1415" and not (boundary_due and label == "1516")
    }
    repo.list_match_candidates.return_value = []
    monkeypatch.setattr(history, "final_feeds", lambda *args, **kwargs: True)

    report = history.run_chunk(**kwargs)

    if boundary_due:
        assert report["scope"] == f"{league}=1516"
        assert report["wave"] == 2
        service.sync_schedule.assert_called_once_with()
    else:
        kwargs["service_cls"].assert_not_called()
        assert report["reason"] == "idle"


@pytest.mark.parametrize("candidates, expected, from_repository", [
    ([0, -1, 11, 7], [7, 11], True),
    ([11, 7, 11, 7], [7, 11], False),
    ([True, "9", None, 2.5, 0, -1, 11, 7], [7, 11], False),
    ([0, -1, 50, 50, *range(49, 19, -1)], list(range(26, 51)), False),
    ([0, -1, True, "9", None, 2.5], [], False),
])
def test_history_normalizes_profile_candidates(tmp_path, monkeypatch, candidates, expected,
                                               from_repository):
    kwargs, s, repo, _ = setup_chunk(tmp_path)
    repo.list_match_candidates.return_value = []
    monkeypatch.setattr(history, "final_feeds", lambda *a, **k: True)
    if from_repository:
        # Exercise the real conversion of Trino rows, including nonpositive IDs.
        trino = MagicMock()
        trino.execute_query.return_value = [(value,) for value in candidates]
        candidate_repo = WhoScoredRepository(writer=MagicMock(), trino=trino)
        repo.list_profile_candidates.side_effect = candidate_repo.list_profile_candidates
    else:
        # Defensive cases: SQL normally deduplicates and bounds the result.
        repo.list_profile_candidates.return_value = candidates
    repo.commit_profiles.side_effect = lambda commits: [commit.batch_id for commit in commits]
    transport = MagicMock(budgets=TransportBudgets())
    service = WhoScoredIngestService(
        s, catalog=kwargs["catalog"], repository=repo, transport=transport, raw_store=MagicMock(),
    )
    response = TransportResponse(
        url="offline", content=b"""
        <div><span class="info-label">Name: </span>Test Player</div>
        <div><span class="info-label">Positions: </span>Defender</div>
        <script>var currentParticipations = [{
          tournamentId:1,seasonId:2,stageId:3,teamId:1219,
          teamName:'Test',position:{displayName:'DC'}
        }];</script>
        """, status_code=200, headers={}, route=TransportRoute.DIRECT_HTTP,
        wire_bytes=100, sha256="a" * 64,
    )

    def fetch(target, *, validator, **options):
        assert validator(response)
        return response, "s3://offline/profile.html"

    monkeypatch.setattr(service, "_fetch", MagicMock(side_effect=fetch))
    kwargs["service_cls"] = MagicMock(return_value=service)
    consumed = []
    kwargs["consume"] = consumed.append

    report = history.run_chunk(**kwargs)

    repo.list_profile_candidates.assert_called_once_with(scopes=[s.scope], limit=25, once=True)
    assert kwargs["checkpoint"].parked(now=NOW.timestamp()) == 0
    if expected:
        assert report["did_work"] is True
        assert len(consumed) == 1
        assert consumed[0].status == "success"
        assert consumed[0].attempted == consumed[0].succeeded == len(expected)
        commits = repo.commit_profiles.call_args.args[0]
        assert [commit.player_id for commit in commits] == expected
        assert [call.args[0] for call in service._fetch.call_args_list] == [
            profile_page_target(player_id) for player_id in expected
        ]
        repo.record_profile_failure.assert_not_called()
    else:
        assert report["reason"] == "idle"
        assert consumed == []
        kwargs["service_cls"].assert_not_called()
        repo.commit_profiles.assert_not_called()
        service._fetch.assert_not_called()


def test_missing_schedule_runs_only_schedule(tmp_path):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    repo.history_coverage.return_value = {}
    history.run_chunk(**kwargs)
    service.sync_schedule.assert_called_once_with()
    service.sync_matches.assert_not_called()
    service.sync_stage_feeds.assert_not_called()


@pytest.mark.parametrize("disabled, busy", [(True, False), (False, True)])
def test_disabled_or_current_run_does_not_reserve_or_call_source(tmp_path, disabled, busy):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    kwargs.update(enabled=lambda: not disabled, current_running=lambda: busy)
    assert history.run_chunk(**kwargs)["attempted"] == 0
    repo.history_coverage.assert_not_called()
    service.probe_egress.assert_not_called()


def test_current_run_appears_after_reservation(tmp_path):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    busy = iter([False, True])
    kwargs["current_running"] = lambda: next(busy)
    assert history.run_chunk(**kwargs)["attempted"] == 0
    service.probe_egress.assert_not_called()


def test_failure_parks_scope_and_propagates(tmp_path):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    service.sync_matches.side_effect = RuntimeError("chunk failed")
    with pytest.raises(RuntimeError, match="chunk failed"):
        history.run_chunk(**kwargs)
    assert kwargs["checkpoint"].parked(now=NOW.timestamp()) == 1
    assert history.run_chunk(**kwargs)["reason"] == "idle"


def test_final_feed_snapshot_not_repeated(tmp_path):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    repo.latest_stage_feed_snapshot.return_value = {
        "parser_version": PARSER_VERSION, "feed_policy": history.STAGE_XG_FEED_POLICY,
        "feed_checks": {"1": {"final": True, "checked_at": NOW.isoformat()}},
        "feed_states": {"1:team:xg-teamstats:summary": "present",
                        "1:player:xg-stats:summary": "present"},
    }
    history.run_chunk(**kwargs)
    service.sync_stage_feeds.assert_not_called()
    repo.latest_stage_feed_snapshot.return_value["feed_checks"]["1"]["final"] = False
    kwargs["now"] = datetime(2026, 10, 28, tzinfo=timezone.utc)
    history.run_chunk(**kwargs)
    service.sync_stage_feeds.assert_called_once_with()


def test_pace_alerts_only_with_debt_and_zero_progress():
    scopes = [{"coverage": coverage(closed=100)}]
    assert state.pace(scopes, parked=0)["alert"] is False
    scopes[0]["coverage"] = coverage(closed_day=1)
    assert state.pace(scopes, parked=0)["alert"] is False
    scopes[0]["coverage"] = coverage(schedule_ready=False)
    assert state.pace(scopes, parked=1)["alert"] is True



def test_empty_scopes_do_not_starve_fifth_or_second_wave(tmp_path):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    seasons = [season(league=f"league-{i}") for i in range(6)]
    kwargs["catalog"] = catalog(*[(s.scope.competition_id, 2, [s]) for s in seasons])
    repo.history_coverage.return_value = {(s.scope.competition_id, s.scope.season_id):
                                         coverage(closed=100) for s in seasons}
    repo.list_match_candidates.side_effect = lambda league, *a, **k: [1] if league == "league-5" else []
    repo.latest_stage_feed_snapshot.return_value = {
        "parser_version": PARSER_VERSION, "feed_policy": history.STAGE_XG_FEED_POLICY,
        "feed_checks": {"1": {"final": True, "checked_at": NOW.isoformat()}},
        "feed_states": {"1:team:xg-teamstats:summary": "present",
                        "1:player:xg-stats:summary": "present"},
    }
    result = history.run_chunk(**kwargs)
    assert result["scope"] == "league-5=2526"
    assert kwargs["service_cls"].call_count == 1
    assert repo.list_match_candidates.call_count == 6


def test_preview_backlog_recovers_after_match_already_succeeded(tmp_path):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    repo.list_match_candidates.return_value = []
    repo.list_preview_candidates.return_value = [{"game_id": 7}]
    service.sync_previews.side_effect = RuntimeError("preview failed")
    with pytest.raises(RuntimeError, match="preview failed"):
        history.run_chunk(**kwargs)
    service.sync_previews.side_effect = None
    kwargs["now"] = datetime(2026, 10, 28, tzinfo=timezone.utc)
    history.run_chunk(**kwargs)
    assert service.sync_previews.call_count == 2
    service.sync_previews.assert_called_with(match_ids=[7], historical=True)
    service.sync_matches.assert_not_called()


def test_missing_catalog_stage_blocks_wave_gate(tmp_path):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    repo.history_coverage.return_value = {(s.scope.competition_id, s.scope.season_id):
                                         coverage(closed=100, stage_ids=(2,))}
    scopes = history.inventory(kwargs["catalog"], repo, today=NOW.date())
    assert scopes[0]["coverage"]["unknown_stages"] == 1
    assert scopes[0]["coverage"]["schedule_ready"] is False
    assert state.first_wave_ready(scopes) is False


@pytest.mark.parametrize("fault", ["future", "naive", "missing_time", "missing_feed"])
def test_incomplete_feed_proof_is_not_final(tmp_path, fault):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    snapshot = {"parser_version": PARSER_VERSION, "feed_policy": history.STAGE_XG_FEED_POLICY,
        "feed_checks": {"1": {"final": True, "checked_at": NOW.isoformat()}},
        "feed_states": {"1:team:xg-teamstats:summary": "present",
                        "1:player:xg-stats:summary": "present"}}
    if fault == "future":
        snapshot["feed_checks"]["1"]["checked_at"] = "2027-01-01T00:00:00+00:00"
    elif fault == "naive":
        snapshot["feed_checks"]["1"]["checked_at"] = "2026-01-01T00:00:00"
    elif fault == "missing_time":
        del snapshot["feed_checks"]["1"]["checked_at"]
    else:
        snapshot["feed_states"] = {}
    repo.latest_stage_feed_snapshot.return_value = snapshot
    assert history.final_feeds(repo, s, moment=NOW) is False


def test_v8_final_feed_proof_stays_final_under_the_v9_parser(tmp_path):
    """#1483: v9 changed no stage-feed parsing; no history re-download."""

    kwargs, s, repo, service = setup_chunk(tmp_path)
    repo.latest_stage_feed_snapshot.return_value = {
        "parser_version": "whoscored-parser-v8",
        "feed_policy": history.STAGE_XG_FEED_POLICY,
        "feed_checks": {"1": {"final": True, "checked_at": NOW.isoformat()}},
        "feed_states": {"1:team:xg-teamstats:summary": "present",
                        "1:player:xg-stats:summary": "present"},
    }
    assert history.final_feeds(repo, s, moment=NOW) is True
    repo.latest_stage_feed_snapshot.return_value["parser_version"] = "whoscored-parser-v7"
    assert history.final_feeds(repo, s, moment=NOW) is False


def test_future_season_is_not_in_first_wave():
    from dataclasses import replace
    future = replace(season(label="2728", source=999), start=date(2027, 7, 1))
    current = season(label="2627", source=500)
    previous = season(label="2526", source=400)
    scopes = state.queue(catalog((current.scope.competition_id, 2, [future, current, previous])), today=NOW.date())
    assert [s["key"] for s in scopes] == [current.scope.spec, previous.scope.spec]


def test_wave_two_excludes_previews_and_probes_one_stage(tmp_path, monkeypatch):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    queued = [{"key": s.scope.spec, "wave": 2, "season": s, "coverage":
               coverage(unknown_stages=3)}]
    monkeypatch.setattr(history, "inventory", lambda *a, **k: queued)
    monkeypatch.setattr(state, "first_wave_ready", lambda scopes: True)
    history.run_chunk(**kwargs)
    service.sync_matches.assert_called_once_with(limit=1, lane="history")
    repo.list_preview_candidates.assert_not_called()
    service.sync_previews.assert_not_called()


def test_idle_cooldown_is_not_reported_as_a_failed_scope(tmp_path):
    checkpoint = state.HistoryState(tmp_path / "history.sqlite")
    _, token = checkpoint.reserve([{"key": "A"}], now=0)
    checkpoint.release("A", token, now=1, failed=False, idle=True, duration=1)
    assert checkpoint.reserve([{"key": "A"}], now=2) is None
    assert checkpoint.parked(now=2) == 0


@pytest.mark.parametrize("stage_ids", [(), (2,)])
def test_checked_empty_or_absent_stage_does_not_repeat_schedule(tmp_path, stage_ids):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    repo.history_coverage.return_value = {(s.scope.competition_id, s.scope.season_id):
                                         coverage(closed=100, stage_ids=stage_ids,
                                                  checked_stage_ids=(1, 2))}
    scopes = history.inventory(kwargs["catalog"], repo, today=NOW.date())
    assert state.first_wave_ready(scopes) is True
    history.run_chunk(**kwargs)
    service.sync_schedule.assert_not_called()
    service.sync_matches.assert_called_once_with(limit=25, lane="history")


def test_deferred_stage_refresh_is_cooled_down_without_blocking_wave_two(tmp_path):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    seasons = [season(label=label, source=source) for label, source in
               [("2627", 300), ("2526", 200), ("2425", 100)]]
    kwargs["catalog"] = catalog((s.scope.competition_id, 2, seasons))
    repo.history_coverage.return_value = {(s.scope.competition_id, s.scope.season_id):
        coverage(closed=100, deferred_stages=int(s.scope.season_id == "2627")) for s in seasons}
    repo.list_match_candidates.side_effect = lambda league, slug, **k: [1] if slug == "2425" else []
    repo.latest_stage_feed_snapshot.return_value = {
        "parser_version": PARSER_VERSION, "feed_policy": history.STAGE_XG_FEED_POLICY,
        "feed_checks": {"1": {"final": True, "checked_at": NOW.isoformat()}},
        "feed_states": {"1:team:xg-teamstats:summary": "available",
                        "1:player:xg-stats:summary": "available"}}
    assert history.run_chunk(**kwargs)["scope"].endswith("2627")
    service.sync_schedule.assert_called_once_with()
    assert history.run_chunk(**kwargs)["scope"].endswith("2425")
    service.sync_matches.assert_called_once_with(limit=25, lane="history")
    kwargs["now"] = datetime.fromtimestamp(NOW.timestamp() + 3601, timezone.utc)
    assert history.run_chunk(**kwargs)["scope"].endswith("2425")
    assert service.sync_schedule.call_count == 1
    kwargs["now"] = NOW + timedelta(seconds=state.DEFERRED_REFRESH_SECONDS)
    assert history.run_chunk(**kwargs)["scope"].endswith("2627")
    assert service.sync_schedule.call_count == 2


@pytest.mark.parametrize("other_scope", [False, True])
def test_skipped_feeds_defer_scope_and_continue_queue(tmp_path, other_scope):
    from dataclasses import replace

    kwargs, s, repo, service = setup_chunk(tmp_path)
    recent = replace(s, end=NOW.date().replace(day=25), is_active=True)
    older = season(label="2425", source=50)
    seasons = [recent, older] if other_scope else [recent]
    kwargs["catalog"] = catalog((s.scope.competition_id, 2, seasons))
    repo.history_coverage.return_value = {
        (s.scope.competition_id, s.scope.season_id): coverage(closed=100) for s in seasons}
    repo.list_match_candidates.side_effect = lambda league, slug, **k: [1] if slug == "2425" else []
    repo.latest_stage_feed_snapshot.return_value = {
        "parser_version": PARSER_VERSION, "feed_policy": history.STAGE_XG_FEED_POLICY,
        "feed_checks": {"1": {"final": False, "checked_at": NOW.isoformat()}},
    }
    service.sync_stage_feeds.return_value = SimpleNamespace(skipped=1)
    result = history.run_chunk(**kwargs)
    if other_scope:
        assert result["scope"] == older.scope.spec
        assert result["did_work"] is True
        service.sync_matches.assert_called_once_with(limit=25, lane="history")
    else:
        assert result["reason"] == "idle"
        service.sync_matches.assert_not_called()
    calls = service.sync_stage_feeds.call_count
    assert calls == (2 if other_scope else 1)
    assert kwargs["checkpoint"].parked(now=NOW.timestamp()) == 0
    kwargs["now"] = datetime.fromtimestamp(NOW.timestamp() + 31, timezone.utc)
    history.run_chunk(**kwargs)
    assert service.sync_stage_feeds.call_count == calls + int(other_scope)
    kwargs["now"] = datetime.fromtimestamp(NOW.timestamp() + 3601, timezone.utc)
    history.run_chunk(**kwargs)
    assert service.sync_stage_feeds.call_count == calls + int(other_scope) + (2 if other_scope else 1)


def test_feeds_commit_without_checked_stage_is_idle(tmp_path):
    # Catalog says ended, source says active: the stage never turns final, so
    # every chunk re-commits the retained snapshot without checking anything.
    from dataclasses import replace

    kwargs, s, repo, service = setup_chunk(tmp_path)
    ended = replace(s, end=NOW.date() - timedelta(days=1), is_active=False)
    kwargs["catalog"] = catalog((s.scope.competition_id, 2, [ended]))
    repo.history_coverage.return_value = {(s.scope.competition_id, s.scope.season_id): coverage(closed=100)}
    repo.list_match_candidates.return_value = []
    repo.latest_stage_feed_snapshot.return_value = {
        "parser_version": PARSER_VERSION, "feed_policy": history.STAGE_XG_FEED_POLICY,
        "feed_checks": {"1": {"final": False, "checked_at": NOW.isoformat()}},
    }
    service.sync_stage_feeds.return_value = SimpleNamespace(
        skipped=0, metadata={"stage_xg_checked": [], "stage_xg_retained": [1]})
    assert history.run_chunk(**kwargs)["reason"] == "idle"
    kwargs["now"] = datetime.fromtimestamp(NOW.timestamp() + 31, timezone.utc)
    history.run_chunk(**kwargs)
    assert service.sync_stage_feeds.call_count == 1
    kwargs["now"] = datetime.fromtimestamp(NOW.timestamp() + 3601, timezone.utc)
    history.run_chunk(**kwargs)
    assert service.sync_stage_feeds.call_count == 2


def test_runner_records_each_scope_after_skipped_feeds(tmp_path, monkeypatch):
    from functools import partial

    from dags.scripts import run_whoscored_scraper as runner

    kwargs, recent, repo, service = setup_chunk(tmp_path)
    older = season(label="2425", source=50)
    cat = catalog((recent.scope.competition_id, 2, [recent, older]))
    repo.load_catalog_generation_snapshot.return_value = ({"catalog_batch_id": "test"}, cat)
    repo.history_coverage.return_value = {
        (s.scope.competition_id, s.scope.season_id): coverage(closed=100)
        for s in (recent, older)
    }
    repo.list_match_candidates.side_effect = lambda league, slug, **k: [1] if slug == "2425" else []

    def result(entity, scope, **changes):
        return SimpleNamespace(entity=entity, scope=scope.spec, counts={}, tables=[],
                               errors=[], retryable=[], metadata={}, **changes)

    service.sync_stage_feeds.side_effect = [
        result("stages", recent.scope, skipped=1),
        result("stages", older.scope, skipped=1),
    ]
    service.sync_matches.return_value = result("matches", older.scope, attempted=25)
    service.traffic_stats.return_value = {}
    monkeypatch.setattr(history, "run_chunk", partial(history.run_chunk, now=NOW))
    monkeypatch.setattr(runner, "_new_repository", lambda: repo)
    monkeypatch.setattr(state, "HistoryState", lambda path: kwargs["checkpoint"])
    monkeypatch.setattr(state, "current_running", lambda: False)
    monkeypatch.setenv("WHOSCORED_SCHEMA_READY", "0")
    args = SimpleNamespace(split_lanes="true", output=str(tmp_path / "report.json"),
                           worker=None, workers=1)
    report = runner._new_report("history", [])

    assert runner._run_history(args, kwargs["service_cls"], report) == 0
    assert report["status"] == "success"
    assert report["errors"] == []
    assert [s["scope"] for s in report["scopes"]] == [recent.scope.spec, older.scope.spec]
    assert all(s["status"] == "success" for s in report["scopes"])
    assert report["history"]["scope"] == older.scope.spec
    assert report["history"]["attempted"] == 25
    assert kwargs["checkpoint"].parked(now=NOW.timestamp()) == 0
    assert service.sync_stage_feeds.call_count == 2


def mixed_stage_coverage():
    from tests.unit.scrapers.test_whoscored_repository_sql_semantics import (
        LEAGUE, SEASON, _attempt, _connection, _game, _history_repository, _published_history_schedule,
    )

    con = _connection()
    try:
        _published_history_schedule(con, 2)
        _game(con, 1, 1, 30)
        _attempt(con, 1, "success", 1)
        _game(con, 2, 1, 20, lineup=False)
        return _history_repository(con).history_coverage()[(LEAGUE, SEASON)]
    finally:
        con.close()


def deferred_chunk(tmp_path):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    repo.history_coverage.return_value = {(s.scope.competition_id, s.scope.season_id):
                                         coverage(closed=100, deferred_stages=1)}
    repo.list_match_candidates.return_value = []
    repo.latest_stage_feed_snapshot.return_value = {
        "parser_version": PARSER_VERSION, "feed_policy": history.STAGE_XG_FEED_POLICY,
        "feed_checks": {"1": {"final": True, "checked_at": NOW.isoformat()}},
        "feed_states": {"1:team:xg-teamstats:summary": "present",
                        "1:player:xg-stats:summary": "present"},
    }
    return kwargs, s, repo, service


@pytest.mark.parametrize("confirm_day", [None, 29, 31])
def test_deferred_refresh_ends_at_thirty_days(tmp_path, monkeypatch, confirm_day):
    from tests.unit.scrapers import test_whoscored_repository_sql_semantics as sql

    kwargs, s, repo, service = deferred_chunk(tmp_path)
    start = NOW.replace(tzinfo=None)
    monkeypatch.setattr(sql, "NOW", start)
    con = sql._connection()
    try:
        sql._published_history_schedule(con, 2)
        sql._game(con, 1, 1, 40)
        sql._attempt(con, 1, "success", 1)
        sql._game(con, 2, 1, 28, lineup=False)
        real_repo = sql._history_repository(con)
        key = (s.scope.competition_id, s.scope.season_id)
        repo.history_coverage.side_effect = lambda: {
            key: real_repo.history_coverage()[(sql.LEAGUE, sql.SEASON)]}
        repo.list_match_candidates.side_effect = lambda *a, **k: real_repo.list_match_candidates(
            sql.LEAGUE, sql.SEASON, **k)
        for age in (28, 29, 30, 31):
            moment = NOW + timedelta(days=age - 28)
            monkeypatch.setattr(sql, "NOW", moment.replace(tzinfo=None))
            kwargs["now"] = moment
            kwargs["checkpoint"] = state.HistoryState(kwargs["checkpoint"].path)
            if age == confirm_day:
                con.execute("UPDATE iceberg.bronze.whoscored_schedule_current "
                            "SET is_lineup_confirmed=TRUE WHERE game_id=2")
            row = repo.history_coverage()[key]
            confirmed = confirm_day is not None and age >= confirm_day
            assert row["closeable"] == 1 + int(confirmed)
            assert row["closed"] == 1
            assert row["unknown_stages"] == 0
            history.run_chunk(**kwargs)
            if confirmed:
                service.sync_matches.assert_called_once_with(limit=25, lane="history")
                break
            assert service.sync_schedule.call_count == min(age - 27, 2)
            assert row["deferred_stages"] == int(age < 30)
        if confirm_day is None:
            service.sync_matches.assert_not_called()
    finally:
        con.close()


def test_failed_probe_does_not_spend_daily_refresh(tmp_path):
    kwargs, s, repo, service = deferred_chunk(tmp_path)
    service.probe_egress.side_effect = RuntimeError("probe failed")
    with pytest.raises(RuntimeError, match="probe failed"):
        history.run_chunk(**kwargs)
    with kwargs["checkpoint"]._connect() as con:
        assert con.execute("SELECT schedule_next_at FROM scopes").fetchone() == (0,)
    service.sync_schedule.assert_not_called()
    kwargs["checkpoint"] = state.HistoryState(kwargs["checkpoint"].path)
    kwargs["now"] = NOW + timedelta(seconds=state.COOLDOWN_SECONDS + 1)
    service.probe_egress.side_effect = None
    history.run_chunk(**kwargs)
    service.sync_schedule.assert_called_once_with()


@pytest.mark.parametrize("delay, expired", [(120, False), (state.LEASE_SECONDS, True)])
def test_deferred_reservation_uses_clock_after_probe(tmp_path, delay, expired):
    kwargs, s, repo, service = deferred_chunk(tmp_path)
    current = NOW
    kwargs["now"] = lambda: current

    def probe():
        nonlocal current
        current += timedelta(seconds=delay)

    service.probe_egress.side_effect = probe
    if expired:
        with pytest.raises(RuntimeError, match="lease was lost"):
            history.run_chunk(**kwargs)
        service.sync_schedule.assert_not_called()
    else:
        history.run_chunk(**kwargs)
        service.sync_schedule.assert_called_once_with()
    with kwargs["checkpoint"]._connect() as con:
        deadline = con.execute("SELECT schedule_next_at FROM scopes").fetchone()[0]
    assert deadline == (0 if expired else current.timestamp() + state.DEFERRED_REFRESH_SECONDS)
    if not expired:
        current += timedelta(seconds=state.COOLDOWN_SECONDS + 1)
        assert history.run_chunk(**kwargs)["reason"] == "idle"
        service.probe_egress.assert_called_once_with()


def test_deferred_due_check_uses_clock_after_inventory(tmp_path):
    kwargs, s, repo, service = deferred_chunk(tmp_path)
    history.run_chunk(**kwargs)
    current = NOW + timedelta(seconds=state.DEFERRED_REFRESH_SECONDS - 1)
    kwargs["now"] = lambda: current

    def candidates(*args, **kw):
        nonlocal current
        current += timedelta(seconds=2)
        return []

    repo.list_match_candidates.side_effect = candidates
    history.run_chunk(**kwargs)
    assert service.sync_schedule.call_count == 2


@pytest.mark.parametrize("failed", [False, True])
def test_mixed_stage_refresh_survives_restart_and_failure(tmp_path, failed):
    kwargs, s, repo, service = setup_chunk(tmp_path)
    row = mixed_stage_coverage()
    assert row["deferred_stages"] == 1
    assert row["closeable"] == row["closed"] == 1
    assert row["unknown_stages"] == 0
    repo.history_coverage.return_value = {(s.scope.competition_id, s.scope.season_id): row}
    repo.list_match_candidates.return_value = []
    service.sync_stage_feeds.return_value = SimpleNamespace(
        skipped=0, metadata={"stage_xg_checked": [1]})
    # Useful work takes priority over refreshing the deferred schedule.
    history.run_chunk(**kwargs)
    service.sync_schedule.assert_not_called()
    repo.latest_stage_feed_snapshot.return_value = {
        "parser_version": PARSER_VERSION, "feed_policy": history.STAGE_XG_FEED_POLICY,
        "feed_checks": {"1": {"final": True, "checked_at": NOW.isoformat()}},
        "feed_states": {"1:team:xg-teamstats:summary": "present",
                        "1:player:xg-stats:summary": "present"},
    }
    start = NOW + timedelta(seconds=31)
    kwargs["now"] = start
    if failed:
        service.sync_schedule.side_effect = RuntimeError("schedule failed")
        with pytest.raises(RuntimeError, match="schedule failed"):
            history.run_chunk(**kwargs)
        service.sync_schedule.side_effect = None
    else:
        history.run_chunk(**kwargs)
    service.sync_schedule.assert_called_once_with()
    kwargs["checkpoint"] = state.HistoryState(kwargs["checkpoint"].path)
    kwargs["now"] = start + timedelta(hours=1, seconds=1)
    assert history.run_chunk(**kwargs)["reason"] == "idle"
    service.sync_schedule.assert_called_once_with()
    # The daily schedule cooldown must not hold up newly available matches.
    repo.list_match_candidates.return_value = [SimpleNamespace(game_id=2)]
    kwargs["now"] = start + timedelta(hours=2, seconds=2)
    history.run_chunk(**kwargs)
    service.sync_matches.assert_called_once_with(limit=25, lane="history")
    repo.list_match_candidates.return_value = []
    kwargs["now"] = start + timedelta(seconds=state.DEFERRED_REFRESH_SECONDS - 1)
    assert history.run_chunk(**kwargs)["reason"] == "idle"
    service.sync_schedule.assert_called_once_with()
    # The preceding idle scan still has the ordinary one-hour queue cooldown.
    kwargs["now"] = start + timedelta(seconds=state.DEFERRED_REFRESH_SECONDS + 3600)
    history.run_chunk(**kwargs)
    assert service.sync_schedule.call_count == 2


def test_schedule_refresh_migrates_checkpoint_and_isolates_seasons(tmp_path):
    import sqlite3

    path = tmp_path / "history.sqlite"
    with sqlite3.connect(path) as con:
        con.execute("CREATE TABLE scopes (scope TEXT PRIMARY KEY, token TEXT, "
                    "lease_until REAL NOT NULL, next_at REAL NOT NULL, "
                    "duration REAL NOT NULL DEFAULT 0, failed INTEGER NOT NULL DEFAULT 0)")
        con.execute("INSERT INTO scopes VALUES ('A', NULL, 0, 0, 42, 1)")
    state.HistoryState(path)
    checkpoint = state.HistoryState(path)  # Migration is idempotent.
    with sqlite3.connect(path) as con:
        assert con.execute("SELECT duration, failed, schedule_next_at FROM scopes").fetchone() == (42, 1, 0)
    scopes = [{"key": "A"}, {"key": "B"}]
    _, token = checkpoint.reserve(scopes, now=0)
    with pytest.raises(RuntimeError, match="lease was lost"):
        checkpoint.reserve_deferred_refresh("A", "wrong", now=0)
    assert checkpoint.reserve_deferred_refresh("A", token, now=0)
    assert not checkpoint.reserve_deferred_refresh("A", token, now=0)
    _, other_token = checkpoint.reserve(scopes, now=0)
    assert checkpoint.reserve_deferred_refresh("B", other_token, now=0)
    # Simulate a crash without release; recovery must preserve the daily deadline.
    checkpoint = state.HistoryState(path)
    assert checkpoint.reserve(scopes, now=state.LEASE_SECONDS) is None
    now = state.LEASE_SECONDS + state.COOLDOWN_SECONDS
    _, new_token = checkpoint.reserve(scopes, now=now)
    with pytest.raises(RuntimeError, match="lease was lost"):
        checkpoint.reserve_deferred_refresh("A", token, now=now)
    assert not checkpoint.reserve_deferred_refresh("A", new_token, now=now)
    checkpoint.release("A", new_token, now=now, failed=False, idle=True, duration=1)
    _, new_token = checkpoint.reserve(scopes[:1], now=state.DEFERRED_REFRESH_SECONDS)
    assert checkpoint.reserve_deferred_refresh("A", new_token, now=state.DEFERRED_REFRESH_SECONDS)
    with pytest.raises(RuntimeError, match="lease was lost"):
        checkpoint.reserve_deferred_refresh("A", new_token,
                                            now=state.DEFERRED_REFRESH_SECONDS + state.LEASE_SECONDS)


def test_unscheduled_scope_is_not_starved_behind_busy_scopes(tmp_path):
    # A wave-1 scope without a schedule sat behind current seasons that always
    # had match work; it was never reserved and wave 2 never opened (#2140).
    kwargs, s, repo, service = setup_chunk(tmp_path)
    busy, late = season(league="busy", source=200), season(league="late", source=1)
    kwargs["catalog"] = catalog(("busy", 2, [busy]), ("late", 9, [late]))
    repo.history_coverage.return_value = {("busy", "2526"): coverage()}
    result = history.run_chunk(**kwargs)
    assert result["scope"] == "late=2526"
    service.sync_schedule.assert_called_once_with()
    service.sync_matches.assert_not_called()
    # Still unscheduled after the pass: cooled down, so busy scopes get the worker.
    kwargs["now"] = NOW + timedelta(seconds=60)
    assert history.run_chunk(**kwargs)["scope"] == "busy=2526"
    kwargs["now"] = NOW + timedelta(seconds=state.COOLDOWN_SECONDS + 1)
    assert history.run_chunk(**kwargs)["scope"] == "late=2526"


def test_scheduled_wave_one_gate_blocker_keeps_priority(tmp_path):
    # With its schedule in, the blocker still has unknown stages: its matches
    # must not starve behind busy scopes either, or the gate stays shut (#2140).
    kwargs, s, repo, service = setup_chunk(tmp_path)
    busy, late = season(league="busy", source=200), season(league="late", source=1)
    kwargs["catalog"] = catalog(("busy", 2, [busy]), ("late", 9, [late]))
    repo.history_coverage.return_value = {("busy", "2526"): coverage(),
                                          ("late", "2526"): coverage(unknown_stages=1)}
    assert history.run_chunk(**kwargs)["scope"] == "late=2526"
    service.sync_matches.assert_called_once_with(limit=1, lane="history")
    kwargs["now"] = NOW + timedelta(seconds=60)
    assert history.run_chunk(**kwargs)["scope"] == "late=2526"


def test_history_cleans_legacy_duplicates_once_scope_completes_matches(tmp_path):
    """#1482: completing a scope's V2 match backlog triggers legacy DELETE once."""
    kwargs, s, repo, service = setup_chunk(tmp_path)
    key = (s.scope.competition_id, s.scope.season_id)

    # First chunk still has remaining match candidates -> no legacy cleanup yet.
    repo.history_coverage.side_effect = [
        {key: coverage(closeable=10, closed=5)},
        {key: coverage(closeable=10, closed=8)},
    ]
    service.sync_matches.return_value = SimpleNamespace(
        attempted=3,
        errors=[],
        retryable=[],
        terminal=[],
        metadata={"match_candidates": {"count": 5, "attempted": 3, "remaining": 2}},
    )
    first = history.run_chunk(**kwargs)
    assert "legacy_deleted" not in first
    repo.cleanup_legacy_scope_matches.assert_not_called()

    # Final chunk closes the scope -> cleanup_legacy_scope_matches runs once.
    kwargs["now"] = NOW + timedelta(seconds=60)
    repo.history_coverage.side_effect = [
        {key: coverage(closeable=10, closed=8)},
        {key: coverage(closeable=10, closed=10)},
    ]
    repo.cleanup_legacy_scope_matches.return_value = {
        "whoscored_events": {"deleted": 3100, "legacy_before": 3100, "legacy_after": 0}
    }
    service.sync_matches.return_value = SimpleNamespace(
        attempted=2,
        errors=[],
        retryable=[],
        terminal=[],
        metadata={"match_candidates": {"count": 2, "attempted": 2, "remaining": 0}},
    )
    second = history.run_chunk(**kwargs)
    repo.cleanup_legacy_scope_matches.assert_called_once_with(
        league=s.scope.competition_id,
        season=s.scope.season_id,
    )
    assert second["legacy_deleted"]["whoscored_events"]["deleted"] == 3100

    # Idle poll afterwards does not scan or call cleanup again.
    kwargs["now"] = NOW + timedelta(seconds=state.COOLDOWN_SECONDS + 120)
    repo.list_match_candidates.return_value = []
    repo.history_coverage.side_effect = None
    repo.history_coverage.return_value = {key: coverage(closeable=10, closed=10)}
    idle = history.run_chunk(**kwargs)
    assert idle["reason"] == "idle"
    assert repo.cleanup_legacy_scope_matches.call_count == 1


def test_history_refreshes_cached_coverage_only_when_legacy_rows_exist(tmp_path):
    """#1482: <60s final match chunk bypasses cached history_coverage iff physical legacy exists."""
    kwargs, s, repo, service = setup_chunk(tmp_path)
    key = (s.scope.competition_id, s.scope.season_id)

    def fake_coverage(*, refresh=False):
        return {key: coverage(closeable=10, closed=10 if refresh else 8)}

    repo.history_coverage.side_effect = fake_coverage
    service.sync_matches.return_value = SimpleNamespace(
        attempted=2,
        errors=[],
        retryable=[],
        terminal=[],
        metadata={"match_candidates": {"count": 2, "attempted": 2, "remaining": 0}},
    )

    # 1) Scope with 0 physical legacy rows -> 0 uncached refresh polls, 0 cleanup calls.
    repo.has_physical_legacy_rows.return_value = False
    first = history.run_chunk(**kwargs)
    assert "legacy_deleted" not in first
    assert repo.history_coverage.call_count == 2
    repo.cleanup_legacy_scope_matches.assert_not_called()

    # 2) Scope WITH physical legacy rows -> refreshes coverage (refresh=True) and cleans once.
    kwargs["now"] = NOW + timedelta(seconds=60)
    repo.has_physical_legacy_rows.return_value = True
    repo.cleanup_legacy_scope_matches.return_value = {
        "whoscored_events": {"deleted": 900, "legacy_before": 900, "legacy_after": 0}
    }
    second = history.run_chunk(**kwargs)
    assert second["legacy_deleted"]["whoscored_events"]["deleted"] == 900
    assert repo.history_coverage.call_args_list[-1].kwargs == {"refresh": True}


def test_history_cleans_preview_legacy_rows_and_fails_closed_without_backlog_meta(
    tmp_path,
):
    """#1482: missing match_candidates metadata fails closed; Wave 1 preview drain triggers cleanup."""
    kwargs, s, repo, service = setup_chunk(tmp_path)
    key = (s.scope.competition_id, s.scope.season_id)
    repo.history_coverage.return_value = {key: coverage(closeable=10, closed=10)}
    repo.has_physical_legacy_rows.return_value = True

    # Missing match_candidates metadata must NOT trigger cleanup (fail closed).
    service.sync_matches.return_value = SimpleNamespace(
        attempted=1, errors=[], retryable=[], terminal=[], metadata={}
    )
    history.run_chunk(**kwargs)
    repo.cleanup_legacy_scope_matches.assert_not_called()

    # Wave 1 preview drain (< CHUNK_SIZE clean batch) triggers cleanup for missing_players.
    kwargs["now"] = NOW + timedelta(seconds=60)
    repo.list_match_candidates.return_value = []
    repo.list_preview_candidates.return_value = [{"game_id": 501}]
    service.sync_previews.return_value = SimpleNamespace(
        attempted=1, errors=[], retryable=[], terminal=[]
    )
    repo.cleanup_legacy_scope_matches.return_value = {
        "whoscored_missing_players": {"deleted": 4, "legacy_before": 4, "legacy_after": 0}
    }
    out = history.run_chunk(**kwargs)
    assert out["legacy_deleted"]["whoscored_missing_players"]["deleted"] == 4
    repo.cleanup_legacy_scope_matches.assert_called_once_with(
        league=s.scope.competition_id,
        season=s.scope.season_id,
    )


def test_history_state_scope_roster_cache_fingerprint_and_ttl(tmp_path):
    """#1488: HistoryState persists content-addressed scope rosters with staggered TTL."""
    import sqlite3

    db_path = tmp_path / "history.sqlite"
    # Pre-seed an older HistoryState table layout without scope_rosters to verify migration.
    with sqlite3.connect(db_path) as con:
        con.execute(
            "CREATE TABLE scopes (scope TEXT PRIMARY KEY, token TEXT, "
            "lease_until REAL NOT NULL, next_at REAL NOT NULL, "
            "duration REAL NOT NULL DEFAULT 0, failed INTEGER NOT NULL DEFAULT 0, "
            "schedule_next_at REAL NOT NULL DEFAULT 0)"
        )
        con.execute("CREATE TABLE circuit (name TEXT PRIMARY KEY, until REAL NOT NULL)")

    checkpoint = state.HistoryState(db_path)
    spec = "ENG-Premier League=2526"
    ttl = state.roster_cache_ttl(spec)
    assert state.ROSTER_CACHE_SECONDS <= ttl < (
        state.ROSTER_CACHE_SECONDS + state.ROSTER_CACHE_JITTER_SECONDS
    )

    assert checkpoint.get_scope_roster(spec, fingerprint="fp-1", now=1000.0) is None
    checkpoint.put_scope_roster(spec, fingerprint="fp-1", player_ids=[202, 101, 202], now=1000.0)

    # Exact fingerprint within TTL hits.
    assert checkpoint.get_scope_roster(spec, fingerprint="fp-1", now=1000.0) == {101, 202}
    assert checkpoint.get_scope_roster(
        spec, fingerprint="fp-1", now=1000.0 + ttl - 1.0
    ) == {101, 202}

    # Fingerprint change invalidates immediately.
    assert checkpoint.get_scope_roster(spec, fingerprint="fp-2", now=1001.0) is None

    # Negative clock delta or expired TTL returns None.
    assert checkpoint.get_scope_roster(spec, fingerprint="fp-1", now=999.0) is None
    assert checkpoint.get_scope_roster(spec, fingerprint="fp-1", now=1000.0 + ttl) is None

    # Upsert replaces fingerprint and player set cleanly.
    checkpoint.put_scope_roster(spec, fingerprint="fp-2", player_ids=[303], now=2000.0)
    assert checkpoint.get_scope_roster(spec, fingerprint="fp-2", now=2005.0) == {303}


def test_feeds_redirect_cooldown_escalates_and_clears(tmp_path):
    checkpoint = state.HistoryState(tmp_path / "history.sqlite")
    scopes = [{"key": "WS-265-105=2026"}]
    assert checkpoint.feeds_due_allowed("WS-265-105=2026", now=100.0) is True

    _, tok1 = checkpoint.reserve(scopes, now=100.0)
    u1 = checkpoint.defer_feeds("WS-265-105=2026", tok1, now=100.0, redirected=True)
    assert u1 == 100.0 + state.FEEDS_REDIRECT_COOLDOWN_SECONDS
    checkpoint.release("WS-265-105=2026", tok1, now=101.0, failed=False, duration=1.0, idle=True)
    assert checkpoint.feeds_due_allowed("WS-265-105=2026", now=u1 - 1.0) is False
    assert checkpoint.feeds_due_allowed("WS-265-105=2026", now=u1) is True

    _, tok2 = checkpoint.reserve(scopes, now=u1)
    u2 = checkpoint.defer_feeds("WS-265-105=2026", tok2, now=u1, redirected=True)
    assert u2 == u1 + state.FEEDS_REDIRECT_COOLDOWN_SECONDS
    checkpoint.release("WS-265-105=2026", tok2, now=u1 + 1.0, failed=False, duration=1.0, idle=True)

    # 3rd consecutive redirect escalates to 72h.
    _, tok3 = checkpoint.reserve(scopes, now=u2)
    u3 = checkpoint.defer_feeds("WS-265-105=2026", tok3, now=u2, redirected=True)
    assert u3 == u2 + state.FEEDS_REDIRECT_LONG_COOLDOWN_SECONDS
    checkpoint.clear_feeds_redirect("WS-265-105=2026", tok3)
    assert checkpoint.feeds_due_allowed("WS-265-105=2026", now=u2 + 1.0) is True


def test_feeds_only_scope_skips_service_when_source_circuit_open(tmp_path, monkeypatch):
    from dataclasses import replace
    from scrapers.whoscored.source_circuit import SharedSourceCircuit

    kwargs, s, repo, service = setup_chunk(tmp_path)
    ended_season = replace(s, end=NOW.date().replace(day=1), is_active=False)
    kwargs["catalog"] = catalog((s.scope.competition_id, 2, [ended_season]))
    repo.history_coverage.return_value = {
        (ended_season.scope.competition_id, ended_season.scope.season_id): coverage(closed=100)
    }
    repo.list_match_candidates.return_value = []
    repo.list_profile_candidates.return_value = []
    repo.list_preview_candidates.return_value = []
    repo.latest_stage_feed_snapshot.return_value = None

    circuit_path = tmp_path / "source-circuit.json"
    circuit = SharedSourceCircuit(
        circuit_path,
        cooldown_seconds=900.0,
        jitter_seconds=0.0,
        clock=lambda: NOW.timestamp(),
    )
    permit = circuit.admit()
    circuit.trip(permit)
    monkeypatch.setenv("WHOSCORED_SOURCE_CIRCUIT_PATH", str(circuit_path))

    out = history.run_chunk(**kwargs)
    assert out["reason"] == "idle"
    service.probe_egress.assert_not_called()
    service.sync_stage_feeds.assert_not_called()
    assert kwargs["checkpoint"].feeds_due_allowed(ended_season.scope.spec, now=NOW.timestamp() + 10.0) is False
    assert kwargs["checkpoint"].feeds_due_allowed(ended_season.scope.spec, now=NOW.timestamp() + 901.0) is True


def test_proxy_health_escalates_and_clears(tmp_path):
    checkpoint = state.HistoryState(tmp_path / "history.sqlite")
    h = "pool:deadbeef"
    assert checkpoint.bad_proxy_members(now=1000.0) == set()

    u1 = checkpoint.record_proxy_failure(h, now=1000.0, error="CloudflareChallenge")
    assert u1 == 1000.0 + state.PROXY_HEALTH_FIRST_TTL_SECONDS
    assert h in checkpoint.bad_proxy_members(now=1001.0)

    u2 = checkpoint.record_proxy_failure(h, now=1010.0, error="Timeout")
    assert u2 == 1010.0 + state.PROXY_HEALTH_REPEAT_TTL_SECONDS

    checkpoint.record_proxy_failure(h, now=1020.0, error="Timeout")
    u4 = checkpoint.record_proxy_failure(h, now=1030.0, error="Timeout")
    assert u4 == 1030.0 + state.PROXY_HEALTH_MAX_TTL_SECONDS

    checkpoint.record_proxy_success(h)
    assert checkpoint.bad_proxy_members(now=1031.0) == set()


def test_proxy_cookies_round_trip_ttl_and_clear(tmp_path):
    checkpoint = state.HistoryState(tmp_path / "history.sqlite")
    h = "pool:cafe1234"
    assert checkpoint.get_proxy_cookies(h, now=1000.0) is None

    checkpoint.put_proxy_cookies(
        h,
        [{"name": "cf_clearance", "value": "tok1", "domain": ".whoscored.com", "path": "/"}],
        user_agent="Mozilla/5.0",
        now=1000.0,
    )
    got = checkpoint.get_proxy_cookies(h, now=1500.0)
    assert got is not None
    cookies, ua = got
    assert cookies[0]["name"] == "cf_clearance"
    assert cookies[0]["value"] == "tok1"
    assert ua == "Mozilla/5.0"

    assert checkpoint.get_proxy_cookies(h, now=1000.0 + state.PROXY_COOKIE_TTL_SECONDS) is None

    checkpoint.clear_proxy_cookies(h)
    assert checkpoint.get_proxy_cookies(h, now=1005.0) is None


def test_proxy_cookies_respect_cf_clearance_expiry_and_warm_order(tmp_path):
    checkpoint = state.HistoryState(tmp_path / "history.sqlite")
    h1 = "pool:aaaa1111"
    h2 = "pool:bbbb2222"
    h3 = "pool:cccc3333"

    # Explicit cf_clearance expiry extends past fallback TTL up to max cap, minus margin.
    checkpoint.put_proxy_cookies(
        h1,
        [{"name": "cf_clearance", "value": "t1", "expiry": 3500.0}],
        user_agent="UA1",
        now=1000.0,
    )
    checkpoint.put_proxy_cookies(
        h2,
        [{"name": "cf_clearance", "value": "t2", "expires": 4000.0}],
        user_agent="UA2",
        now=1200.0,
    )
    checkpoint.put_proxy_cookies(
        h3,
        [{"name": "cf_clearance", "value": "t3", "expiry": 2000.0}],
        user_agent="UA3",
        now=1300.0,
    )
    # Quarantined warm proxy must be excluded from warm_proxy_members.
    checkpoint.record_proxy_failure(h2, now=1350.0, error="Timeout")

    got_h1 = checkpoint.get_proxy_cookies(h1, now=3469.0)
    assert got_h1 is not None and got_h1[0][0]["expiry"] == 3500.0
    assert checkpoint.get_proxy_cookies(h1, now=3470.0) is None
    # Hard max cap still applies even with a far-future expiry.
    checkpoint.put_proxy_cookies(
        "pool:dddd4444",
        [{"name": "cf_clearance", "value": "t4", "expiry": 9999.0}],
        user_agent="UA4",
        now=1200.0,
    )
    assert checkpoint.get_proxy_cookies("pool:dddd4444", now=1200.0 + state.PROXY_COOKIE_MAX_TTL_SECONDS - 1.0) is not None
    assert checkpoint.get_proxy_cookies("pool:dddd4444", now=1200.0 + state.PROXY_COOKIE_MAX_TTL_SECONDS) is None
    checkpoint.clear_proxy_cookies("pool:dddd4444")

    # Freshest non-quarantined warm member comes first; h2 unquarantines after PROXY_HEALTH_FIRST_TTL_SECONDS.
    unquarantine_at = 1350.0 + state.PROXY_HEALTH_FIRST_TTL_SECONDS
    assert checkpoint.warm_proxy_members(now=1400.0) == [h3, h1]
    assert checkpoint.warm_proxy_members(now=unquarantine_at - 1.0) == [h1]
    assert checkpoint.warm_proxy_members(now=unquarantine_at) == [h2, h1]


def test_run_chunk_skips_profiles_when_include_profiles_false(tmp_path):
    kwargs, _s, repo, service = setup_chunk(tmp_path)
    report = history.run_chunk(**kwargs, include_profiles=False)
    assert report["attempted"] == 25
    repo.list_profile_candidates.assert_not_called()
    service.sync_profiles.assert_not_called()
