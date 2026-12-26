"""Unit tests for SoFIFA v2 deterministic planner and checkpoint resume."""

from __future__ import annotations

import gzip
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from scrapers.base.raw_pipeline import FetchedResponse
from scrapers.sofifa_v2 import (
    ALL_91_SHOW_COLS,
    LineageContext,
    SoFIFACheckpointStore,
    SoFIFARawStore,
    SoFIFAReplayParser,
    SoFIFATransport,
    TEAM_LIST_SHOW_COLS,
    filter_male_leagues,
    parse_rosters_html,
    plan_deep_cards,
    plan_leagues,
    plan_player_changelogs,
    plan_players_listing,
    plan_rosters_bootstrap,
    run_collect_with_checkpoints,
    select_target_rosters,
)

FIXTURES_DIR = Path(__file__).resolve().parents[2] / "fixtures" / "sofifa_v2"


class TestSoFIFAV2Planner:
    def _load_real_rosters(self):
        body = gzip.open(FIXTURES_DIR / "fc27_home_270012.html.gz", "rb").read()
        lineage = LineageContext(
            batch_id="test-batch",
            fetched_at=datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc),
            raw_uri="file:///fixture/fc27_home_270012.html.gz",
            raw_sha256="0" * 64,
        )
        return parse_rosters_html(body, lineage=lineage)

    def test_select_target_rosters_on_real_fc27_homepage(self):
        rosters = self._load_real_rosters()
        assert len(rosters) == 32  # 21 edition finals + 11 older FC 27 weekly slices

        current = select_target_rosters(rosters, mode="current")
        assert [r["roster_id"] for r in current] == ["270012"]
        assert current[0]["edition_code"] == "FC27"

        history = select_target_rosters(rosters, mode="history")
        assert len(history) == 20
        ids = {r["roster_id"] for r in history}
        assert "260046" in ids
        assert "070002" in ids
        assert "270012" not in ids
        assert all(not rid.startswith("27") for rid in ids)

        all_rosters = select_target_rosters(rosters, mode="all")
        assert len(all_rosters) == 21
        assert all_rosters[0]["roster_id"] == "270012"
        assert all_rosters[-1]["roster_id"] == "070002"

    def test_filter_male_leagues_and_fail_closed_refusal(self):
        leagues = [
            {"league_id": 13, "league_name": "Premier League", "gender": "male"},
            {"league_id": 2216, "league_name": "Barclays WSL", "gender": "female"},
            {"league_id": 78, "league_name": "Men's National Teams", "gender": "male"},
        ]
        male = filter_male_leagues(leagues)
        assert [l["league_id"] for l in male] == [13, 78]

        with pytest.raises(ValueError, match="No male leagues"):
            filter_male_leagues([leagues[1]])

        with pytest.raises(ValueError, match="Non-male league refused"):
            plan_players_listing("270012", male_leagues=leagues)

        with pytest.raises(ValueError, match="Non-male league refused"):
            plan_deep_cards("270012", male_leagues=leagues)

    def test_plan_builders_separate_cadences_and_include_91_cols(self):
        boot = plan_rosters_bootstrap()
        assert len(boot) == 1
        assert boot[0].endpoint == "rosters"
        assert "hl=en-US" in boot[0].url and "gender=0" in boot[0].url

        lg = plan_leagues("270012")
        assert len(lg) == 1
        assert lg[0].endpoint == "leagues"
        assert "r=270012" in lg[0].url

        male = [{"league_id": 13, "league_name": "Premier League", "gender": "male"}]
        plist = plan_players_listing("270012", male_leagues=male)
        assert len(plist) == 1
        assert plist[0].endpoint == "players_list"
        assert plist[0].url.count("showCol%5B%5D=") == len(ALL_91_SHOW_COLS)
        assert "gender=0" in plist[0].url

        logs = plan_player_changelogs("270012", [{"player_id": 252371, "player_slug": "jude-bellingham"}])
        assert len(logs) == 1
        assert logs[0].endpoint == "player_changelog"
        assert "/player/252371/jude-bellingham/changeLog" in logs[0].url

        deep = plan_deep_cards("270012", male_leagues=male, team_ids=[9], player_ids=[252371])
        assert [i.endpoint for i in deep] == ["teams_list", "team_card", "player_card"]
        assert deep[0].url.count("showCol%5B%5D=") == len(TEAM_LIST_SHOW_COLS)

    def test_checkpoint_store_resumes_without_refetching(self, tmp_path):
        cp = SoFIFACheckpointStore(tmp_path / "cp", run_id="run-1", roster_id="270012")
        raw_store = SoFIFARawStore(tmp_path / "raw")
        parser = SoFIFAReplayParser(batch_id="b-cp")
        writer = MagicMock()
        writer.commit_batch.side_effect = lambda rows, spec: MagicMock(skipped_idempotent=False)

        home_bytes = gzip.open(FIXTURES_DIR / "fc27_home_270012.html.gz", "rb").read()
        calls: list[str] = []

        def fake_get(url: str, _timeout: float):
            calls.append(url)
            return 200, home_bytes, {"Content-Type": "text/html"}

        transport = SoFIFATransport(http_get=fake_get, min_interval_s=0.0, jitter_s=0.0)
        plan = plan_rosters_bootstrap()

        r1 = run_collect_with_checkpoints(
            plan,
            checkpoint_store=cp,
            transport=transport,
            raw_store=raw_store,
            parser=parser,
            writer=writer,
        )
        assert r1.planned == 1 and r1.failed == 0
        assert len(calls) == 1
        assert cp.is_completed(plan[0].item_id)

        # Reload from disk and verify completed item is skipped.
        cp2 = SoFIFACheckpointStore(tmp_path / "cp", run_id="run-1", roster_id="270012")
        r2 = run_collect_with_checkpoints(
            plan,
            checkpoint_store=cp2,
            transport=transport,
            raw_store=raw_store,
            parser=parser,
            writer=writer,
        )
        assert r2.planned == 0
        assert len(calls) == 1
        assert len(cp2.to_replay_entries()) == 1
