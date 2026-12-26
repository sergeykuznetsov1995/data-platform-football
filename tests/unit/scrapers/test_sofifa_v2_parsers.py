"""Golden-fixture tests for all 7 SoFIFA v2 Bronze tables and offline replay parity."""

from __future__ import annotations

import gzip
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

from scrapers.base.pyiceberg_writer import rows_to_aligned_arrow
from scrapers.base.raw_pipeline import (
    PlanItem,
    TableBatch,
    run_collect,
    run_replay,
    verify_replay_parity,
)
from scrapers.sofifa_v2 import (
    LEAGUE_TABLE,
    LineageContext,
    PLAYER_CHANGELOG_TABLE,
    PLAYER_ROLE_TABLE,
    PLAYER_TABLE,
    ROSTER_TABLE,
    SQUAD_TABLE,
    SoFIFAParseError,
    SoFIFARawStore,
    SoFIFAReplayParser,
    SoFIFATransport,
    TABLE_CONTRACTS,
    TEAM_TABLE,
    parse_leagues_payload,
    parse_player_card_html,
    parse_player_changelog_html,
    parse_players_list_html,
    parse_role_cell_text,
    parse_rosters_html,
    parse_team_card_html,
    parse_teams_list_html,
)

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "sofifa_v2"


def _lineage() -> LineageContext:
    return LineageContext(
        batch_id="golden-test",
        fetched_at=datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc),
        raw_uri="file:///fixture",
        raw_sha256="a" * 64,
    )


class TestRealFC27HomepageGolden:
    def test_parses_real_rosters_and_75_players_without_delta_concatenation(self):
        body = gzip.open(FIXTURES / "fc27_home_270012.html.gz", "rb").read()
        rosters = parse_rosters_html(body, lineage=_lineage())
        assert len(rosters) == 32
        by_id = {r["roster_id"]: r for r in rosters}
        assert by_id["270012"]["edition_code"] == "FC27"
        assert by_id["270012"]["roster_date"] == date(2026, 12, 16)
        assert by_id["270012"]["is_edition_final"] is True
        assert by_id["270011"]["is_edition_final"] is False
        assert by_id["070002"]["edition_code"] == "FIFA07"
        assert by_id["070002"]["is_edition_final"] is True

        players, roles = parse_players_list_html(body, roster_id=None, lineage=_lineage())
        assert len(players) == 75
        assert roles == ()  # default homepage view omits ro1..ro9
        assert all(p["roster_id"] == "270012" for p in players)
        assert all(p["overall_rating"] <= 99 for p in players)
        assert all(p["potential"] <= 99 for p in players)

        by_name = {p["full_name"]: p for p in players}
        martim = by_name["Martim Moreira Fernandes"]
        assert martim["overall_rating"] == 77
        assert martim["overall_delta"] == 1
        assert martim["potential"] == 87
        assert martim["potential_delta"] == 1
        assert martim["club_team_id"] == 236
        assert martim["contract_start_year"] == 2022
        assert martim["contract_valid_until"] == 2030
        assert martim["wage_eur"] == 7_000
        assert martim["value_eur"] == 11_000_000
        assert martim["total_stats"] == 1996

        maza = by_name["Ibrahim Maza"]
        assert maza["nationality_name"] == "Algeria"
        assert maza["secondary_nationality_name"] == "Germany"
        assert maza["overall_rating"] == 82
        assert maza["potential"] == 88

        # Confirm real loaned player cell parsed cleanly.
        loaned = [p for p in players if p["loaned_from_team_id"] is not None]
        assert len(loaned) >= 1
        assert any(
            p["player_id"] == 72159
            and p["club_team_id"] == 31
            and p["loaned_from_team_id"] == 18
            and p["loan_date_end_raw"] == "Jun 30, 2027"
            for p in loaned
        )

    def test_preserves_authentic_roster_id_from_player_href_when_listing_mixes_editions(self):
        mixed_html = (
            b'<html><body><table><tbody>'
            b'<tr><td><a href="/player/258879/maximilian-pusswald/240050/" data-tippy-content="Maximilian Pu\xc3\x9fwald">M. Pu\xc3\x9fwald</a></td>'
            b'<td data-col="oa"><em>65</em></td><td data-col="pt"><em>68</em></td>'
            b'<td><div class="sub nowrap">Free</div></td></tr>'
            b'</tbody></table></body></html>'
        )
        players, _ = parse_players_list_html(mixed_html, roster_id="270012", lineage=_lineage())
        assert players[0]["roster_id"] == "240050"
        assert players[0]["player_id"] == 258879


class TestAllSevenTablesGolden:
    def test_leagues_filters_out_women_in_json_and_html(self):
        json_rows = parse_leagues_payload(
            (FIXTURES / "leagues_api_270012.json").read_bytes(),
            roster_id="270012",
            lineage=_lineage(),
        )
        assert [r["league_id"] for r in json_rows] == [13, 14, 39, 53, 78]
        assert all(r["gender"] == "male" for r in json_rows)
        assert {r["league_id"]: r["competition_type"] for r in json_rows}[78] == "national"

        html_rows = parse_leagues_payload(
            (FIXTURES / "leagues_page_270012.html").read_bytes(),
            roster_id="270012",
            lineage=_lineage(),
        )
        assert [r["league_id"] for r in html_rows] == [13, 16, 78]
        assert all(r["gender"] == "male" for r in html_rows)

        # Ensure "liga f" matches only the women's league, not "Liga FUTVE".
        boundary_json = (
            b'{"data":[{"id":1,"name":"Liga FUTVE","country":"Venezuela"},'
            b'{"id":2,"name":"Liga F","country":"Spain"}]}'
        )
        b_rows = parse_leagues_payload(boundary_json, roster_id="270012", lineage=_lineage())
        assert [r["league_id"] for r in b_rows] == [1]

    def test_empty_or_mismatched_pi_cell_does_not_corrupt_player_id(self):
        empty_pi = (
            b'<html><body><table><tbody>'
            b'<tr><td><a href="/player/12345/test-player/270012/">T. Player</a></td>'
            b'<td data-col="pi"></td><td data-col="oa"><em>75</em></td></tr>'
            b'</tbody></table></body></html>'
        )
        ps, _ = parse_players_list_html(empty_pi, roster_id="270012", lineage=_lineage())
        assert ps[0]["player_id"] == 12345

        mismatch_pi = empty_pi.replace(b'data-col="pi"></td>', b'data-col="pi">99999</td>')
        import pytest
        with pytest.raises(SoFIFAParseError, match="does not match player URL id"):
            parse_players_list_html(mismatch_pi, roster_id="270012", lineage=_lineage())

    def test_changelog_blocks_without_roster_links_do_not_collapse(self):
        html = (
            b'<html><body>'
            b'<div class="card"><h5>FC27 Dec 16, 2026</h5><ul><li>Overall rating: 89 -> 90</li></ul></div>'
            b'<div class="card"><h5>FC27 Nov 3, 2026</h5><ul><li>Overall rating: 88 -> 89</li></ul></div>'
            b'</body></html>'
        )
        rows = parse_player_changelog_html(
            html, player_id=252371, default_roster_id="270012", lineage=_lineage()
        )
        assert len(rows) == 2
        assert {r["roster_id"] for r in rows} == {"FC27:2026-12-16", "FC27:2026-11-03"}

    def test_players_showcol_91_and_4_team_cell_patterns(self):
        players, roles = parse_players_list_html(
            (FIXTURES / "players_showcol_270012.html").read_bytes(),
            roster_id="270012",
            lineage=_lineage(),
        )
        assert len(players) == 4
        by_id = {p["player_id"]: p for p in players}

        jb = by_id[252371]
        assert jb["overall_rating"] == 90 and jb["overall_delta"] == 1
        assert jb["potential"] == 94 and jb["potential_delta"] == -1
        assert jb["best_overall"] == 91 and jb["best_position"] == "CAM"
        assert jb["height_cm"] == 186 and jb["weight_kg"] == 75
        assert jb["wage_eur"] == 320_000
        assert jb["value_eur"] == 174_500_000
        assert jb["release_clause_eur"] == 370_800_000
        assert jb["attack_position"] == 91 and jb["gk_positioning"] == 5
        assert jb["dribbling"] == 89 and jb["dribbling_agg"] == 87
        assert jb["playstyles"] == "Incisive pass, Intercept"
        assert jb["playstyles_plus"] == "Relentless +"
        assert jb["accelerate_type"] == "Controlled"
        assert jb["club_position"] == "CAM" and jb["club_kit_number"] == 5
        assert jb["is_free_agent"] is False

        jb_roles = [r for r in roles if r["player_id"] == 252371]
        assert [(r["slot"], r["position_code"], r["role_name"], r["role_level"]) for r in jb_roles] == [
            (1, "CAM", "Shadow Striker", "++"),
            (2, "CM", "Box-to-Box", "+"),
            (3, "CM", "Playmaker", "+"),
            (4, "CAM", "Half-Winger", "base"),
        ]

        loaned = by_id[299001]
        assert loaned["club_team_id"] == 112172
        assert loaned["loaned_from_team_id"] == 1808
        assert loaned["loaned_from_team_name"] == "Brighton & Hove Albion"
        assert loaned["loan_date_end_raw"] == "Jun 30, 2027"
        assert loaned["is_free_agent"] is False

        free_nat = by_id[299002]
        assert free_nat["is_free_agent"] is True
        assert free_nat["club_team_id"] is None
        assert free_nat["national_team_id"] == 111108
        assert free_nat["national_team_name"] == "Peru"

        pure_free = by_id[299003]
        assert pure_free["is_free_agent"] is True
        assert pure_free["club_team_id"] is None
        assert pure_free["national_team_id"] is None

    def test_role_cell_parser(self):
        assert parse_role_cell_text("RB Fullback ++") == ("RB", "Fullback", "++")
        assert parse_role_cell_text("GK Goalkeeper +") == ("GK", "Goalkeeper", "+")
        assert parse_role_cell_text("CAM Half-Winger") == ("CAM", "Half-Winger", "base")
        assert parse_role_cell_text("") is None

    def test_player_card_outfield_and_gk(self):
        jb, jb_roles = parse_player_card_html(
            (FIXTURES / "player_card_outfield_270012.html").read_bytes(),
            player_id=None,
            roster_id=None,
            lineage=_lineage(),
        )
        assert jb["player_id"] == 252371 and jb["roster_id"] == "270012"
        assert jb["source_tier"] == "card"
        assert jb["preferred_foot"] == "Right"
        assert jb["weak_foot"] == 4 and jb["skill_moves"] == 4 and jb["international_reputation"] == 4
        assert jb["pace"] == 83 and jb["dribbling_agg"] == 87 and jb["dribbling"] == 89
        assert jb["attack_position"] == 91 and jb["gk_positioning"] == 5
        assert jb["accelerate_type"] == "Controlled"
        assert jb["playstyles_plus"] == "Relentless +"
        assert jb["playstyles"] == "Incisive Pass, Intercept"
        assert jb["specialities"] == "Engine, Complete Midfielder"
        assert jb["loaned_from_team_id"] == 22
        assert jb["national_team_id"] == 1318 and jb["national_kit_number"] == 10
        assert [(r["position_code"], r["role_name"], r["role_level"], r["focus"]) for r in jb_roles] == [
            ("CAM", "Shadow Striker", "++", "Attack"),
            ("CM", "Box-to-Box", "+", "Balanced"),
        ]

        gk, gk_roles = parse_player_card_html(
            (FIXTURES / "player_card_gk_270012.html").read_bytes(),
            player_id=None,
            roster_id=None,
            lineage=_lineage(),
        )
        assert gk["player_id"] == 192119
        assert gk["gk_diving"] == 85 and gk["gk_positioning"] == 88 and gk["gk_reflexes"] == 90
        assert gk["attack_position"] == 13 and gk["dribbling"] == 14 and gk["dribbling_agg"] == 90
        assert gk_roles[0]["focus"] == "Defend"

    def test_player_changelog_disambiguates_additions_and_deltas(self):
        rows = parse_player_changelog_html(
            (FIXTURES / "player_changelog_270012.html").read_bytes(),
            player_id=None,
            default_roster_id=None,
            lineage=_lineage(),
        )
        assert len(rows) == 7
        by_key = {(r["roster_id"], r["field_name"]): r for r in rows}
        ovr = by_key[("270012", "Overall rating")]
        assert ovr["old_value"] == "89" and ovr["new_value"] == "90" and ovr["delta"] == 1
        assert ovr["change_date"] == date(2026, 12, 16)
        assert by_key[("270012", "PlayStyles: Relentless +")]["new_value"] == "added"
        assert by_key[("270012", "PlayStyles: Power Shot")]["new_value"] == "removed"
        assert by_key[("270006", "Potential")]["delta"] == -1
        assert by_key[("270006", "Positions")]["new_value"] == "CAM, CM"

    def test_teams_list_and_team_card_with_squad_roles(self):
        tlist = parse_teams_list_html(
            (FIXTURES / "teams_list_13_270012.html").read_bytes(),
            roster_id="270012",
            league_id=13,
            lineage=_lineage(),
            league_name="Premier League",
        )
        assert len(tlist) == 2
        liv = tlist[0]
        assert liv["team_id"] == 9 and liv["overall_rating"] == 85
        assert liv["transfer_budget_eur"] == 110_000_000
        assert liv["club_worth_eur"] == 4_200_000_000
        assert liv["starting_xi_avg_age"] == 26.4

        team, squad = parse_team_card_html(
            (FIXTURES / "team_card_9_270012.html").read_bytes(),
            team_id=None,
            roster_id=None,
            lineage=_lineage(),
        )
        assert team["team_id"] == 9 and team["source_tier"] == "card"
        assert team["formation"] == "4-2-3-1"
        assert team["defensive_style"] == "High Line"
        assert team["defensive_depth"] == 70
        assert team["rival_team_id"] == 11
        assert team["home_stadium"] == "Anfield"
        assert "captain" in team["tactics_json"]

        assert len(squad) == 4
        by_pid = {s["player_id"]: s for s in squad}
        assert by_pid[212831]["position_code"] == 0 and by_pid[212831]["squad_role"] == "starting_xi"
        assert by_pid[299100]["position_code"] == 28 and by_pid[299100]["squad_role"] == "sub"
        assert by_pid[299100]["is_on_loan"] is True and by_pid[299100]["loaned_from_team_id"] == 236
        assert by_pid[299101]["position_code"] == 29 and by_pid[299101]["squad_role"] == "reserve"

    def test_end_to_end_collect_raw_store_replay_100_percent_parity_all_7_tables(self, tmp_path):
        responses = {
            "https://sofifa.com/?gender=0&hl=en-US": gzip.open(FIXTURES / "fc27_home_270012.html.gz", "rb").read(),
            "https://sofifa.com/api/league?hl=en-US&r=270012": (FIXTURES / "leagues_api_270012.json").read_bytes(),
            "https://sofifa.com/players?gender=0&hl=en-US&r=270012": (FIXTURES / "players_showcol_270012.html").read_bytes(),
            "https://sofifa.com/player/252371/jude-bellingham/changeLog?hl=en-US": (FIXTURES / "player_changelog_270012.html").read_bytes(),
            "https://sofifa.com/team/9/?hl=en-US&r=270012": (FIXTURES / "team_card_9_270012.html").read_bytes(),
        }
        plan = (
            PlanItem("rosters:bootstrap", "rosters", "https://sofifa.com/?gender=0&hl=en-US", {"roster_id": "bootstrap"}),
            PlanItem("leagues:270012", "leagues", "https://sofifa.com/api/league?hl=en-US&r=270012", {"roster_id": "270012"}),
            PlanItem("players_list:270012", "players_list", "https://sofifa.com/players?gender=0&hl=en-US&r=270012", {"roster_id": "270012"}),
            PlanItem("player_changelog:270012:252371", "player_changelog", "https://sofifa.com/player/252371/jude-bellingham/changeLog?hl=en-US", {"roster_id": "270012", "player_id": "252371"}),
            PlanItem("team_card:270012:9", "team_card", "https://sofifa.com/team/9/?hl=en-US&r=270012", {"roster_id": "270012", "team_id": "9"}),
        )

        raw_store = SoFIFARawStore(tmp_path / "raw")
        parser = SoFIFAReplayParser(batch_id="parity-batch")
        transport = SoFIFATransport(
            http_get=lambda url, _t: (200, responses[url], {"Content-Type": "text/html"}),
            min_interval_s=0.0,
            jitter_s=0.0,
            page_step=10,
        )

        live_batches: list[TableBatch] = []
        live_writer = MagicMock()

        def capture_live(rows, spec):
            # Verify every single produced row aligns cleanly to its PyArrow Bronze schema.
            rows_to_aligned_arrow(rows, TABLE_CONTRACTS[spec.table].schema)
            live_batches.append(TableBatch(spec=spec, rows=tuple(rows)))
            return MagicMock(skipped_idempotent=False)

        live_writer.commit_batch.side_effect = capture_live

        collect_report = run_collect(
            plan,
            transport=transport,
            raw_store=raw_store,
            parser=parser,
            writer=live_writer,
        )
        assert collect_report.failed == 0
        assert collect_report.raw_saved == 5

        replay_batches: list[TableBatch] = []
        replay_writer = MagicMock()

        def capture_replay(rows, spec):
            replay_batches.append(TableBatch(spec=spec, rows=tuple(rows)))
            return MagicMock(skipped_idempotent=False)

        replay_writer.commit_batch.side_effect = capture_replay

        entries = raw_store.list_replay_entries()
        replay_report = run_replay(
            entries,
            raw_store=raw_store,
            parser=parser,
            writer=replay_writer,
        )
        assert replay_report.failed == 0

        parity = verify_replay_parity(live_batches, replay_batches)
        expected_tables = {
            f"iceberg.bronze.{name}"
            for name in (
                ROSTER_TABLE,
                LEAGUE_TABLE,
                PLAYER_TABLE,
                PLAYER_ROLE_TABLE,
                PLAYER_CHANGELOG_TABLE,
                TEAM_TABLE,
                SQUAD_TABLE,
            )
        }
        assert set(parity.keys()) == expected_tables
        for tbl, stats in parity.items():
            assert stats["count"] > 0, tbl
            assert stats["count"] == stats["natural_keys"], tbl
