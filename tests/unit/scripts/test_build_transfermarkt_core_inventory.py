"""Unit tests for the Transfermarkt core scope inventory builder."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path

import pytest

from dags.scripts import build_transfermarkt_core_inventory as builder
from dags.scripts import run_transfermarkt_bronze_cycle as cycle
from dags.scripts import stage_transfermarkt_bronze_cycle as stage
from scrapers.transfermarkt.registry import deterministic_scope_id


pytestmark = pytest.mark.unit


def _row(
    competition_id: str,
    *,
    slug: str,
    name: str,
    edition_id: str = "2026",
    canonical_season: str = "2627",
    is_current: bool = True,
    classification_status: str = "eligible",
    competition_type: str = "league",
    team_type: str = "club",
    source_url: str | None = None,
) -> dict[str, object]:
    route = "pokalwettbewerb" if competition_type != "league" else "wettbewerb"
    return {
        "competition_id": competition_id,
        "slug": slug,
        "name": name,
        "edition_id": edition_id,
        "canonical_season": canonical_season,
        "is_current": is_current,
        "classification_status": classification_status,
        "competition_type": competition_type,
        "team_type": team_type,
        "source_url": source_url
        or f"https://www.transfermarkt.com/{slug}/startseite/{route}/{competition_id}",
    }


def _sample_registry_rows() -> list[dict[str, object]]:
    return [
        _row("NL1", slug="eredivisie", name="Eredivisie"),
        _row("FR1", slug="ligue-1", name="Ligue 1"),
        _row("GB1", slug="premier-league", name="Premier League"),
        _row("GB1", slug="premier-league", name="Premier League", edition_id="2025", canonical_season="2526", is_current=False),
        _row("ES1", slug="laliga", name="LaLiga"),
        _row("L1", slug="bundesliga", name="Bundesliga"),
        _row("IT1", slug="serie-a", name="Serie A"),
        _row("UNK1", slug="mystery", name="Mystery", classification_status="unknown"),
        _row(
            "FAC",
            slug="fa-cup",
            name="FA Cup",
            competition_type="domestic_cup",
        ),
        _row(
            "FIWC",
            slug="weltmeisterschaft",
            name="World Cup",
            edition_id="2025",
            canonical_season="2526",
            competition_type="national_team",
            team_type="national_team",
        ),
        _row(
            "EURO",
            slug="europameisterschaft",
            name="EURO",
            edition_id="2024",
            canonical_season="2425",
            competition_type="national_team",
            team_type="national_team",
        ),
    ]


def test_select_registry_competitions_filters_and_orders_top5_first():
    selected = builder.select_registry_competitions(_sample_registry_rows())
    ids = [row["competition_id"] for row in selected]
    assert ids == ["GB1", "ES1", "IT1", "L1", "FR1", "EURO", "FAC", "FIWC", "NL1"]
    assert all(row["classification_status"] == "eligible" for row in selected)
    assert all(row["is_current"] is True for row in selected)


def test_select_registry_competitions_explicit_slice_and_fail_closed_missing():
    selected = builder.select_registry_competitions(
        _sample_registry_rows(), competitions=["FR1", "GB1"]
    )
    assert [row["competition_id"] for row in selected] == ["GB1", "FR1"]

    with pytest.raises(ValueError, match="missing from registry"):
        builder.select_registry_competitions(
            _sample_registry_rows(), competitions=["GB1", "UNK1"]
        )

    with pytest.raises(ValueError, match="cannot be empty"):
        builder.select_registry_competitions(_sample_registry_rows(), competitions=[])


def test_build_competition_section_targets_handles_league_cup_and_national():
    league = _row("GB1", slug="premier-league", name="Premier League")
    league_sections = builder.build_competition_section_targets(
        league, include_sections=["all"]
    )
    assert set(league_sections) == {
        "attendance_editions",
        "club_value_targets",
        "rumour_competitions",
        "referee_directories",
        "section_targets",
    }
    assert league_sections["referee_directories"] == [
        {
            "competition_id": "GB1",
            "edition_id": "2026",
            "slug": "premier-league",
            "route": "wettbewerb",
        }
    ]
    assert league_sections["section_targets"] == [
        {
            "endpoint": "current_injury",
            "url": "https://www.transfermarkt.com/premier-league/verletztespieler/wettbewerb/GB1",
        }
    ]

    cup = _row(
        "FAC", slug="fa-cup", name="FA Cup", competition_type="domestic_cup"
    )
    cup_sections = builder.build_competition_section_targets(
        cup, include_sections=["all"]
    )
    assert cup_sections == {
        "referee_directories": [
            {
                "competition_id": "FAC",
                "edition_id": "2026",
                "slug": "fa-cup",
                "route": "pokalwettbewerb",
            }
        ]
    }

    fiwc = _row(
        "FIWC",
        slug="weltmeisterschaft",
        name="World Cup",
        edition_id="2025",
        canonical_season="2526",
        competition_type="national_team",
        team_type="national_team",
    )
    fiwc_sections = builder.build_competition_section_targets(
        fiwc, include_sections=["national_participants", "referee_directory"]
    )
    assert fiwc_sections["section_targets"] == [
        {
            "endpoint": "national_tournament_participants",
            "url": "https://www.transfermarkt.com/weltmeisterschaft/teilnehmer/pokalwettbewerb/FIWC/saison_id/2025",
        }
    ]

    # EURO is not accepted by national_sections._PARTICIPANT_URL yet; omitted cleanly.
    euro = _row(
        "EURO",
        slug="europameisterschaft",
        name="EURO",
        edition_id="2024",
        canonical_season="2425",
        competition_type="national_team",
        team_type="national_team",
    )
    assert (
        builder.build_competition_section_targets(
            euro, include_sections=["national_participants"]
        )
        == {}
    )


def test_roundtrip_with_stage_registry_prepare_scheduled_plan_and_estimate(
    tmp_path: Path, monkeypatch
):
    now = datetime.now(timezone.utc).replace(microsecond=0)
    valid_from = now - timedelta(hours=1)
    valid_until = now + timedelta(days=14)

    registry_file = tmp_path / "promoted.json"
    registry_file.write_text(
        json.dumps(_sample_registry_rows(), indent=2), encoding="utf-8"
    )
    objects_file = tmp_path / "objects.json"
    objects_file.write_text(
        json.dumps(
            {
                "GB1": {
                    "clubs": ["11:arsenal:Arsenal"],
                    "players": ["316264"],
                    "coaches": ["47620:mikel-arteta"],
                }
            }
        ),
        encoding="utf-8",
    )
    output_file = tmp_path / "inventory.json"
    stage_root = tmp_path / "core-state"

    rc = builder.main(
        [
            "build",
            "--registry-json",
            str(registry_file),
            "--objects-json",
            str(objects_file),
            "--competitions",
            "GB1,FIWC",
            "--include-sections",
            "attendance,club_values,rumours,referee_directory,national_participants,current_injury",
            "--valid-from",
            valid_from.isoformat(),
            "--valid-until",
            valid_until.isoformat(),
            "--output",
            str(output_file),
            "--stage-root",
            str(stage_root),
        ]
    )
    assert rc == 0

    raw_bytes = output_file.read_bytes()
    digest = hashlib.sha256(raw_bytes).hexdigest()
    staged = stage_root / "registry" / f"{digest}.json"
    assert staged.is_file()
    assert staged.read_bytes() == raw_bytes

    doc = json.loads(raw_bytes)
    assert [scope["league"] for scope in doc["scopes"]] == ["GB1", "FIWC"]
    gb1_scope_id = deterministic_scope_id("GB1", "2026")
    fiwc_scope_id = deterministic_scope_id("FIWC", "2025")
    assert [scope["scope_id"] for scope in doc["scopes"]] == [
        gb1_scope_id,
        fiwc_scope_id,
    ]

    estimate = builder.estimate_inventory_requests(doc)
    # GB1: 2 club (squad+coach_history) + 2 player (mv+transfers) + 1 coach_profile + 5 sections = 10
    # FIWC: referee_directory + national_tournament_participants = 2
    assert estimate == {
        "scopes": 2,
        "total_planned_urls": 12,
        "by_scope": {gb1_scope_id: 10, fiwc_scope_id: 2},
    }

    monkeypatch.setenv("TM_CORE_INVENTORY_SHA256", digest)
    plan_path = cycle.prepare_scheduled_plan(
        stage_root, cycle_id="scheduled__2026-11-28T04:00:00+00:00", started_at=now
    )
    assert plan_path.is_file()


def test_estimate_cli_subcommand_outputs_json(tmp_path: Path, capsys):
    now = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)
    scope = builder.build_scope_entry(
        _row("GB1", slug="premier-league", name="Premier League"),
        clubs=["11:arsenal:Arsenal"],
    )
    doc = builder.build_inventory_document(
        [scope], valid_from=now, valid_until=now + timedelta(days=7)
    )
    inv_path = tmp_path / "inv.json"
    inv_path.write_text(json.dumps(doc), encoding="utf-8")

    assert builder.main(["estimate", "--inventory", str(inv_path)]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload == {
        "scopes": 1,
        "total_planned_urls": 2,
        "by_scope": {deterministic_scope_id("GB1", "2026"): 2},
    }


def test_fail_closed_invalid_inputs():
    league = _row("GB1", slug="premier-league", name="Premier League")
    with pytest.raises(ValueError, match="has no clubs"):
        builder.build_scope_entry(league)

    with pytest.raises(ValueError, match="Expected club ID:SLUG"):
        builder.build_scope_entry(league, clubs=["invalid-club"])

    with pytest.raises(ValueError, match="Expected coach ID:SLUG"):
        builder.build_scope_entry(league, coaches=["only-id"])

    valid_scope = builder.build_scope_entry(league, clubs=["11:arsenal:Arsenal"])
    naive = datetime(2026, 11, 28, 12, 0)
    aware = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)
    with pytest.raises(ValueError, match="timezone-aware"):
        builder.build_inventory_document(
            [valid_scope], valid_from=naive, valid_until=aware + timedelta(days=1)
        )
    with pytest.raises(ValueError, match="timezone-aware"):
        builder.build_inventory_document(
            [valid_scope], valid_from=aware, valid_until=aware
        )
    with pytest.raises(ValueError, match="at least one scope"):
        builder.build_inventory_document(
            [], valid_from=aware, valid_until=aware + timedelta(days=1)
        )


def test_stage_registry_compatibility_preserves_canonical_bytes(tmp_path: Path):
    now = datetime(2026, 11, 28, 12, 0, tzinfo=timezone.utc)
    scope = builder.build_scope_entry(
        _row("ES1", slug="laliga", name="LaLiga"),
        players=["316264"],
        sections=builder.build_competition_section_targets(
            _row("ES1", slug="laliga", name="LaLiga"),
            include_sections=["attendance"],
        ),
    )
    doc = builder.build_inventory_document(
        [scope], valid_from=now, valid_until=now + timedelta(days=30)
    )
    inv_path = tmp_path / "es1.json"
    inv_path.write_text(json.dumps(doc), encoding="utf-8")
    staged = stage.stage_registry(tmp_path / "root", inv_path)
    assert staged.read_bytes() == inv_path.read_bytes()
