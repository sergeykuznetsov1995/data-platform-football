from __future__ import annotations

import re
from pathlib import Path

import yaml

from scrapers.whoscored.parsers import PARSER_VERSION
from scrapers.whoscored.repository import WHOSCORED_BUSINESS_COLUMN_CONTRACTS


ROOT = Path(__file__).resolve().parents[3]
OPENMETADATA = ROOT / "configs" / "openmetadata"
DESCRIPTIONS = OPENMETADATA / "descriptions"


def _fqn(path: Path) -> str:
    spec = yaml.safe_load(path.read_text(encoding="utf-8"))
    return spec["table"]["fullyQualifiedName"]


def test_whoscored_canonical_views_are_ingested_with_view_lineage():
    metadata = (OPENMETADATA / "trino_ingestion.yaml").read_text()
    lineage = (OPENMETADATA / "trino_lineage.yaml").read_text()

    assert "includeViews: true" in metadata
    assert "processViewLineage: true" in lineage


def test_whoscored_serving_boundaries_have_openmetadata_descriptions():
    expected = {
        "bronze_whoscored_competitions_current.yaml": (
            "bronze.whoscored_competitions_current"
        ),
        "bronze_whoscored_stages_current.yaml": "bronze.whoscored_stages_current",
        "bronze_whoscored_schedule_current.yaml": "bronze.whoscored_schedule_current",
        "bronze_whoscored_match_incidents_current.yaml": (
            "bronze.whoscored_match_incidents_current"
        ),
        "bronze_whoscored_match_bets_current.yaml": (
            "bronze.whoscored_match_bets_current"
        ),
        "bronze_whoscored_matches_current.yaml": "bronze.whoscored_matches_current",
        "bronze_whoscored_events_current.yaml": "bronze.whoscored_events_current",
        "bronze_whoscored_lineups_current.yaml": "bronze.whoscored_lineups_current",
        "bronze_whoscored_substitutions_current.yaml": (
            "bronze.whoscored_substitutions_current"
        ),
        "bronze_whoscored_formations_current.yaml": (
            "bronze.whoscored_formations_current"
        ),
        "bronze_whoscored_team_match_stats_current.yaml": (
            "bronze.whoscored_team_match_stats_current"
        ),
        "bronze_whoscored_player_match_stats_current.yaml": (
            "bronze.whoscored_player_match_stats_current"
        ),
        "bronze_whoscored_team_stage_stats_current.yaml": (
            "bronze.whoscored_team_stage_stats_current"
        ),
        "bronze_whoscored_player_stage_stats_current.yaml": (
            "bronze.whoscored_player_stage_stats_current"
        ),
        "bronze_whoscored_missing_players_current.yaml": (
            "bronze.whoscored_missing_players_current"
        ),
        "bronze_whoscored_event_type_dictionary_current.yaml": (
            "bronze.whoscored_event_type_dictionary_current"
        ),
        "bronze_whoscored_player_characteristics_current.yaml": (
            "bronze.whoscored_player_characteristics_current"
        ),
    }

    for filename, suffix in expected.items():
        path = DESCRIPTIONS / filename
        assert path.is_file(), filename
        assert _fqn(path).endswith(suffix)


def test_deprecated_season_stages_metadata_is_removed():
    corpus = "\n".join(
        path.read_text(encoding="utf-8") for path in DESCRIPTIONS.glob("*.yaml")
    )

    assert not (DESCRIPTIONS / "bronze_whoscored_season_stages.yaml").exists()
    assert "whoscored_season_stages" not in corpus


def test_whoscored_consumers_document_manifest_backed_schedule_view():
    for filename in (
        "silver_whoscored_player_unavailable.yaml",
        "fct_team_match_audit.yaml",
        "fct_team_season_stats.yaml",
    ):
        text = (DESCRIPTIONS / filename).read_text(encoding="utf-8")
        assert "bronze.whoscored_schedule_current" in text


def test_whoscored_bronze_descriptions_track_the_runtime_parser_version():
    version = PARSER_VERSION.rsplit("-v", 1)[-1]
    for filename in (
        "bronze_whoscored_events.yaml",
        "bronze_whoscored_events_current.yaml",
        "bronze_whoscored_lineups_current.yaml",
        "bronze_whoscored_missing_players.yaml",
        "bronze_whoscored_missing_players_current.yaml",
        "bronze_whoscored_schedule.yaml",
        "bronze_whoscored_schedule_current.yaml",
        "bronze_whoscored_stages_current.yaml",
    ):
        text = (DESCRIPTIONS / filename).read_text(encoding="utf-8")
        assert f"parser v{version}" in text, filename


def test_whoscored_event_id_descriptions_match_bigint_storage_contract():
    text = (DESCRIPTIONS / "bronze_whoscored_events.yaml").read_text(encoding="utf-8")
    assert "Глобально уникальный Opta `id`" in text
    assert "team-local sequence; не является FK" in text
    assert "ID связанного игрока (bigint" in text


def test_whoscored_physical_tables_and_manifest_columns_match_repository_contracts():
    version = PARSER_VERSION.rsplit("-v", 1)[-1]
    physical_tables = (
        "whoscored_competitions",
        "whoscored_schedule",
        "whoscored_matches",
        "whoscored_events",
        "whoscored_lineups",
        "whoscored_substitutions",
        "whoscored_formations",
        "whoscored_team_match_stats",
        "whoscored_player_match_stats",
        "whoscored_missing_players",
        "whoscored_event_type_dictionary",
        "whoscored_player_characteristics",
        "whoscored_player_profile_versions",
    )
    for table_name in physical_tables:
        path = DESCRIPTIONS / f"bronze_{table_name}.yaml"
        assert path.is_file(), path.name
        spec = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert spec["table"]["fullyQualifiedName"] == (
            f"trino_iceberg.iceberg.bronze.{table_name}"
        )
        assert f"parser v{version}" in spec["table"]["description"], path.name
        contract_cols = set(WHOSCORED_BUSINESS_COLUMN_CONTRACTS[table_name])
        yaml_cols = {c["name"] for c in (spec.get("columns") or [])}
        assert yaml_cols <= contract_cols, (
            f"{path.name} documents unknown columns: {sorted(yaml_cols - contract_cols)}"
        )

    manifest_spec = yaml.safe_load(
        (DESCRIPTIONS / "bronze_whoscored_match_ingest_manifest.yaml").read_text(
            encoding="utf-8"
        )
    )
    assert manifest_spec["table"]["fullyQualifiedName"] == (
        "trino_iceberg.iceberg.bronze.whoscored_match_ingest_manifest"
    )
    assert f"parser v{version}" in manifest_spec["table"]["description"]

    for tz_file in ("bronze_whoscored_schedule.yaml", "bronze_whoscored_matches.yaml"):
        spec = yaml.safe_load((DESCRIPTIONS / tz_file).read_text(encoding="utf-8"))
        by_name = {c["name"]: c["description"] for c in spec["columns"]}
        assert "Europe/London" in by_name["start_time"], tz_file


def test_whoscored_bronze_passport_retires_954_runbook_and_resolves_links():
    ops = ROOT / "docs" / "operations"
    passport = ops / "whoscored-bronze.md"
    retired_notice = ops / "whoscored-production.md"
    known_missing = (
        ROOT / "docs" / "decisions" / "whoscored-events-backfill-known-missing.md"
    )

    assert passport.is_file()
    passport_text = passport.read_text(encoding="utf-8")
    for marker in (
        "whoscored-1017-runtime",
        "src_whoscored",
        "request_ledger.day.json",
        "02.07.2026",
        "28.07.2026",
        "24.09.2026",
        "16–19.11.2026",
        "#1489",
    ):
        assert marker in passport_text, marker

    notice_text = retired_notice.read_text(encoding="utf-8")
    assert "RETIRED" in notice_text
    assert "whoscored-bronze.md" in notice_text
    assert "This document is the deploy and acceptance contract" not in notice_text
    assert "```bash" not in notice_text

    km_text = known_missing.read_text(encoding="utf-8")
    assert "17,901 / 17,927" in km_text
    assert "99.85%" in km_text

    for doc_path in (passport, retired_notice, ops / "README.md"):
        content = doc_path.read_text(encoding="utf-8")
        for target in re.findall(r"\]\(([^)#]+)(?:#[^)]*)?\)", content):
            if target.startswith(("http://", "https://", "mailto:")):
                continue
            resolved = (doc_path.parent / target).resolve()
            assert resolved.exists(), f"broken link {target!r} in {doc_path.name}"
