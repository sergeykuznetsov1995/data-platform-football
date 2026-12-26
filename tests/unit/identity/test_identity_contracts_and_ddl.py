"""Tests for policy.yaml, dictionaries, normalizers, and DuckDB/PyIceberg DDL."""

from __future__ import annotations

from pathlib import Path

import duckdb
import yaml

from identity.contracts import (
    classify_stratum,
    load_countries,
    load_policy,
    normalize_country,
    normalize_name,
    normalize_season,
)
from identity.schemas import IDENTITY_TABLES, IDENTITY_VIEWS, apply_ddl, pyiceberg_schemas

REPO_ROOT = Path(__file__).resolve().parents[3]


def test_policy_thresholds_are_exact_numbers_no_ranges():
    policy = load_policy()
    assert policy["thresholds"]
    for key, val in policy["thresholds"].items():
        assert isinstance(val, (int, float)) and not isinstance(val, bool), (
            f"Threshold {key} must be numeric, got {val!r}"
        )
    # Key policy invariants
    assert policy["hard_vetoes"]["confirmed_dob_conflict"]["exempt_soft_fields"] == [
        "fbref.birth_year"
    ]
    assert policy["within_source_duplicate_policy"]["allow_auto_merge_same_source"] is False
    assert policy["within_source_duplicate_policy"]["missing_source_id_behavior"] == "mark_stale"
    assert policy["external_evidence"]["fpl_id_map"]["publish_to_lake"] is False
    assert policy["external_evidence"]["fpl_id_map"]["commit_to_git"] is False
    assert policy["external_evidence"]["canonical_id_sources"] == []
    assert policy["human_decisions_as_raw"]["d_tier_blocks_pipeline"] is False


def test_countries_aligned_with_medallion_country_codes():
    med = yaml.safe_load(
        (REPO_ROOT / "configs" / "medallion" / "country_codes.yaml").read_text(encoding="utf-8")
    )["countries"]
    ident = load_countries()["countries"]
    med_codes = {r["code"] for r in med}
    ident_codes = {r["fifa_code"] for r in ident}
    assert med_codes == ident_codes
    # UK home nations stay distinct
    assert normalize_country("ENG")["iso2"] == "GB-ENG"
    assert normalize_country("SCO")["iso2"] == "GB-SCT"
    assert normalize_country("WAL")["iso2"] == "GB-WLS"
    assert normalize_country("NIR")["iso2"] == "GB-NIR"
    assert normalize_country("eng ENG")["fifa_code"] == "ENG"
    assert normalize_country("DEU")["fifa_code"] == "GER"
    assert normalize_country("NLD")["fifa_code"] == "NED"


def test_normalize_name_season_and_stratum():
    assert normalize_name("Łukasz Fabiański Jr.", kind="person") == "lukasz fabianski"
    assert normalize_name("Müller", kind="person") == "muller"
    assert normalize_name("Сергей", kind="person") == "sergey"
    assert normalize_name("FC Bayern München", kind="club") == "bayern munchen"

    assert normalize_season("2023/24") == ("2023-24", "full", "split_year")
    assert normalize_season("2324") == ("2023-24", "full", "split_year")
    assert normalize_season("2024") == ("2024", "full", "calendar_year")
    assert normalize_season("2026 - Apertura", parent_season_key="2026") == (
        "2026",
        "Apertura",
        "calendar_year",
    )

    assert classify_stratum(tier=1, gender="male", age_group="senior") == ("top_leagues", [])
    assert classify_stratum(tier=2, gender="male", age_group="senior") == ("lower_leagues", [])
    assert classify_stratum(tier=1, gender="male", age_group="u21") == ("youth_reserves", [])
    assert classify_stratum(tier=1, gender="female", age_group="senior") == ("women", [])
    st, tags = classify_stratum(
        tier=1,
        gender="male",
        age_group="senior",
        competition_type="friendly",
        is_neutral_venue=True,
        match_status="abandoned",
    )
    assert st == "top_leagues"
    assert set(tags) == {"friendly", "neutral_venue", "abandoned"}


def test_ddl_executes_in_duckdb_and_matches_pyiceberg_schemas():
    con = duckdb.connect(":memory:")
    apply_ddl(con)
    objs = {
        row[0]: row[1]
        for row in con.execute(
            "SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = 'main'"
        ).fetchall()
    }
    con.close()

    for t in IDENTITY_TABLES:
        assert objs.get(t) == "BASE TABLE", f"Missing table {t}"
    for v in IDENTITY_VIEWS:
        assert objs.get(v) == "VIEW", f"Missing view {v}"

    ice_schemas = pyiceberg_schemas()
    assert tuple(sorted(ice_schemas.keys())) == tuple(sorted(IDENTITY_TABLES))
