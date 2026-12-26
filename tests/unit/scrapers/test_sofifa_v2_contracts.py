"""Unit tests for SoFIFA v2 Bronze contracts, schemas, and reference maps."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pytest

from scrapers.sofifa_v2 import (
    ALL_91_SHOW_COLS,
    ALL_TABLE_NAMES,
    BRONZE_DATABASE,
    LEAGUE_TABLE,
    PARSER_VERSION,
    PLAYER_CHANGELOG_TABLE,
    PLAYER_ROLE_TABLE,
    PLAYER_TABLE,
    POSITION_CODE_BY_LABEL,
    ROSTER_TABLE,
    SOURCE_NAME,
    SQUAD_TABLE,
    TABLE_CONTRACTS,
    TEAM_LIST_SHOW_COLS,
    TEAM_TABLE,
    arrow_schema_to_trino_columns,
    build_write_spec,
)


class TestSoFIFAV2Contracts:
    def test_exact_seven_tables_and_metadata(self):
        expected = {
            ROSTER_TABLE,
            LEAGUE_TABLE,
            PLAYER_TABLE,
            PLAYER_ROLE_TABLE,
            PLAYER_CHANGELOG_TABLE,
            TEAM_TABLE,
            SQUAD_TABLE,
        }
        assert set(TABLE_CONTRACTS.keys()) == expected
        assert len(TABLE_CONTRACTS) == 7
        assert SOURCE_NAME == "sofifa"
        assert BRONZE_DATABASE == "bronze"
        assert PARSER_VERSION.startswith("sofifa-v2.")

    def test_natural_keys_match_w02_contract(self):
        assert TABLE_CONTRACTS[ROSTER_TABLE].natural_key == ("roster_id",)
        assert TABLE_CONTRACTS[LEAGUE_TABLE].natural_key == ("roster_id", "league_id")
        assert TABLE_CONTRACTS[PLAYER_TABLE].natural_key == ("player_id", "roster_id")
        assert TABLE_CONTRACTS[PLAYER_ROLE_TABLE].natural_key == ("player_id", "roster_id", "slot")
        assert TABLE_CONTRACTS[PLAYER_CHANGELOG_TABLE].natural_key == ("player_id", "roster_id", "field_name")
        assert TABLE_CONTRACTS[TEAM_TABLE].natural_key == ("team_id", "roster_id")
        assert TABLE_CONTRACTS[SQUAD_TABLE].natural_key == ("team_id", "roster_id", "player_id")

    def test_every_table_partitions_by_string_roster_id_and_has_lineage(self):
        lineage_names = {
            "_source",
            "_ingested_at",
            "_batch_id",
            "_source_fetched_at",
            "raw_uri",
            "raw_sha256",
            "parser_version",
        }
        for name, contract in TABLE_CONTRACTS.items():
            assert contract.partition_spec == (("roster_id", "identity"),), name
            roster_field = contract.schema.field("roster_id")
            assert roster_field.type == pa.string(), f"{name}.roster_id must stay string for leading zeros"
            field_names = set(contract.schema.names)
            assert lineage_names.issubset(field_names), name
            for nk_col in contract.natural_key:
                assert nk_col in field_names, f"{name} missing natural key column {nk_col}"

    def test_reference_maps_cover_91_show_cols_and_30_positions(self):
        assert len(ALL_91_SHOW_COLS) == 91
        assert len(set(ALL_91_SHOW_COLS)) == 91
        assert "pi" in ALL_91_SHOW_COLS
        assert "ro1" in ALL_91_SHOW_COLS and "ro9" in ALL_91_SHOW_COLS
        assert len(TEAM_LIST_SHOW_COLS) == 8
        assert len(POSITION_CODE_BY_LABEL) == 30
        assert POSITION_CODE_BY_LABEL["GK"] == 0
        assert POSITION_CODE_BY_LABEL["SUB"] == 28
        assert POSITION_CODE_BY_LABEL["RES"] == 29

    def test_build_write_spec_preserves_leading_zeros(self):
        spec = build_write_spec(PLAYER_TABLE, roster_id="070002", batch_id="b1")
        assert spec.database == "bronze"
        assert spec.table == "sofifa_player"
        assert spec.scope_filter == {"roster_id": "070002"}
        assert spec.natural_key == ("player_id", "roster_id")
        assert spec.source == "sofifa"
        assert spec.batch_id == "b1"
        assert spec.allow_empty_replace is False

    def test_build_write_spec_rejects_unknown_table_and_empty_roster(self):
        with pytest.raises(ValueError, match="Unknown SoFIFA v2 table"):
            build_write_spec("sofifa_players", roster_id="270012")
        with pytest.raises(ValueError, match="roster_id must not be empty"):
            build_write_spec(PLAYER_TABLE, roster_id="  ")

    def test_bronze_schemas_json_matches_all_7_pyarrow_contracts(self):
        schemas_path = Path(__file__).resolve().parents[2] / "fixtures" / "bronze_schemas.json"
        payload = json.loads(schemas_path.read_text(encoding="utf-8"))
        tables = payload["tables"]

        for name in ALL_TABLE_NAMES:
            key = f"bronze.{name}"
            assert key in tables, f"Missing {key} in bronze_schemas.json"
            assert tables[key]["columns"] == arrow_schema_to_trino_columns(TABLE_CONTRACTS[name].schema), key

        for legacy in (
            "bronze.sofifa_players",
            "bronze.sofifa_teams",
            "bronze.sofifa_player_ratings",
            "bronze.sofifa_team_ratings",
            "bronze.sofifa_versions",
            "bronze.sofifa_leagues",
        ):
            assert legacy in tables, f"Legacy table {legacy} must remain until Wave 4.3"
