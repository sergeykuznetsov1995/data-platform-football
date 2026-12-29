from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
import gzip
import json
import re
import sqlite3
import tracemalloc
from unittest.mock import MagicMock

import pandas as pd
import pyarrow as pa
import pytest

from scrapers.whoscored.domain import SeasonFormat, WhoScoredScope
from scrapers.whoscored.parsers import (
    MATCH_AVAILABILITY_VERSION,
    PARSER_VERSION as CORE_PARSER_VERSION,
)
from scrapers.whoscored.profile_policy import daily_profile_candidate_hard_cap
from scrapers.whoscored.repository import (
    PARSER_VERSION,
    BatchConflict,
    ManifestFailure,
    MatchCommit,
    ProfileCandidateCapacityExceeded,
    ProfileCommit,
    PreviewCommit,
    PreviewFailure,
    WHOSCORED_BUSINESS_COLUMN_CONTRACTS,
    WHOSCORED_BUSINESS_TABLES,
    WhoScoredScopeRowSpool,
    WhoScoredRepository,
    WhoScoredTruncatedMatchError,
    _clean_unicode,
    canonical_catalog_rows,
    catalog_payload_sha256,
    event_type_dictionary_sha256,
    catalog_raw_provenance_sha256,
    profile_candidate_payload_sha256,
    scope_write_chunk_rows_from_env,
)


@pytest.mark.parametrize("value", ["", "0", "3001", "3.0", "+3", "03000"])
def test_daily_profile_hard_cap_rejects_noncanonical_values(value):
    with pytest.raises(ValueError, match="WHOSCORED_DAILY_PROFILE_MAX_LIMIT"):
        daily_profile_candidate_hard_cap({"WHOSCORED_DAILY_PROFILE_MAX_LIMIT": value})


@pytest.mark.parametrize("value", ["1", "500", "3000"])
def test_daily_profile_hard_cap_accepts_bounded_values(value):
    assert daily_profile_candidate_hard_cap(
        {"WHOSCORED_DAILY_PROFILE_MAX_LIMIT": value}
    ) == int(value)


@pytest.mark.parametrize("value", ["", "0", "100001", "1.5", "+20000", "020000"])
def test_scope_write_chunk_rows_rejects_noncanonical_or_out_of_range_values(value):
    with pytest.raises(ValueError, match="WHOSCORED_SCOPE_WRITE_CHUNK_ROWS"):
        scope_write_chunk_rows_from_env({"WHOSCORED_SCOPE_WRITE_CHUNK_ROWS": value})


@pytest.mark.parametrize("value", ["1", "20000", "100000"])
def test_scope_write_chunk_rows_accepts_bounded_canonical_values(value):
    assert scope_write_chunk_rows_from_env(
        {"WHOSCORED_SCOPE_WRITE_CHUNK_ROWS": value}
    ) == int(value)


def test_scope_spool_creates_an_explicit_missing_root(tmp_path):
    root = tmp_path / "missing" / "spools"

    with WhoScoredScopeRowSpool(
        table="whoscored_player_stage_stats",
        league="INT-World Cup",
        season="2026",
        directory=str(root),
    ) as spool:
        assert root.is_dir()
        assert spool.path.parent.parent == root


def _catalog_raw_identity(
    batch_id: str, *, as_of: date = date(2026, 7, 16)
) -> tuple[str, str]:
    inputs = [
        {
            "target_id": f"whoscored:catalog:test:{batch_id}",
            "url": "https://www.whoscored.com/",
            "raw_uri": f"s3://raw/{batch_id}.html.gz",
            "sha256": "d" * 64,
            "as_of_date": as_of.isoformat(),
        }
    ]
    return (
        json.dumps(
            inputs,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ),
        catalog_raw_provenance_sha256(inputs),
    )


class _CleanSchemaTrino:
    """Small DDL fake that applies CREATE IF NOT EXISTS and additive columns."""

    def __init__(self) -> None:
        self.tables: dict[str, dict[str, str]] = {}
        self.statements: list[str] = []
        self.added: list[tuple[str, str, str]] = []

    def _execute(self, sql: str, **_kwargs):
        self.statements.append(sql)
        match = re.search(
            r"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+"
            r"iceberg\.bronze\.([a-z0-9_]+)",
            sql,
            flags=re.IGNORECASE,
        )
        if match is None:
            return None
        table = match.group(1).lower()
        if table not in WHOSCORED_BUSINESS_COLUMN_CONTRACTS:
            self.tables.setdefault(table, {})
            return None
        parsed: dict[str, str] = {}
        for line in sql.splitlines():
            column = re.match(
                r'^\s*"([a-z0-9_]+)"\s+'
                r"([A-Z]+(?:\([0-9]+\))?)\s*,?\s*$",
                line,
            )
            if column:
                parsed[column.group(1)] = column.group(2)
        self.tables.setdefault(table, parsed)
        return None

    def get_table_columns(self, _schema: str, table: str):
        return dict(self.tables.get(table, {}))

    def add_column(self, _schema: str, table: str, column: str, data_type: str) -> None:
        self.tables.setdefault(table, {})[column] = data_type
        self.added.append((table, column, data_type))

    def table_exists(self, _schema: str, table: str) -> bool:
        return table in self.tables


def _commit(*, lineups=(), lineups_available=False) -> MatchCommit:
    return MatchCommit(
        game_id=123,
        league="INT-World Cup",
        season="2026",
        game="Home-Away",
        payload_sha256="a" * 64,
        raw_uri="s3://raw/match.json.gz",
        events=(
            {
                "source_event_id": 10,
                "opta_event_id": 10,
                "team_event_id": 1,
                "team_id": 1,
            },
        ),
        lineups=lineups,
        lineups_available=lineups_available,
        transport_mode="direct_http",
        dataset_statuses={
            "events": "available",
            "lineups": "available" if lineups else "empty",
        },
    )


@pytest.mark.unit
def test_invalid_json_surrogates_are_repaired_before_utf8_write():
    pair = chr(0xD83C) + chr(0xDDE6)
    lone = chr(0xD800)

    cleaned = _clean_unicode("flag " + pair + " broken " + lone)

    assert cleaned == "flag " + chr(0x1F1E6) + " broken �"
    cleaned.encode("utf-8")
    encoded = WhoScoredRepository._canonical_json({"player": pair + lone})
    encoded.encode("utf-8")


def _preview_commit(
    *, game_id=456, digest="c" * 64, rows=(), datasets=None
) -> PreviewCommit:
    additional = datasets or {}
    statuses = {
        "missing_players": "available" if rows else "empty",
        **{
            name: "available" if values else "empty"
            for name, values in additional.items()
        },
    }
    return PreviewCommit(
        game_id=game_id,
        league="INT-World Cup",
        season="2026",
        game="Home-Away",
        payload_sha256=digest,
        raw_uri="s3://raw/preview.html.gz",
        missing_players=rows,
        transport_mode="direct_http",
        datasets=additional,
        dataset_statuses=statuses,
    )


@pytest.mark.unit
def test_repository_uses_the_core_parser_version_and_injected_trino_for_writes():
    trino = MagicMock()

    repository = WhoScoredRepository(trino=trino)

    assert PARSER_VERSION == CORE_PARSER_VERSION
    assert repository.trino is trino
    assert repository.writer._get_trino_manager() is trino


@pytest.mark.unit
def test_clean_schema_creates_all_business_tables_from_exact_contracts():
    trino = _CleanSchemaTrino()
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    repository.ensure_schema(create_views=False)

    assert set(WHOSCORED_BUSINESS_COLUMN_CONTRACTS) == set(WHOSCORED_BUSINESS_TABLES)
    for table, expected in WHOSCORED_BUSINESS_COLUMN_CONTRACTS.items():
        assert trino.tables[table] == expected
    assert not [
        item for item in trino.added if item[0] in WHOSCORED_BUSINESS_COLUMN_CONTRACTS
    ]
    assert (
        "whoscored_catalog_manifest",
        "discovery_mode",
        "VARCHAR",
    ) in trino.added
    assert {
        ("whoscored_catalog_manifest", "raw_provenance_sha256", "VARCHAR"),
        ("whoscored_catalog_manifest", "as_of_date", "DATE"),
        ("whoscored_catalog_manifest", "parent_catalog_batch_id", "VARCHAR"),
        (
            "whoscored_catalog_manifest",
            "parent_catalog_payload_sha256",
            "VARCHAR",
        ),
        (
            "whoscored_catalog_manifest",
            "parent_catalog_raw_provenance_sha256",
            "VARCHAR",
        ),
    } <= set(trino.added)


@pytest.mark.unit
def test_latest_catalog_generation_exposes_manifest_discovery_mode():
    raw_inputs_json, raw_provenance_sha256 = _catalog_raw_identity("wsc2-generation")
    trino = MagicMock()
    trino.table_exists.return_value = True
    trino.execute_query.return_value = [
        (
            "wsc2-generation",
            "a" * 64,
            PARSER_VERSION,
            "s3://raw/catalog.json.gz",
            raw_inputs_json,
            datetime(2026, 7, 14),
            "full_history",
            raw_provenance_sha256,
            date(2026, 7, 16),
            None,
            None,
            None,
            1,
        )
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    generation = repository.latest_catalog_generation()
    exact = repository.catalog_generation(batch_id="wsc2-generation")

    assert generation["catalog_discovery_mode"] == "full_history"
    assert generation["catalog_batch_id"] == "wsc2-generation"
    assert generation["catalog_raw_provenance_sha256"] == raw_provenance_sha256
    assert generation["catalog_as_of_date"] == "2026-07-16"
    assert exact == generation
    assert "AND batch_id = 'wsc2-generation'" in trino.execute_query.call_args.args[0]


@pytest.mark.unit
def test_load_discovered_catalog_rejects_same_count_payload_corruption():
    batch_id = "wsc2-catalog-integrity"
    rows = canonical_catalog_rows(
        {
            "competitions": (
                {
                    "competition_id": "INT-World Cup",
                    "region_id": 247,
                    "region_name": "International",
                    "region_code": "INT",
                    "tournament_id": 36,
                    "tournament_name": "World Cup",
                    "source_sex": 1,
                    "eligibility": "included",
                    "classification_reason": "source_sex_male_no_youth_marker",
                },
            ),
            "seasons": (
                {
                    "competition_id": "INT-World Cup",
                    "region_id": 247,
                    "tournament_id": 36,
                    "source_season_id": 9001,
                    "season_id": "2026",
                    "season_format": "single_year",
                    "source_label": "2026",
                    "source_url": "/Regions/247/Tournaments/36/Seasons/9001",
                    "is_active": True,
                    "eligibility": "included",
                    "classification_reason": ("parent:source_sex_male_no_youth_marker"),
                },
            ),
            "stages": (
                {
                    "competition_id": "INT-World Cup",
                    "season": "2026",
                    "season_id": "2026",
                    "season_format": "single_year",
                    "region_id": 247,
                    "tournament_id": 36,
                    "source_season_id": 9001,
                    "stage_id": 700,
                    "stage": "Finals",
                    "stage_name": "Finals",
                    "source_url": (
                        "/Regions/247/Tournaments/36/Seasons/9001/Stages/700"
                    ),
                    "eligibility": "included",
                    "classification_reason": ("parent:source_sex_male_no_youth_marker"),
                },
            ),
        }
    )
    fingerprint = catalog_payload_sha256(rows)
    raw_inputs_json, raw_provenance_sha256 = _catalog_raw_identity(batch_id)

    class CatalogTrino:
        @staticmethod
        def table_exists(_schema, _table):
            return True

        @staticmethod
        def execute_query(sql):
            if "SELECT batch_id FROM" in sql:
                return [(batch_id,)]
            for kind in ("competitions", "seasons", "stages"):
                if f"whoscored_{kind}" in sql and "SELECT payload_json" in sql:
                    return [(json.dumps(row),) for row in rows[kind]]
            if "SELECT competitions_count" in sql:
                return [
                    (
                        1,
                        1,
                        1,
                        fingerprint,
                        PARSER_VERSION,
                        fingerprint,
                        raw_inputs_json,
                        raw_provenance_sha256,
                        "full_history",
                        date(2026, 7, 16),
                        None,
                        None,
                        None,
                        1,
                    )
                ]
            raise AssertionError(sql)

    repository = WhoScoredRepository(writer=MagicMock(), trino=CatalogTrino())
    assert (
        len(repository.load_discovered_catalog(batch_id=batch_id).to_rows()["stages"])
        == 1
    )

    rows["stages"][0]["stage_name"] = "same-count corruption"
    with pytest.raises(BatchConflict, match="manifest identity mismatch"):
        repository.load_discovered_catalog(batch_id=batch_id)


def _lineage_catalog_repository(
    *,
    cycle: bool = False,
    parent_hash_mismatch: bool = False,
    parser_version: str = PARSER_VERSION,
):
    catalog_rows = canonical_catalog_rows(
        {
            "competitions": (
                {
                    "competition_id": "INT-World Cup",
                    "region_id": 247,
                    "tournament_id": 36,
                    "tournament_name": "World Cup",
                    "source_sex": 1,
                    "eligibility": "included",
                    "classification_reason": "source_sex_male_no_youth_marker",
                },
            ),
            "seasons": (),
            "stages": (),
        }
    )
    payload_sha256 = catalog_payload_sha256(catalog_rows)
    records = []
    for index in range(50):
        batch_id = f"wsc2-lineage-{index:02d}"
        raw_inputs_json, raw_sha256 = _catalog_raw_identity(
            batch_id, as_of=date(2026, 1, 1) + timedelta(days=index)
        )
        parent = records[index - 1] if index else None
        records.append(
            {
                "batch_id": batch_id,
                "payload_sha256": payload_sha256,
                "parser_version": parser_version,
                "raw_inputs_json": raw_inputs_json,
                "raw_provenance_sha256": raw_sha256,
                "discovery_mode": "incremental" if parent else "full_history",
                "as_of_date": date(2026, 1, 1) + timedelta(days=index),
                "parent_catalog_batch_id": parent["batch_id"] if parent else None,
                "parent_catalog_payload_sha256": (
                    parent["payload_sha256"] if parent else None
                ),
                "parent_catalog_raw_provenance_sha256": (
                    parent["raw_provenance_sha256"] if parent else None
                ),
            }
        )
    if cycle:
        records[0].update(
            {
                "discovery_mode": "incremental",
                "parent_catalog_batch_id": records[-1]["batch_id"],
                "parent_catalog_payload_sha256": records[-1]["payload_sha256"],
                "parent_catalog_raw_provenance_sha256": records[-1][
                    "raw_provenance_sha256"
                ],
            }
        )
    if parent_hash_mismatch:
        records[-1]["parent_catalog_raw_provenance_sha256"] = "e" * 64
    current = records[-1]

    class LineageTrino:
        lineage_queries = 0

        @staticmethod
        def table_exists(_schema, _table):
            return True

        @classmethod
        def execute_query(cls, sql):
            if "SELECT batch_id FROM" in sql:
                return [(current["batch_id"],)]
            if "SELECT batch_id, payload_sha256, parser_version, raw_uri" in sql:
                return [
                    (
                        current["batch_id"],
                        current["payload_sha256"],
                        current["parser_version"],
                        "s3://raw/catalog.json.gz",
                        current["raw_inputs_json"],
                        datetime(2026, 7, 16),
                        current["discovery_mode"],
                        current["raw_provenance_sha256"],
                        current["as_of_date"],
                        current["parent_catalog_batch_id"],
                        current["parent_catalog_payload_sha256"],
                        current["parent_catalog_raw_provenance_sha256"],
                        1,
                    )
                ]
            if "SELECT payload_json" in sql and "whoscored_competitions" in sql:
                return [(json.dumps(catalog_rows["competitions"][0]),)]
            if "SELECT payload_json" in sql and (
                "whoscored_seasons" in sql or "whoscored_stages" in sql
            ):
                return []
            if "SELECT competitions_count" in sql:
                return [
                    (
                        1,
                        0,
                        0,
                        current["payload_sha256"],
                        current["parser_version"],
                        current["payload_sha256"],
                        current["raw_inputs_json"],
                        current["raw_provenance_sha256"],
                        current["discovery_mode"],
                        current["as_of_date"],
                        current["parent_catalog_batch_id"],
                        current["parent_catalog_payload_sha256"],
                        current["parent_catalog_raw_provenance_sha256"],
                        1,
                    )
                ]
            if "PARTITION BY batch_id" in sql:
                cls.lineage_queries += 1
                return [
                    (
                        row["batch_id"],
                        row["payload_sha256"],
                        row["parser_version"],
                        row["raw_inputs_json"],
                        row["raw_provenance_sha256"],
                        row["discovery_mode"],
                        row["as_of_date"],
                        row["parent_catalog_batch_id"],
                        row["parent_catalog_payload_sha256"],
                        row["parent_catalog_raw_provenance_sha256"],
                        1,
                    )
                    for row in records
                ]
            raise AssertionError(sql)

    return (
        WhoScoredRepository(writer=MagicMock(), trino=LineageTrino()),
        LineageTrino,
        current["batch_id"],
    )


@pytest.mark.unit
def test_load_catalog_validates_long_parent_chain_with_one_lineage_query():
    repository, trino, batch_id = _lineage_catalog_repository()

    catalog = repository.load_discovered_catalog(batch_id=batch_id)

    assert len(catalog.competitions) == 1
    assert trino.lineage_queries == 1


@pytest.mark.unit
def test_v8_catalog_snapshot_loads_under_the_v9_parser_without_a_flag():
    """#1483: v9 changed no catalog parsing; the live v8 lineage stays current."""

    assert PARSER_VERSION == "whoscored-parser-v9"
    repository, _trino, batch_id = _lineage_catalog_repository(
        parser_version="whoscored-parser-v8"
    )

    generation, catalog = repository.load_catalog_generation_snapshot()

    assert generation["catalog_batch_id"] == batch_id
    assert generation["catalog_parser_version"] == "whoscored-parser-v8"
    assert len(catalog.competitions) == 1


@pytest.mark.unit
def test_v7_catalog_lineage_still_needs_the_full_history_flag():
    repository, _trino, _batch_id = _lineage_catalog_repository(
        parser_version="whoscored-parser-v7"
    )

    with pytest.raises(BatchConflict, match="unsupported parser|identity mismatch"):
        repository.load_catalog_generation_snapshot()


@pytest.mark.unit
def test_load_catalog_rejects_recursive_parent_cycle_fail_closed():
    repository, trino, batch_id = _lineage_catalog_repository(cycle=True)

    with pytest.raises(BatchConflict, match="lineage cycle"):
        repository.load_discovered_catalog(batch_id=batch_id)

    assert trino.lineage_queries == 1


@pytest.mark.unit
def test_load_catalog_rejects_parent_raw_provenance_hash_mismatch():
    repository, trino, batch_id = _lineage_catalog_repository(parent_hash_mismatch=True)

    with pytest.raises(BatchConflict, match="parent raw provenance hash"):
        repository.load_discovered_catalog(batch_id=batch_id)

    assert trino.lineage_queries == 1


@pytest.mark.unit
def test_explicit_full_history_bootstrap_can_read_one_valid_v7_catalog():
    """The v8 migration may compare against v7 without weakening normal reads."""

    batch_id = "wsc2-v7-bootstrap"
    rows = canonical_catalog_rows(
        {
            "competitions": (
                {
                    "competition_id": "INT-World Cup",
                    "region_id": 247,
                    "tournament_id": 36,
                    "tournament_name": "World Cup",
                    "source_sex": 1,
                    "eligibility": "included",
                    "classification_reason": "source_sex_male_no_youth_marker",
                },
            ),
            "seasons": (),
            "stages": (),
        }
    )
    legacy_fingerprint = "7" * 64

    class LegacyCatalogTrino:
        @staticmethod
        def table_exists(_schema, _table):
            return True

        @staticmethod
        def execute_query(sql):
            if "SELECT batch_id FROM" in sql:
                return [(batch_id,)]
            for kind in ("competitions", "seasons", "stages"):
                if f"whoscored_{kind}" in sql and "SELECT payload_json" in sql:
                    return [(json.dumps(row),) for row in rows[kind]]
            if "SELECT competitions_count" in sql:
                return [
                    (
                        1,
                        0,
                        0,
                        legacy_fingerprint,
                        "whoscored-parser-v7",
                        legacy_fingerprint,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        None,
                        1,
                    )
                ]
            raise AssertionError(sql)

    repository = WhoScoredRepository(writer=MagicMock(), trino=LegacyCatalogTrino())
    with pytest.raises(BatchConflict, match="manifest identity mismatch"):
        repository.load_discovered_catalog(batch_id=batch_id)

    catalog = repository.load_discovered_catalog(
        batch_id=batch_id,
        allow_legacy_parser_for_full_history=True,
    )
    assert len(catalog.competitions) == 1


@pytest.mark.unit
def test_pre_lineage_manifest_is_only_readable_for_full_history_bootstrap():
    batch_id = "wsc2-pre-lineage-bootstrap"
    rows = canonical_catalog_rows(
        {
            "competitions": (
                {
                    "competition_id": "INT-World Cup",
                    "region_id": 247,
                    "tournament_id": 36,
                    "tournament_name": "World Cup",
                    "source_sex": 1,
                    "eligibility": "included",
                    "classification_reason": "source_sex_male_no_youth_marker",
                },
            ),
            "seasons": (),
            "stages": (),
        }
    )
    fingerprint = catalog_payload_sha256(rows)

    class PreLineageTrino:
        @staticmethod
        def table_exists(_schema, _table):
            return True

        @staticmethod
        def execute_query(sql):
            if "SELECT batch_id, payload_sha256" in sql:
                return [
                    (
                        batch_id,
                        fingerprint,
                        PARSER_VERSION,
                        "s3://raw/pre-lineage.json.gz",
                        "[]",
                        datetime(2026, 7, 15),
                        "full_history",
                        None,
                        None,
                        None,
                        None,
                        None,
                        1,
                    )
                ]
            if "SELECT batch_id FROM" in sql:
                return [(batch_id,)]
            for kind in ("competitions", "seasons", "stages"):
                if f"whoscored_{kind}" in sql and "SELECT payload_json" in sql:
                    return [(json.dumps(row),) for row in rows[kind]]
            if "SELECT competitions_count" in sql:
                return [
                    (
                        1,
                        0,
                        0,
                        fingerprint,
                        PARSER_VERSION,
                        fingerprint,
                        "[]",
                        None,
                        "full_history",
                        None,
                        None,
                        None,
                        None,
                        1,
                    )
                ]
            raise AssertionError(sql)

    repository = WhoScoredRepository(writer=MagicMock(), trino=PreLineageTrino())
    with pytest.raises(BatchConflict, match="invalid as_of_date"):
        repository.load_discovered_catalog(batch_id=batch_id)

    generation, catalog = repository.load_catalog_generation_snapshot(
        batch_id=batch_id,
        allow_legacy_parser_for_full_history=True,
    )
    assert generation["catalog_as_of_date"] is None
    assert len(catalog.competitions) == 1


@pytest.mark.unit
def test_payload_json_exists_only_for_business_datasets_that_write_it():
    contracts = WHOSCORED_BUSINESS_COLUMN_CONTRACTS
    tables_with_payload_json = {
        table for table, columns in contracts.items() if "payload_json" in columns
    }

    assert tables_with_payload_json == {
        "whoscored_competitions",
        "whoscored_seasons",
        "whoscored_stages",
        "whoscored_player_stage_participations",
    }

    scope_tables_with_entity_key = {
        table
        for table, columns in contracts.items()
        if table.startswith("whoscored_") and "entity_key" in columns
    }
    assert scope_tables_with_entity_key == {
        "whoscored_match_incidents",
        "whoscored_match_bets",
        "whoscored_stage_standings",
        "whoscored_stage_forms",
        "whoscored_stage_streaks",
        "whoscored_stage_performance",
        "whoscored_team_stage_stats",
        "whoscored_player_stage_stats",
        "whoscored_referee_stage_stats",
    }


@pytest.mark.unit
def test_source_provenance_columns_match_real_parser_producers():
    contracts = WHOSCORED_BUSINESS_COLUMN_CONTRACTS
    source_raw_tables = {
        table for table, columns in contracts.items() if "source_raw_json" in columns
    }
    source_shape_tables = {
        table
        for table, columns in contracts.items()
        if "source_schema_fingerprint" in columns
    }

    # Match-stat rows are a long projection of one entity: they retain the
    # entity shape without duplicating its JSON for every scalar leaf. Player
    # and referee stage rows use the more precise record/document fingerprints.
    assert source_raw_tables == set(WHOSCORED_BUSINESS_TABLES) - {
        "whoscored_team_match_stats",
        "whoscored_player_match_stats",
        "whoscored_player_stage_stats",
        "whoscored_referee_stage_stats",
    }
    assert source_shape_tables == set(WHOSCORED_BUSINESS_TABLES) - {
        "whoscored_player_stage_stats",
        "whoscored_referee_stage_stats",
    }
    for table in (
        "whoscored_team_stage_stats",
        "whoscored_player_stage_stats",
        "whoscored_referee_stage_stats",
    ):
        assert {
            "record_schema_fingerprint",
            "document_schema_fingerprint",
        } <= set(contracts[table])


@pytest.mark.unit
def test_business_contract_adds_missing_columns_and_preserves_legacy_extras():
    trino = _CleanSchemaTrino()
    trino.tables["whoscored_events"] = {
        "game_id": "BIGINT",
        "legacy_event_blob": "VARCHAR",
    }
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    repository._ensure_business_table_contract("whoscored_events")

    assert trino.tables["whoscored_events"]["legacy_event_blob"] == "VARCHAR"
    for column, data_type in WHOSCORED_BUSINESS_COLUMN_CONTRACTS[
        "whoscored_events"
    ].items():
        assert trino.tables["whoscored_events"][column] == data_type
    assert ("whoscored_events", "game_id", "BIGINT") not in trino.added
    assert all("DROP " not in sql.upper() for sql in trino.statements)


@pytest.mark.unit
def test_business_contract_adds_only_the_missing_match_header_column():
    """#1483: a live table without ``status_code`` gets exactly one ALTER."""

    trino = _CleanSchemaTrino()
    trino.tables["whoscored_matches"] = {
        column: data_type
        for column, data_type in WHOSCORED_BUSINESS_COLUMN_CONTRACTS[
            "whoscored_matches"
        ].items()
        if column != "status_code"
    }
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    repository._ensure_business_table_contract("whoscored_matches")

    assert trino.added == [("whoscored_matches", "status_code", "BIGINT")]

    trino.added.clear()
    repository._ensure_business_table_contract("whoscored_matches")

    assert trino.added == []


@pytest.mark.unit
def test_business_contract_rejects_a_retyped_live_column():
    trino = _CleanSchemaTrino()
    trino.tables["whoscored_matches"] = {
        **WHOSCORED_BUSINESS_COLUMN_CONTRACTS["whoscored_matches"],
        "status_code": "varchar",
    }
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    with pytest.raises(ValueError, match="status_code live=varchar contract=BIGINT"):
        repository._ensure_business_table_contract("whoscored_matches")

    assert trino.added == []


def _event_types() -> dict[str, int]:
    import gzip
    from pathlib import Path

    from scrapers.whoscored.parsers import extract_matchcentre_event_types

    fixture = Path(__file__).parents[2] / "fixtures" / "whoscored" / "match-1946345.raw.gz"
    with gzip.open(fixture, "rt", encoding="utf-8") as handle:
        return extract_matchcentre_event_types(handle.read())


@pytest.mark.unit
def test_event_type_dictionary_is_written_once_per_digest():
    """#1483: 219 rows for a new digest; the same digest never appends again."""

    event_types = _event_types()
    digest = event_type_dictionary_sha256(event_types)
    assert digest == event_type_dictionary_sha256(dict(reversed(event_types.items())))
    trino = MagicMock()
    trino.execute_query.return_value = [("f" * 64,)]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    assert repository.record_event_type_dictionary(event_types, game_id=1946345)
    assert not repository.record_event_type_dictionary(event_types, game_id=1952492)

    assert trino.execute_query.call_count == 1
    assert "SELECT DISTINCT dictionary_sha256" in trino.execute_query.call_args.args[0]
    writer.write_dataframe.assert_called_once()
    frame = writer.write_dataframe.call_args.args[0]
    assert writer.write_dataframe.call_args.kwargs["table"] == (
        "whoscored_event_type_dictionary"
    )
    assert len(frame) == 219
    assert set(frame["dictionary_sha256"]) == {digest}
    assert set(frame["first_seen_game_id"]) == {1946345}
    codes = dict(zip(frame["event_type_name"], frame["event_type_code"]))
    assert codes["shotSixYardBox"] == 0
    assert codes["pos"] == 218


@pytest.mark.unit
def test_known_event_type_dictionary_digest_is_not_rewritten():
    event_types = _event_types()
    trino = MagicMock()
    trino.execute_query.return_value = [(event_type_dictionary_sha256(event_types),)]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    assert not repository.record_event_type_dictionary(event_types, game_id=1)

    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_contract_normalizer_is_deterministic_for_all_null_columns():
    schedule = WhoScoredRepository._normalise_frame_types(
        pd.DataFrame(
            {
                "league": [None],
                "game_id": [None],
                "date": [None],
                "home_score": [None],
                "match_is_opta": [None],
            }
        ),
        table="whoscored_schedule",
    )
    schedule_schema = pa.Table.from_pandas(schedule, preserve_index=False).schema
    assert schedule_schema.field("league").type == pa.string()
    assert schedule_schema.field("game_id").type == pa.int64()
    assert schedule_schema.field("date").type == pa.timestamp("us")
    assert schedule_schema.field("home_score").type == pa.int64()
    assert schedule_schema.field("match_is_opta").type == pa.bool_()

    profile = WhoScoredRepository._normalise_frame_types(
        pd.DataFrame(
            {
                "date_of_birth": [None],
                "age": [None],
                "source_raw_json": [None],
            }
        ),
        table="whoscored_player_profile_versions",
    )
    profile_schema = pa.Table.from_pandas(profile, preserve_index=False).schema
    assert profile_schema.field("date_of_birth").type == pa.date32()
    assert profile_schema.field("age").type == pa.int32()
    assert profile_schema.field("source_raw_json").type == pa.string()


@pytest.mark.unit
def test_contract_keeps_v3_writes_compatible_with_existing_bronze_types():
    contracts = WHOSCORED_BUSINESS_COLUMN_CONTRACTS
    assert contracts["whoscored_events"]["second"] == "DOUBLE"
    assert contracts["whoscored_lineups"]["shirt_no"] == "DOUBLE"
    assert contracts["whoscored_lineups"]["minutes_played"] == "DOUBLE"
    assert contracts["whoscored_schedule"]["home_penalty_score"] == "VARCHAR"
    assert contracts["whoscored_schedule"]["period"] == "BIGINT"

    lineup = WhoScoredRepository._normalise_frame_types(
        pd.DataFrame({"age": [None], "rating": [None]}),
        table="whoscored_lineups",
    )
    lineup_schema = pa.Table.from_pandas(lineup, preserve_index=False).schema
    assert lineup_schema.field("age").type == pa.float64()
    assert lineup_schema.field("rating").type == pa.float64()


@pytest.mark.unit
def test_contract_normalizer_preserves_nullable_populated_values():
    normalised = WhoScoredRepository._normalise_frame_types(
        pd.DataFrame(
            {
                "related_team_event_id": [None, "7"],
                "is_touch": [None, "false"],
                "x": [None, "12.5"],
                "type": [None, "Pass"],
            }
        ),
        table="whoscored_events",
    )

    schema = pa.Table.from_pandas(normalised, preserve_index=False).schema
    assert schema.field("related_team_event_id").type == pa.int64()
    assert schema.field("is_touch").type == pa.bool_()
    assert schema.field("x").type == pa.float64()
    assert schema.field("type").type == pa.string()
    assert pd.isna(normalised.loc[0, "related_team_event_id"])
    assert normalised.loc[1, "related_team_event_id"] == 7
    assert pd.isna(normalised.loc[0, "is_touch"])
    assert bool(normalised.loc[1, "is_touch"]) is False
    assert normalised.loc[1, "x"] == 12.5
    assert normalised.loc[1, "type"] == "Pass"

    events_norm = WhoScoredRepository._normalise_frame_types(
        pd.DataFrame({"team_event_id": [None, 71]}),
        table="whoscored_events",
    )
    events_schema = pa.Table.from_pandas(events_norm, preserve_index=False).schema
    assert events_schema.field("team_event_id").type == pa.int64()
    assert pd.isna(events_norm.loc[0, "team_event_id"])
    assert events_norm.loc[1, "team_event_id"] == 71


@pytest.mark.unit
def test_contract_normalizer_rejects_unregistered_parser_columns():
    with pytest.raises(ValueError, match="outside its physical contract"):
        WhoScoredRepository._normalise_frame_types(
            pd.DataFrame({"game_id": [1], "silent_schema_drift": ["bad"]}),
            table="whoscored_events",
        )


@pytest.mark.unit
def test_current_views_keep_last_success_visible_after_a_newer_failure():
    trino = MagicMock()
    trino.table_exists.return_value = True
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    repository._create_current_views()

    statements = [call.args[0] for call in trino._execute.call_args_list]
    success_view = next(
        sql for sql in statements if "whoscored_match_ingest_latest_success AS" in sql
    )
    current_view = next(
        sql for sql in statements if "whoscored_events_current AS" in sql
    )
    assert "WHERE state = 'success'" in success_view
    assert "JOIN iceberg.bronze.whoscored_match_ingest_latest_success m" in current_view
    assert "UNION ALL" in current_view
    assert "d._game_batch_id IS NULL" in current_view
    assert "batch_id LIKE 'ws2-%'" in success_view


@pytest.mark.unit
def test_preview_current_view_strictly_uses_latest_success_batch():
    trino = MagicMock()
    trino.table_exists.return_value = True
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    repository._create_current_views()

    statements = [call.args[0] for call in trino._execute.call_args_list]
    success_view = next(
        sql for sql in statements if "whoscored_preview_ingest_latest_success AS" in sql
    )
    current_view = next(
        sql for sql in statements if "whoscored_missing_players_current AS" in sql
    )
    assert "WHERE state = 'success'" in success_view
    assert "m.batch_id = d._preview_batch_id" in current_view
    assert "UNION ALL" in current_view
    assert "d._preview_batch_id IS NULL" in current_view
    assert "batch_id LIKE 'wsp2-%'" in success_view


@pytest.mark.unit
def test_profile_current_view_matches_legacy_null_hashes_null_safely():
    trino = MagicMock()
    trino.table_exists.return_value = True
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    repository._ensure_profile_schema()

    statements = [call.args[0] for call in trino._execute.call_args_list]
    roster_view = next(sql for sql in statements if "whoscored_player_roster AS" in sql)
    for source in (
        "whoscored_lineups_current",
        "whoscored_player_match_stats_current",
        "whoscored_events_current",
        "whoscored_player_stage_stats_current",
        "whoscored_missing_players_current",
        "whoscored_preview_lineups_current",
    ):
        assert source in roster_view
    assert "SELECT DISTINCT game_id, player_id, league, season, team" in roster_view
    profile_view = next(
        sql for sql in statements if "silver.whoscored_player_profile_current AS" in sql
    )
    assert "m.payload_sha256 = p.payload_sha256" in profile_view
    assert "m.payload_sha256 IS NULL" in profile_view
    assert "p.payload_sha256 IS NULL" in profile_view
    assert "IS NOT DISTINCT FROM" not in profile_view
    assert "m.parser_version = p.parser_version" in profile_view
    assert "PARTITION BY player_id" in profile_view
    assert "PARTITION BY p.player_id" in profile_view
    assert "ORDER BY p.fetched_at DESC, p._ingested_at DESC" in profile_view
    assert "WHERE m.state = 'success'" in profile_view
    assert "JOIN latest m" in profile_view
    assert "m._profile_batch_id = p._profile_batch_id" in profile_view
    assert "WHERE physical_rn = 1" in profile_view


@pytest.mark.unit
def test_commit_matches_rejects_lineup_availability_contradictions_before_io():
    trino = MagicMock()
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    with pytest.raises(ValueError, match="lineups_available disagrees"):
        repository.commit_matches((_commit(lineups=(), lineups_available=True),))

    trino.execute_query.assert_not_called()
    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_commit_matches_identifies_a_record_by_counter_and_opta_id():
    trino = MagicMock()
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    base = {"team_event_id": 1, "team_id": 1}

    # The source reuses its team-local counter for distinct actions (#1080), so
    # the pair alone must not be refused.
    repository._prepare_match_commit(
        replace(
            _commit(),
            events=(
                {**base, "source_event_id": 10, "opta_event_id": 10},
                {**base, "source_event_id": 11, "opta_event_id": 11},
            ),
        )
    )

    with pytest.raises(ValueError, match="duplicate source event records"):
        repository._prepare_match_commit(
            replace(
                _commit(),
                events=(
                    {**base, "source_event_id": 10, "opta_event_id": 10},
                    {**base, "source_event_id": 11, "opta_event_id": 10},
                ),
            )
        )

    # The Opta id carries that identity, so it may not go missing unnoticed.
    with pytest.raises(ValueError, match="invalid opta_event_id"):
        repository._prepare_match_commit(
            replace(
                _commit(),
                events=({**base, "source_event_id": 10},),
            )
        )

    # Historical OffsideGiven events omit team_event_id while sharing opta_event_id
    # with the paired OffsidePass (#1488 17/18).
    repository._prepare_match_commit(
        replace(
            _commit(),
            events=(
                {"source_event_id": 10, "opta_event_id": 10, "team_event_id": 71, "team_id": 1, "type": "OffsidePass"},
                {"source_event_id": 999, "opta_event_id": 10, "team_event_id": None, "team_id": 1, "type": "OffsideGiven"},
            ),
        )
    )
    with pytest.raises(ValueError, match="has null team_event_id"):
        repository._prepare_match_commit(
            replace(
                _commit(),
                events=(
                    {"source_event_id": 10, "opta_event_id": 10, "team_event_id": None, "team_id": 1, "type": "Pass"},
                ),
            )
        )

    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_match_batch_v3_identity_is_bound_to_league_and_season():
    first = replace(_commit(), parser_version="whoscored-parser-v8")
    other_league = replace(first, league="OTHER")
    other_season = replace(first, season="2027")

    assert first.batch_id == (
        "ws2-v3-d9a8d63566c01112c8c68524d589b26a343fd000088ea9ab8f27a71d0372bea3"
    )
    assert re.fullmatch(r"ws2-v3-[0-9a-f]{64}", first.batch_id)
    assert len({first.batch_id, other_league.batch_id, other_season.batch_id}) == 3


@pytest.mark.unit
def test_preview_batch_v3_identity_is_bound_to_league_and_season():
    first = replace(_preview_commit(), parser_version="whoscored-parser-v8")
    other_league = replace(first, league="OTHER")
    other_season = replace(first, season="2027")

    assert first.batch_id == (
        "wsp2-v3-90a2d1e58cb289b8fcc08ab60075daccd64d9cee5e3264e98b954a49bf37e21e"
    )
    assert re.fullmatch(r"wsp2-v3-[0-9a-f]{64}", first.batch_id)
    assert len({first.batch_id, other_league.batch_id, other_season.batch_id}) == 3


@pytest.mark.unit
def test_v3_batch_identity_is_not_ambiguous_when_components_contain_delimiters():
    first_match = replace(_commit(), league="A\0B", season="C")
    second_match = replace(_commit(), league="A", season="B\0C")
    first_preview = replace(_preview_commit(), league="A\0B", season="C")
    second_preview = replace(_preview_commit(), league="A", season="B\0C")

    assert first_match.batch_id != second_match.batch_id
    assert first_preview.batch_id != second_preview.batch_id


@pytest.mark.unit
def test_sequential_cross_scope_match_commit_writes_a_distinct_physical_batch(
    monkeypatch,
):
    trino = MagicMock()
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    first = _commit()
    second = replace(first, league="OTHER", season="2027")
    manifests: dict[str, dict[str, int]] = {}
    physical: dict[str, dict[str, int]] = {}
    physical_writes: list[str] = []

    monkeypatch.setattr(repository, "_current_dataset_counts", lambda _commits: {})

    def physical_counts(table, batch_ids, *, league, season):
        stored = physical.get((table, league, season), {})
        return {
            batch_id: stored[batch_id] for batch_id in batch_ids if batch_id in stored
        }

    monkeypatch.setattr(repository, "_match_physical_counts", physical_counts)

    def execute_query(sql):
        if "GROUP BY batch_id, events_count, lineups_count" not in sql:
            return []
        return [
            (
                batch_id,
                counts["events"],
                counts["lineups"],
                json.dumps(counts, sort_keys=True, separators=(",", ":")),
                1,
            )
            for batch_id, counts in manifests.items()
            if batch_id in sql
        ]

    trino.execute_query.side_effect = execute_query

    def write_dataframe(frame, *, table, **_kwargs):
        if table == "whoscored_match_ingest_manifest":
            for row in frame.to_dict("records"):
                manifests[str(row["batch_id"])] = json.loads(
                    str(row["entity_counts_json"])
                )
            return
        if "_game_batch_id" not in frame.columns:
            return
        assert _kwargs["bulk_arrow"] is True
        for (league, season, batch_id), count in (
            frame.groupby(["league", "season", "_game_batch_id"]).size().items()
        ):
            physical.setdefault((table, league, season), {})[str(batch_id)] = int(
                count
            )
            if str(batch_id) not in physical_writes:
                physical_writes.append(str(batch_id))

    writer.write_dataframe.side_effect = write_dataframe

    assert repository.commit_matches((first,)) == (first.batch_id,)
    assert repository.commit_matches((second,)) == (second.batch_id,)

    assert first.batch_id != second.batch_id
    assert physical_writes == [first.batch_id, second.batch_id]
    assert set(manifests) == {first.batch_id, second.batch_id}


@pytest.mark.unit
def test_sequential_cross_scope_preview_commit_writes_a_distinct_physical_batch(
    monkeypatch,
):
    trino = MagicMock()
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    first = _preview_commit(rows=({"team": "Home", "player_id": 10},))
    second = replace(first, league="OTHER", season="2027")
    manifests: dict[str, dict[str, int]] = {}
    physical: dict[str, dict[str, int]] = {}
    physical_writes: list[str] = []

    def physical_counts(table, batch_ids):
        stored = physical.get(table, {})
        return {
            batch_id: stored[batch_id] for batch_id in batch_ids if batch_id in stored
        }

    monkeypatch.setattr(repository, "_preview_physical_counts", physical_counts)

    def execute_query(sql):
        if "GROUP BY batch_id, missing_players_count" not in sql:
            return []
        return [
            (
                batch_id,
                counts["missing_players"],
                json.dumps(counts, sort_keys=True, separators=(",", ":")),
                1,
            )
            for batch_id, counts in manifests.items()
            if batch_id in sql
        ]

    trino.execute_query.side_effect = execute_query

    def write_dataframe(frame, *, table, **_kwargs):
        if table == "whoscored_preview_ingest_manifest":
            for row in frame.to_dict("records"):
                manifests[str(row["batch_id"])] = json.loads(
                    str(row["entity_counts_json"])
                )
            return
        if "_preview_batch_id" not in frame.columns:
            return
        counts = frame.groupby("_preview_batch_id").size().to_dict()
        physical.setdefault(table, {}).update(
            {str(batch_id): int(count) for batch_id, count in counts.items()}
        )
        physical_writes.extend(str(batch_id) for batch_id in counts)

    writer.write_dataframe.side_effect = write_dataframe

    assert repository.commit_previews((first,)) == (first.batch_id,)
    assert repository.commit_previews((second,)) == (second.batch_id,)

    assert first.batch_id != second.batch_id
    assert physical_writes == [first.batch_id, second.batch_id]
    assert set(manifests) == {first.batch_id, second.batch_id}


@pytest.mark.unit
def test_final_opta_match_rejects_a_valid_but_truncated_event_prefix():
    repository = WhoScoredRepository(writer=MagicMock(), trino=MagicMock())
    events = tuple(
        {
            "source_event_id": index + 1,
            "opta_event_id": index + 1,
            "team_event_id": index + 1,
            "team_id": 1,
            "expanded_minute": index,
        }
        for index in range(22)
    )
    commit = replace(
        _commit(),
        events=events,
        is_opta=True,
        schedule_status=6,
        dataset_statuses={"events": "available", "lineups": "empty"},
    )

    with pytest.raises(ValueError, match="incomplete final Opta events"):
        repository.commit_matches((commit,))


@pytest.mark.unit
def test_final_non_opta_match_1995702_with_events_ending_at_49_is_truncated():
    # #1484: the schedule flags every match is_opta=False; the real page of
    # game 1995702 declares 95 minutes while its events stop at 49'.
    from pathlib import Path

    from scrapers.whoscored.parsers import parse_match_html

    fixture = (
        Path(__file__).resolve().parents[2]
        / "fixtures"
        / "whoscored"
        / "match-1995702.raw.gz"
    )
    with gzip.open(fixture, "rt", encoding="utf-8") as handle:
        html = handle.read()
    parsed = parse_match_html(
        html,
        scope=WhoScoredScope("WS-test", "2526", "split_year"),
        game_id=1995702,
        game="Home-Away",
    )
    commit = replace(
        _commit(),
        game_id=1995702,
        events=parsed.events.rows,
        lineups=parsed.lineups.rows,
        lineups_available=parsed.lineups.status.value == "available",
        datasets={
            name: dataset.rows
            for name, dataset in parsed.datasets.items()
            if name not in {"events", "lineups"}
        },
        dataset_statuses={
            name: dataset.status.value for name, dataset in parsed.datasets.items()
        },
        is_opta=False,
        schedule_status=6,
    )
    repository = WhoScoredRepository(writer=MagicMock(), trino=MagicMock())

    with pytest.raises(
        WhoScoredTruncatedMatchError,
        match="rows=743, max_minute=49, declared_duration=95",
    ):
        repository.validate_match_commit(commit)


@pytest.mark.unit
def test_final_match_guard_ignores_a_garbage_declared_duration():
    # Game 1955886: the source declares expandedMaxMinute=5302.  Without a
    # ceiling 704 complete events fail as "too few rows" (704 < 5302).
    repository = WhoScoredRepository(writer=MagicMock(), trino=MagicMock())
    events = tuple(
        {
            "source_event_id": index + 1,
            "opta_event_id": index + 1,
            "team_event_id": index + 1,
            "team_id": 1,
            "expanded_minute": 5258 if index == 703 else index % 95,
        }
        for index in range(704)
    )
    commit = replace(
        _commit(),
        events=events,
        is_opta=False,
        schedule_status=6,
        datasets={"matches": ({"expanded_max_minute": 5302},)},
        dataset_statuses={
            "events": "available",
            "lineups": "empty",
            "matches": "available",
        },
    )

    repository.validate_match_commit(commit)


@pytest.mark.unit
def test_final_opta_match_cannot_replace_a_larger_published_event_stream(
    monkeypatch,
):
    trino = MagicMock()
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    events = tuple(
        {
            "source_event_id": index + 1,
            "opta_event_id": index + 1,
            "team_event_id": index + 1,
            "team_id": 1,
            "expanded_minute": min(index, 95),
        }
        for index in range(100)
    )
    commit = replace(
        _commit(),
        events=events,
        is_opta=True,
        schedule_status=6,
        dataset_statuses={"events": "available", "lineups": "empty"},
    )
    monkeypatch.setattr(
        repository,
        "_current_dataset_counts",
        lambda _commits: {
            (commit.league, commit.season, commit.game_id): {"events": 420}
        },
    )

    with pytest.raises(BatchConflict, match="events completeness regression"):
        repository.commit_matches((commit,))

    trino.execute_query.assert_not_called()
    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_completed_non_opta_match_cannot_shrink_any_published_dataset(monkeypatch):
    trino = MagicMock()
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    # A complete event stream: the final-match gate (#1484) applies to non-Opta
    # matches too, so only the lineup regression may reject this commit.
    events = tuple(
        {
            "source_event_id": index + 1,
            "opta_event_id": index + 1,
            "team_event_id": index + 1,
            "team_id": 1,
            "expanded_minute": min(index, 95),
        }
        for index in range(100)
    )
    commit = replace(
        _commit(
            lineups=({"player_id": 10},),
            lineups_available=True,
        ),
        events=events,
        is_opta=False,
        schedule_status=6,
        dataset_statuses={"events": "available", "lineups": "available"},
    )
    monkeypatch.setattr(
        repository,
        "_current_dataset_counts",
        lambda _commits: {
            (commit.league, commit.season, commit.game_id): {"lineups": 2}
        },
    )

    with pytest.raises(BatchConflict, match="lineups completeness regression"):
        repository.commit_matches((commit,))

    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_final_opta_guard_accepts_a_source_declared_shortened_match():
    repository = WhoScoredRepository(writer=MagicMock(), trino=MagicMock())
    events = tuple(
        {
            "source_event_id": index + 1,
            "opta_event_id": index + 1,
            "team_event_id": index + 1,
            "team_id": 1,
            "expanded_minute": min(index, 59),
        }
        for index in range(60)
    )
    commit = replace(
        _commit(),
        events=events,
        is_opta=True,
        schedule_status=6,
        dataset_statuses={"events": "available", "lineups": "empty"},
        datasets={"matches": ({"expanded_max_minute": 60},)},
    )
    commit = replace(
        commit,
        dataset_statuses={
            **commit.dataset_statuses,
            "matches": "available",
        },
    )

    repository.validate_match_commit(commit)


@pytest.mark.unit
def test_idempotent_match_commit_verifies_manifest_and_physical_counts():
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [(_commit().batch_id, 1, 0, '{"events":1,"lineups":0}', 1)],
        [],  # events physical batch was lost
        [],  # lineups physical batch
    ]
    trino.table_exists.return_value = True
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    with pytest.raises(BatchConflict, match="manifest=.*physical=.*parser="):
        repository.commit_matches((_commit(),))

    writer.write_dataframe.assert_not_called()
    physical_sql = trino.execute_query.call_args_list[1].args[0]
    assert "whoscored_events" in physical_sql
    assert "league = 'INT-World Cup' AND season = '2026'" in physical_sql


@pytest.mark.unit
@pytest.mark.parametrize(
    ("latest_state", "latest_age", "expect_heartbeat"),
    [
        ("success", timedelta(days=1), False),
        ("success", timedelta(days=8), True),
        ("retryable", timedelta(hours=1), True),
        ("parse_failed", timedelta(hours=1), True),
    ],
)
def test_unchanged_match_refresh_advances_only_a_due_or_failed_manifest(
    latest_state, latest_age, expect_heartbeat
):
    commit = replace(_commit(), attempt_no=3)
    now = datetime.now()
    trino = MagicMock()
    trino.table_exists.return_value = True
    trino.execute_query.side_effect = [
        [
            (
                commit.batch_id,
                1,
                0,
                '{"events":1,"lineups":0}',
                2,
            )
        ],
        [(commit.batch_id, 1)],
        [],
        [(commit.batch_id, 1)],
        [],
        [
            (
                commit.league,
                commit.season,
                commit.game_id,
                commit.batch_id,
                latest_state,
                now - latest_age,
            )
        ],
    ]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    assert repository.commit_matches([commit]) == (commit.batch_id,)

    if expect_heartbeat:
        writer.write_dataframe.assert_called_once()
        call = writer.write_dataframe.call_args
        assert call.kwargs["table"] == "whoscored_match_ingest_manifest"
        row = call.args[0].iloc[0]
        assert row["state"] == "success"
        assert row["batch_id"] == commit.batch_id
        assert row["attempt_no"] == 3
    else:
        writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_profile_manifest_cannot_hide_a_missing_physical_version():
    commit = ProfileCommit(
        player_id=99,
        profile={"name": "Player"},
        payload_sha256="b" * 64,
        raw_uri="s3://raw/profile.html.gz",
        transport_mode="direct_http",
    )
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [],  # no physical profile version
        [
            (commit.batch_id, 99, "b" * 64, PARSER_VERSION, 0)
        ],  # successful exact manifest exists
        [],  # no physical participation rows
    ]
    trino.table_exists.return_value = True
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    with pytest.raises(BatchConflict, match="committed but has 0 physical"):
        repository.commit_profiles([commit])

    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_profile_commit_rejects_unavailable_participation_structure_before_io():
    trino = MagicMock()
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    with pytest.raises(ValueError, match="participation dataset has invalid status"):
        repository.commit_profiles(
            [
                ProfileCommit(
                    player_id=99,
                    profile={"player_id": 99, "name": "Player"},
                    payload_sha256="b" * 64,
                    raw_uri="s3://raw/profile.html.gz",
                    transport_mode="direct_http",
                    participations_status="not_available",
                )
            ]
        )

    trino.execute_query.assert_not_called()
    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("latest_state", "latest_age", "expect_heartbeat"),
    [
        ("success", timedelta(days=1), False),
        ("success", timedelta(days=91), True),
        ("retryable", timedelta(hours=1), True),
        ("parse_failed", timedelta(hours=1), True),
    ],
)
def test_unchanged_profile_refresh_advances_only_a_due_or_failed_manifest(
    latest_state, latest_age, expect_heartbeat
):
    digest = "b" * 64
    commit = ProfileCommit(
        player_id=99,
        profile={"player_id": 99, "name": "Player"},
        payload_sha256=digest,
        raw_uri="s3://raw/profile.html.gz",
        transport_mode="raw_cache",
    )
    now = datetime.now()
    trino = MagicMock()
    trino.table_exists.return_value = False
    trino.execute_query.side_effect = [
        [
            (commit.batch_id, 99, digest, PARSER_VERSION, 1)
        ],  # exact physical content version
        [(commit.batch_id, 99, digest, PARSER_VERSION, 0)],  # exact historical success
        [
            (commit.batch_id, 99, digest, PARSER_VERSION, 1)
        ],  # verified exact physical version
        [
            (
                99,
                digest,
                PARSER_VERSION,
                latest_state,
                commit.batch_id,
                now - latest_age,
            )
        ],
    ]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    assert repository.commit_profiles([commit]) == (commit.batch_id,)

    if expect_heartbeat:
        writer.write_dataframe.assert_called_once()
        call = writer.write_dataframe.call_args
        assert call.kwargs["table"] == "whoscored_profile_ingest_manifest"
        row = call.args[0].iloc[0]
        assert row["state"] == "success"
        assert row["_profile_batch_id"] == commit.batch_id
    else:
        writer.write_dataframe.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize("participation_count", [0, 1], ids=["empty", "one-row"])
def test_legacy_profile_cannot_suppress_exact_v3_materialisation_and_rerun(
    participation_count,
):
    digest = "c" * 64
    participations = (
        (
            {
                "record_type": "stage",
                "tournament_id": 7,
                "stage_id": 11,
                "team_id": 13,
            },
        )
        if participation_count
        else ()
    )
    commit = ProfileCommit(
        player_id=99,
        profile={"player_id": 99, "name": "Player"},
        payload_sha256=digest,
        raw_uri="s3://raw/profile.html.gz",
        transport_mode="raw_cache",
        participations=participations,
        participations_status="available" if participations else "empty",
    )
    legacy_batch_id = "wspr2-" + "d" * 64
    now = datetime.now()
    exact_physical = (commit.batch_id, 99, digest, PARSER_VERSION, 1)
    exact_success = (
        commit.batch_id,
        99,
        digest,
        PARSER_VERSION,
        participation_count,
    )
    exact_participations = (
        [(commit.batch_id, participation_count)] if participation_count else []
    )
    legacy_latest = (
        99,
        digest,
        PARSER_VERSION,
        "success",
        legacy_batch_id,
        now,
    )
    exact_latest = (
        99,
        digest,
        PARSER_VERSION,
        "success",
        commit.batch_id,
        now,
    )
    trino = MagicMock()
    trino.table_exists.return_value = True
    trino.execute_query.side_effect = [
        [],  # legacy physical row is not the exact v3 physical row
        [],  # legacy success is not the exact v3 success
        [],  # no exact v3 participation rows
        [exact_physical],
        exact_participations,
        [legacy_latest],
        [exact_physical],
        [exact_success],
        exact_participations,
        [exact_physical],
        exact_participations,
        [exact_latest],
    ]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    assert repository.commit_profiles([commit]) == (commit.batch_id,)
    first_publish_calls = list(writer.write_dataframe.call_args_list)
    assert repository.commit_profiles([commit]) == (commit.batch_id,)

    assert writer.write_dataframe.call_args_list == first_publish_calls
    published_tables = [call.kwargs["table"] for call in first_publish_calls]
    expected_tables = ["whoscored_player_profile_versions"]
    if participation_count:
        expected_tables.append("whoscored_player_stage_participations")
    expected_tables.append("whoscored_profile_ingest_manifest")
    assert published_tables == expected_tables
    for call in first_publish_calls:
        frame = call.args[0]
        if "_profile_batch_id" in frame:
            assert set(frame["_profile_batch_id"]) == {commit.batch_id}

    queries = [call.args[0] for call in trino.execute_query.call_args_list]
    exact_physical_queries = [
        sql for sql in queries if "whoscored_player_profile_versions" in sql
    ]
    exact_success_queries = [
        sql for sql in queries if "MAX(COALESCE(participations_count, 0))" in sql
    ]
    assert len(exact_physical_queries) == 4
    assert len(exact_success_queries) == 2
    for sql in [*exact_physical_queries, *exact_success_queries]:
        assert f"_profile_batch_id IN ('{commit.batch_id}')" in sql


@pytest.mark.unit
def test_profile_candidates_are_scope_bounded_and_do_not_refetch_success():
    trino = MagicMock()
    trino.execute_query.return_value = [(7,), (11,)]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    repository.ensure_schema = MagicMock()
    scopes = [
        WhoScoredScope("ENG-Premier League", "2526", SeasonFormat.SPLIT_YEAR),
        WhoScoredScope("INT-World Cup", "2026", SeasonFormat.SINGLE_YEAR),
    ]

    assert repository.list_profile_candidates(scopes=scopes, limit=2) == [7, 11]

    sql = trino.execute_query.call_args.args[0]
    assert "league = 'ENG-Premier League' AND season = '2526'" in sql
    assert "league = 'INT-World Cup' AND season = '2026'" in sql
    assert "SELECT DISTINCT CAST(player_id AS BIGINT) AS player_id" in sql
    assert "m.state = 'success'" in sql
    assert "m._profile_batch_id NOT LIKE 'wspr2-%'" in sql
    assert "m.state = 'retryable'" in sql
    assert "m.retry_after" in sql
    assert "<= CAST(CURRENT_TIMESTAMP AS TIMESTAMP)" in sql
    assert "m.state = 'parse_failed'" in sql
    assert "m.parser_version IS DISTINCT FROM" in sql
    assert "m.state = 'not_available'" in sql
    assert "m.failure_code IS NULL" in sql
    assert "COALESCE(m.http_status, 0) NOT IN (404, 410)" in sql
    assert "m.state = 'terminal'" not in sql
    assert "WHEN m.player_id IS NULL THEN 0" in sql
    assert "m._profile_batch_id NOT LIKE 'wspr2-%' THEN 1" in sql
    assert "LIMIT 2" in sql


@pytest.mark.unit
def test_profile_candidate_snapshot_returns_the_complete_exact_due_identity():
    trino = MagicMock()
    trino.execute_query.return_value = [(11, 2), (7, 2)]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    scopes = [
        WhoScoredScope("INT-World Cup", "2026", SeasonFormat.SINGLE_YEAR),
    ]

    snapshot = repository.profile_candidate_snapshot(scopes=scopes, hard_cap=3_000)

    assert snapshot.player_ids == (7, 11)
    assert snapshot.count == 2
    assert snapshot.payload_sha256 == profile_candidate_payload_sha256((11, 7))
    sql = trino.execute_query.call_args.args[0]
    assert "COUNT(*) OVER () AS exact_candidate_count" in sql
    assert "LIMIT 3001" in sql
    assert "m.state = 'retryable'" in sql
    assert "m.state = 'parse_failed'" in sql


@pytest.mark.unit
def test_profile_candidate_snapshot_fails_with_the_exact_backlog_above_cap():
    trino = MagicMock()
    trino.execute_query.return_value = [(7, 3_001)]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    scopes = [
        WhoScoredScope("INT-World Cup", "2026", SeasonFormat.SINGLE_YEAR),
    ]

    with pytest.raises(ProfileCandidateCapacityExceeded) as raised:
        repository.profile_candidate_snapshot(scopes=scopes, hard_cap=3_000)

    assert raised.value.count == 3_001
    assert raised.value.hard_cap == 3_000


@pytest.mark.unit
def test_profile_candidates_require_a_nonempty_scope_and_honor_zero_limit():
    trino = MagicMock()
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    assert repository.list_profile_candidates(scopes=[], limit=200) == []
    assert (
        repository.list_profile_candidates(
            scopes=[
                WhoScoredScope("ENG-Premier League", "2526", SeasonFormat.SPLIT_YEAR)
            ],
            limit=0,
        )
        == []
    )
    trino.execute_query.assert_not_called()


@pytest.mark.unit
def test_explicit_empty_match_and_preview_sets_never_fall_back_to_all_candidates():
    trino = MagicMock()
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    assert (
        repository.list_match_candidates(
            "INT-World Cup",
            "2026",
            match_ids=(),
        )
        == []
    )
    assert (
        repository.list_preview_candidates(
            "INT-World Cup",
            "2026",
            match_ids=(),
        )
        == []
    )
    trino.execute_query.assert_not_called()


@pytest.mark.unit
def test_match_candidates_replay_failures_after_parser_or_availability_change():
    trino = MagicMock()
    trino.execute_query.return_value = []
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    assert repository.list_match_candidates("INT-World Cup", "2026") == []

    sql = trino.execute_query.call_args.args[0]
    assert "m.state = 'retryable'" in sql
    assert "m.state = 'parse_failed'" in sql
    assert "m.parser_version IS DISTINCT FROM" in sql
    assert "m.availability_version IS DISTINCT FROM" in sql
    assert MATCH_AVAILABILITY_VERSION in sql
    assert "m.state = 'terminal'" not in sql
    assert "m.state = 'success'" in sql
    assert "m.batch_id NOT LIKE 'ws2-%'" in sql
    assert sql.count("m.parser_version IS DISTINCT FROM") >= 2


@pytest.mark.unit
def test_match_candidates_increment_latest_retry_and_reset_after_success():
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [
            (
                123,
                "INT-World Cup",
                "2026",
                "Home-Away",
                datetime(2026, 7, 11),
                6,
                True,
                4,
                "truncated",
                False,
            )
        ],
        [
            (
                124,
                "INT-World Cup",
                "2026",
                "Other-Away",
                datetime(2026, 7, 12),
                6,
                True,
                1,
                None,
                False,
            )
        ],
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    retry = repository.list_match_candidates("INT-World Cup", "2026")
    success_refresh = repository.list_match_candidates("INT-World Cup", "2026")

    assert retry[0].attempt_no == 4
    assert retry[0].previous_failure_code == "truncated"
    assert success_refresh[0].attempt_no == 1
    assert success_refresh[0].previous_failure_code is None
    sql = trino.execute_query.call_args_list[0].args[0]
    assert "whoscored_match_ingest_latest" in sql
    assert "WHEN m.state = 'retryable'" in sql
    assert "THEN COALESCE(m.attempt_no, 0) + 1" in sql
    assert "ELSE 1" in sql


@pytest.mark.unit
def test_backfill_match_candidates_explicitly_include_failed_manifest_states():
    trino = MagicMock()
    trino.execute_query.return_value = []
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    assert (
        repository.list_match_candidates("INT-World Cup", "2026", include_failed=True)
        == []
    )

    sql = trino.execute_query.call_args.args[0]
    assert "m.state IN ('terminal', 'parse_failed')" in sql


@pytest.mark.unit
def test_match_candidates_expose_exact_backlog_count_when_requested():
    trino = MagicMock()
    # Both returned rows carry the exact pre-LIMIT backlog (5) on every row.
    trino.execute_query.return_value = [
        (123, "INT-World Cup", "2026", "A-B", datetime(2026, 7, 11), 6, True, 1, None, False, 5),
        (124, "INT-World Cup", "2026", "C-D", datetime(2026, 7, 12), 6, True, 1, None, False, 5),
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    candidates = repository.list_match_candidates(
        "INT-World Cup", "2026", limit=2, include_exact_count=True
    )

    sql = trino.execute_query.call_args.args[0]
    assert "COUNT(*) OVER () AS exact_candidate_count" in sql
    assert [candidate.game_id for candidate in candidates] == [123, 124]
    assert [candidate.exact_candidate_count for candidate in candidates] == [5, 5]


@pytest.mark.unit
def test_match_candidates_omit_the_exact_count_projection_by_default():
    trino = MagicMock()
    trino.execute_query.return_value = []
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    candidates = repository.list_match_candidates("INT-World Cup", "2026")

    sql = trino.execute_query.call_args.args[0]
    assert "exact_candidate_count" not in sql
    assert candidates == []


@pytest.mark.unit
def test_backfill_freeze_includes_every_completed_match_regardless_manifest():
    trino = MagicMock()
    trino.execute_query.return_value = []
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    assert repository.list_completed_match_candidates("INT-World Cup", "2026") == []

    sql = " ".join(trino.execute_query.call_args.args[0].split())
    # Only the retry ceiling (#1476) and a terminal truncation (#1484) narrow
    # the frozen history plan.
    assert (
        "AND (NOT ( COALESCE(m.state, '') = 'retryable' "
        "AND COALESCE(m.attempt_no, 0) >= 8 ) "
        "AND NOT ( COALESCE(m.state, '') = 'terminal' "
        "AND COALESCE(m.failure_code, '') = 'truncated' ))"
    ) in sql
    assert "retry_after" not in sql
    assert "parser_version IS DISTINCT FROM" not in sql


@pytest.mark.unit
def test_probe_verdicts_come_from_the_latest_ingest_view_only():
    trino = MagicMock()
    trino.execute_query.return_value = [(2, "not_available"), (1, "success")]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    states = repository.list_match_ingest_states(
        "WS-252-26", "2526", match_ids=[2, 1, 2]
    )

    assert states == {1: "success", 2: "not_available"}
    sql = trino.execute_query.call_args.args[0]
    assert "whoscored_match_ingest_latest" in sql
    assert "league = 'WS-252-26'" in sql
    assert "season = '2526'" in sql
    assert "game_id IN (1,2)" in sql
    assert repository.list_match_ingest_states("WS-252-26", "2526", match_ids=[]) == {}
    assert trino.execute_query.call_count == 1


@pytest.mark.unit
def test_backfill_profile_freeze_ignores_mutable_manifest_state():
    trino = MagicMock()
    trino.execute_query.return_value = [(7,), (11,)]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    scope = WhoScoredScope("INT-World Cup", "2026", SeasonFormat.SINGLE_YEAR)

    assert repository.list_roster_player_ids(scopes=[scope]) == [7, 11]

    sql = trino.execute_query.call_args.args[0]
    assert "SELECT DISTINCT CAST(player_id AS BIGINT)" in sql
    assert "league = 'INT-World Cup' AND season = '2026'" in sql
    assert "profile_ingest_manifest" not in sql


@pytest.mark.unit
def test_preview_candidates_bound_success_refresh_and_honor_failure_backoff():
    trino = MagicMock()
    trino.execute_query.return_value = [
        (456, "Home-Away", datetime(2026, 7, 11), "Home", "Away", 3, True)
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    candidates = repository.list_preview_candidates("INT-World Cup", "2026", limit=10)

    assert candidates[0]["attempt_no"] == 3
    assert candidates[0]["force_refresh"] is True
    sql = trino.execute_query.call_args.args[0]
    assert "whoscored_preview_ingest_latest" in sql
    assert "m.state = 'retryable'" in sql
    assert "m.retry_after" in sql
    assert "WHEN m.state = 'retryable'" in sql
    assert "THEN COALESCE(m.attempt_no, 0) + 1" in sql
    assert "WHEN m.state = 'retryable' THEN TRUE" not in sql
    assert "ELSE 1" in sql
    assert "CURRENT_TIMESTAMP - INTERVAL '6' HOUR" in sql
    # Only a current-parser success close to kickoff may bypass raw after its
    # TTL. Older completed matches remain inside the recovery window for
    # unseen/retry/parser-stale work, but cannot trigger another network fetch.
    assert sql.count("AND s.date >= CAST(") == 2
    assert sql.count("CURRENT_TIMESTAMP - INTERVAL '3' HOUR") == 2
    assert "m.state = 'success'" in sql
    assert "m.state = 'parse_failed'" in sql
    assert "m.parser_version IS DISTINCT FROM" in sql
    assert "m.state = 'terminal'" not in sql


@pytest.mark.unit
def test_zero_row_preview_is_committed_only_through_manifest():
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [],  # no successful manifest
        [],  # no physical rows before commit
        [],  # zero-row batch is physically complete after commit
    ]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    commit = _preview_commit()

    assert repository.commit_previews((commit,)) == (commit.batch_id,)

    writer.write_dataframe.assert_called_once()
    call = writer.write_dataframe.call_args
    assert call.kwargs["table"] == "whoscored_preview_ingest_manifest"
    row = call.args[0].iloc[0]
    assert row["state"] == "success"
    assert row["missing_players_count"] == 0
    assert row["batch_id"] == commit.batch_id


@pytest.mark.unit
def test_preview_payload_is_appended_before_manifest_commit():
    trino = MagicMock()
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    commit = _preview_commit(
        rows=(
            {
                "league": "INT-World Cup",
                "season": "2026",
                "game_id": 456,
                "team": "Home",
                "player_id": 10,
                "player": "Player",
                "reason": "Injury",
                "status": "Out",
            },
        )
    )
    trino.execute_query.side_effect = [
        [],  # no successful manifest
        [],  # no physical rows before commit
        [(commit.batch_id, 1)],  # physical batch after append
    ]

    repository.commit_previews((commit,))

    calls = writer.write_dataframe.call_args_list
    assert [call.kwargs["table"] for call in calls] == [
        "whoscored_missing_players",
        "whoscored_preview_ingest_manifest",
    ]
    payload = calls[0].args[0].iloc[0]
    assert payload["_preview_batch_id"] == commit.batch_id
    assert payload["_payload_sha256"] == commit.payload_sha256


@pytest.mark.unit
def test_preview_chunk_writes_one_dataset_frame_and_one_manifest_frame():
    writer = MagicMock()
    trino = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    commits = (
        _preview_commit(
            game_id=456,
            digest="c" * 64,
            rows=({"team": "Home", "player_id": 10},),
        ),
        _preview_commit(
            game_id=457,
            digest="d" * 64,
            rows=({"team": "Away", "player_id": 11},),
        ),
    )
    trino.execute_query.side_effect = [
        [],  # no successful manifests
        [],  # no physical batches
        [(commits[0].batch_id, 1), (commits[1].batch_id, 1)],
    ]

    assert repository.commit_previews(commits) == tuple(
        commit.batch_id for commit in commits
    )

    calls = writer.write_dataframe.call_args_list
    assert [call.kwargs["table"] for call in calls] == [
        "whoscored_missing_players",
        "whoscored_preview_ingest_manifest",
    ]
    payload = calls[0].args[0]
    manifest = calls[1].args[0]
    assert len(payload) == len(manifest) == 2
    assert set(payload["_preview_batch_id"]) == {commit.batch_id for commit in commits}
    assert set(manifest["game_id"]) == {456, 457}


@pytest.mark.unit
def test_preview_complete_orphan_is_reused_after_crash():
    writer = MagicMock()
    trino = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    commit = _preview_commit(rows=({"team": "Home", "player_id": 10},))
    trino.execute_query.side_effect = [
        [],  # the prior attempt crashed before its manifest write
        [(commit.batch_id, 1)],  # complete orphan payload
        [(commit.batch_id, 1)],  # verification
    ]

    repository.commit_previews((commit,))

    writer.write_dataframe.assert_called_once()
    assert writer.write_dataframe.call_args.kwargs["table"] == (
        "whoscored_preview_ingest_manifest"
    )


@pytest.mark.unit
def test_preview_partial_orphan_fails_closed():
    writer = MagicMock()
    trino = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    commit = _preview_commit(
        rows=(
            {"team": "Home", "player_id": 10},
            {"team": "Home", "player_id": 11},
        )
    )
    trino.execute_query.side_effect = [
        [],
        [(commit.batch_id, 1)],
    ]

    with pytest.raises(BatchConflict, match="partial physical batch 1/2"):
        repository.commit_previews((commit,))

    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_preview_not_available_dataset_cannot_hide_previous_snapshot():
    trino = MagicMock()
    trino.table_exists.return_value = True
    trino.execute_query.return_value = [
        (json.dumps({"preview_lineups": "available"}), None, 0)
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    commit = _preview_commit(
        datasets={"preview_lineups": ()},
    )
    commit = replace(
        commit,
        dataset_statuses={
            "missing_players": "empty",
            "preview_lineups": "not_available",
        },
    )

    with pytest.raises(ValueError, match="not available"):
        repository.validate_preview_commit(commit)


@pytest.mark.unit
def test_preview_not_available_dataset_still_publishes_a_first_snapshot():
    trino = MagicMock()
    trino.table_exists.return_value = True
    trino.execute_query.return_value = []
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    commit = _preview_commit(
        datasets={"preview_lineups": ()},
    )
    commit = replace(
        commit,
        dataset_statuses={
            "missing_players": "not_available",
            "preview_lineups": "empty",
        },
    )

    repository.validate_preview_commit(commit)

    datasets, counts, _ = repository._prepare_preview_commit(commit)
    assert counts == {"missing_players": 0, "preview_lineups": 0}
    assert not datasets["missing_players"]


@pytest.mark.unit
def test_replaying_a_never_rendered_preview_dataset_stays_publishable():
    # A resumed backfill chunk republishes the very same page.  The previous
    # snapshot itself carries not_available for that dataset, so nothing can be
    # hidden and the replay must not fail closed.
    trino = MagicMock()
    trino.table_exists.return_value = True
    trino.execute_query.return_value = [
        (
            json.dumps(
                {"missing_players": "not_available", "preview_lineups": "available"}
            ),
            None,
            0,
        )
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    commit = _preview_commit(datasets={"preview_lineups": ()})
    commit = replace(
        commit,
        dataset_statuses={
            "missing_players": "not_available",
            "preview_lineups": "empty",
        },
    )

    repository.validate_preview_commit(commit)


@pytest.mark.unit
def test_publishing_rows_re_arms_the_refusal_within_one_process():
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [],  # no successful manifest for this batch
        [],  # no physical rows before commit
        [(_preview_commit(rows=({"team": "Home", "player_id": 10},)).batch_id, 1)],
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    commit = _preview_commit(rows=({"team": "Home", "player_id": 10},))

    assert repository.commit_previews((commit,)) == (commit.batch_id,)

    # The freshly published snapshot does carry rows, so a later zero-row
    # commit for the same game would hide it — the refusal must be back on.
    hollow = replace(commit, dataset_statuses={"missing_players": "not_available"})
    hollow = replace(hollow, missing_players=())
    with pytest.raises(ValueError, match="not available"):
        repository.validate_preview_commit(hollow)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("latest_state", "latest_age", "expect_heartbeat"),
    [
        ("success", timedelta(hours=1), False),
        ("success", timedelta(hours=7), True),
        ("retryable", timedelta(hours=1), True),
        ("parse_failed", timedelta(hours=1), True),
    ],
)
def test_unchanged_preview_refresh_advances_only_a_due_or_failed_manifest(
    latest_state, latest_age, expect_heartbeat
):
    trino = MagicMock()
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    commit = _preview_commit(
        rows=(
            {
                "team": "Home",
                "player_id": 10,
                "player": "Player",
                "reason": "Injury",
                "status": "Out",
            },
        )
    )
    trino.execute_query.side_effect = [
        [
            (commit.batch_id, 1, '{"missing_players":1}', 1)
        ],  # same successful payload was committed before
        [(commit.batch_id, 1)],  # its physical batch is exact
        [(commit.batch_id, 1)],  # verification reuses it
        [
            (
                commit.league,
                commit.season,
                commit.game_id,
                commit.batch_id,
                latest_state,
                datetime.now(timezone.utc).replace(tzinfo=None) - latest_age,
            )
        ],
    ]

    repository.commit_previews((commit,))

    if expect_heartbeat:
        writer.write_dataframe.assert_called_once()
        assert writer.write_dataframe.call_args.kwargs["table"] == (
            "whoscored_preview_ingest_manifest"
        )
    else:
        writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_preview_failure_persists_backoff_without_touching_payload():
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=MagicMock())
    retry_after = datetime(2026, 7, 12)

    repository.record_preview_failure(
        PreviewFailure(
            game_id=456,
            league="INT-World Cup",
            season="2026",
            game="Home-Away",
            state="retryable",
            failure_code="timeout",
            error="timed out",
            retry_after=retry_after,
            attempt_no=2,
        )
    )

    call = writer.write_dataframe.call_args
    assert call.kwargs["table"] == "whoscored_preview_ingest_manifest"
    row = call.args[0].iloc[0]
    assert row["state"] == "retryable"
    assert row["missing_players_count"] is None
    assert row["retry_after"] == retry_after
    assert row["attempt_no"] == 2


@pytest.mark.unit
@pytest.mark.parametrize(
    ("state", "retry_after", "completed"),
    [
        ("retryable", datetime(2026, 7, 11, 12, 0), False),
        ("terminal", None, True),
        ("parse_failed", None, True),
    ],
)
def test_record_profile_failure_writes_current_manifest_shape(
    state, retry_after, completed
):
    trino = MagicMock()
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    repository.record_profile_failure(
        player_id=99,
        state=state,
        failure_code="timeout" if state == "retryable" else "http_status",
        error="source failed",
        retry_after=retry_after,
        transport_mode="direct_http",
        http_status=None if state == "retryable" else 404,
    )

    call = writer.write_dataframe.call_args
    row = call.args[0].iloc[0]
    assert call.kwargs["table"] == "whoscored_profile_ingest_manifest"
    assert call.kwargs["partition_spec"] == [("player_id", "bucket(32)")]
    assert set(row.index) == {
        "player_id",
        "payload_sha256",
        "raw_uri",
        "parser_version",
        "availability_version",
        "state",
        "http_status",
        "failure_code",
        "error",
        "attempt_no",
        "retry_after",
        "transport_mode",
        "proxy_mode",
        "direct_bytes",
        "paid_bytes",
        "fetched_at",
        "completed_at",
        "_profile_batch_id",
        "_entity_type",
    }
    assert row["player_id"] == 99
    assert row["state"] == state
    assert row["attempt_no"] == 1
    assert row["retry_after"] == retry_after or (
        retry_after is None and row["retry_after"] is None
    )
    assert (row["completed_at"] is not None) is completed
    assert row["_entity_type"] == "profile_manifest"
    assert row["_profile_batch_id"] is None


@pytest.mark.unit
def test_profile_failure_state_requires_consistent_backoff():
    repository = WhoScoredRepository(writer=MagicMock(), trino=MagicMock())

    with pytest.raises(ValueError, match="requires retry_after"):
        repository.record_profile_failure(
            player_id=1,
            state="retryable",
            failure_code="timeout",
            error="timeout",
            retry_after=None,
        )

    with pytest.raises(ValueError, match="cannot have retry_after"):
        repository.record_profile_failure(
            player_id=1,
            state="terminal",
            failure_code="http_status",
            error="gone",
            retry_after=datetime(2026, 7, 11),
        )

    with pytest.raises(ValueError, match="cannot have retry_after"):
        repository.record_profile_failure(
            player_id=1,
            state="parse_failed",
            failure_code="content",
            error="layout changed",
            retry_after=datetime(2026, 7, 11),
        )


@pytest.mark.unit
def test_match_parse_failure_manifest_keeps_raw_identity_for_offline_replay():
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=MagicMock())

    repository.record_failure(
        ManifestFailure(
            game_id=123,
            league="INT-World Cup",
            season="2026",
            state="parse_failed",
            failure_code="content",
            error="layout changed",
            retry_after=None,
            attempt_no=1,
            payload_sha256="a" * 64,
            raw_uri="s3://raw/match.html.gz",
        )
    )

    row = writer.write_dataframe.call_args.args[0].iloc[0]
    assert row["state"] == "parse_failed"
    assert row["payload_sha256"] == "a" * 64
    assert row["raw_uri"] == "s3://raw/match.html.gz"
    assert row["parser_version"] == PARSER_VERSION
    assert row["availability_version"] == MATCH_AVAILABILITY_VERSION


@pytest.mark.unit
def test_match_not_available_manifest_is_a_terminal_source_state():
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=MagicMock())

    outcome_batch_id = repository.record_failure(
        ManifestFailure(
            game_id=123,
            league="WS-100-208",
            season="2026",
            state="not_available",
            failure_code="source_not_available",
            error="non-Opta match has no matchCentreData",
            retry_after=None,
            attempt_no=1,
            http_status=404,
        )
    )

    row = writer.write_dataframe.call_args.args[0].iloc[0]
    assert row["state"] == "not_available"
    assert bool(row["is_final"]) is True
    assert row["retry_after"] is None
    assert row["batch_id"] == outcome_batch_id
    assert str(outcome_batch_id).startswith("wsna2-v3-")


@pytest.mark.unit
def test_profile_v3_batch_identity_is_not_ambiguous_under_nul_inputs():
    left = ProfileCommit(
        player_id=99,
        profile={"player_id": 99},
        payload_sha256="a\0b",
        parser_version="c",
        raw_uri="s3://raw/left",
        transport_mode="raw_cache",
    )
    right = ProfileCommit(
        player_id=99,
        profile={"player_id": 99},
        payload_sha256="a",
        parser_version="b\0c",
        raw_uri="s3://raw/right",
        transport_mode="raw_cache",
    )

    assert left.batch_id != right.batch_id
    assert left.batch_id.startswith("wspr2-v3-")
    assert right.batch_id.startswith("wspr2-v3-")


@pytest.mark.unit
def test_scope_bundle_rejects_cross_scope_rows_before_publish():
    trino = MagicMock()
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    with pytest.raises(ValueError, match="outside"):
        repository.commit_scope_bundle(
            league="INT-World Cup",
            season="2026",
            entity_group="season",
            datasets={
                "whoscored_schedule": [{"league": "ENG-Premier League", "game_id": 1}]
            },
            distinct_keys={"whoscored_schedule": "game_id"},
            payload_sha256="a" * 64,
            raw_uris=["s3://raw/schedule.json.gz"],
        )

    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_scope_bundle_authoritative_empty_cannot_shrink_published_snapshot():
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [],
        [('{"whoscored_schedule":1}',)],
    ]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    from scrapers.whoscored.repository import ScheduleCompletenessError

    with pytest.raises(ScheduleCompletenessError, match="published snapshot cannot shrink") as caught:
        repository.commit_scope_bundle(
            league="INT-World Cup",
            season="2026",
            entity_group="season",
            datasets={"whoscored_schedule": []},
            distinct_keys={"whoscored_schedule": "game_id"},
            payload_sha256="a" * 64,
            raw_uris=["s3://raw/schedule.json.gz"],
            source_empty={"whoscored_schedule"},
        )

    assert isinstance(caught.value, ValueError)
    assert (caught.value.new_count, caught.value.old_count) == (0, 1)
    writer.write_dataframe.assert_not_called()


def _shrunk_incidents_bundle():
    base = {"league": "WS-233-85", "season": "2026"}
    return {
        "league": "WS-233-85",
        "season": "2026",
        "entity_group": "season",
        "datasets": {
            "whoscored_schedule": [
                dict(base, game_id=2040137),
                dict(base, game_id=2040138),
            ],
            "whoscored_match_incidents": [
                dict(base, game_id=2040138, entity_key="2040138:incidents[0]"),
                dict(base, game_id=2040138, entity_key="2040138:incidents[1]"),
            ],
        },
        "distinct_keys": {
            "whoscored_schedule": "game_id",
            "whoscored_match_incidents": "entity_key",
        },
        "payload_sha256": "a" * 64,
        "raw_uris": ["s3://raw/schedule.json.gz"],
    }


@pytest.mark.unit
def test_incidents_shrink_names_the_games_with_fewer_rows():
    # #2473: the rejected snapshot says which game lost rows (2040137: 4 -> 0).
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [],
        [('{"whoscored_schedule":2,"whoscored_match_incidents":6}',)],
        [("wss2-" + "b" * 64,)],
        [("2040137", "4"), ("2040138", "2")],
    ]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    with pytest.raises(ValueError, match="published snapshot cannot shrink") as caught:
        repository.commit_scope_bundle(**_shrunk_incidents_bundle())

    message = str(caught.value)
    assert message.startswith(
        "whoscored_match_incidents completeness guard: new=2, old=6, "
        "published snapshot cannot shrink"
    )
    assert message.endswith("; games with fewer rows: [2040137:4->0]")
    sql = [call.args[0] for call in trino.execute_query.call_args_list]
    assert sql[2].startswith("SELECT batch_id FROM")
    assert "AND _scope_batch_id = 'wss2-" + "b" * 64 + "' GROUP BY game_id" in sql[3]
    assert (
        "FROM iceberg.bronze.whoscored_match_incidents "
        "WHERE league = 'WS-233-85' AND season = '2026'" in sql[3]
    )
    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_incidents_shrink_keeps_plain_guard_message_when_detail_is_unavailable():
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [],
        [('{"whoscored_schedule":2,"whoscored_match_incidents":6}',)],
        RuntimeError("trino unavailable"),
    ]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    with pytest.raises(ValueError) as caught:
        repository.commit_scope_bundle(**_shrunk_incidents_bundle())

    assert str(caught.value) == (
        "whoscored_match_incidents completeness guard: new=2, old=6, "
        "published snapshot cannot shrink"
    )
    writer.write_dataframe.assert_not_called()


PINNED_BATCH = "wss2-8543ab75bb379088d8439e5e1a2288baf4d1d3b4026c05be8050b770129656fb"
PINNED_OLD = {"2040137": 4, "2040138": 1770}


def _approved_revision(repository, *, published=(PINNED_BATCH, PINNED_OLD), rows=None, **identity):
    arguments = {
        "table": "whoscored_match_incidents",
        "league": "WS-233-85",
        "season": "2026",
    }
    arguments.update(identity)
    if rows is None:
        rows = [{"game_id": 2040138}] * 1770
    return repository._approved_scope_source_revision(
        published=published, new_rows=rows, **arguments
    )


@pytest.mark.unit
def test_approved_scope_revision_accepts_exactly_the_pinned_transition():
    repository = WhoScoredRepository(writer=MagicMock(), trino=MagicMock())

    assert _approved_revision(repository) is True
    # Other games may grow: the approval only covers the one that shrank.
    assert _approved_revision(
        repository, rows=[{"game_id": 2040138}] * 1770 + [{"game_id": 2040139}]
    ) is True
    repository.trino.execute_query.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("case", "published", "rows", "identity"),
    [
        ("other-league", (PINNED_BATCH, PINNED_OLD), None, {"league": "WS-252-9"}),
        ("other-table", (PINNED_BATCH, PINNED_OLD), None, {"table": "whoscored_match_bets"}),
        ("other-published-batch", ("wss2-" + "c" * 64, PINNED_OLD), None, {}),
        ("other-published-total", (PINNED_BATCH, {"2040137": 4, "2040138": 1771}), None, {}),
        ("game-had-other-rows", (PINNED_BATCH, {"2040137": 3, "2040138": 1771}), None, {}),
        ("game-keeps-a-row", (PINNED_BATCH, PINNED_OLD), [{"game_id": 2040137}] + [{"game_id": 2040138}] * 1769, {}),
        ("another-game-loses-rows", (PINNED_BATCH, PINNED_OLD), [{"game_id": 2040138}] * 1769, {}),
        ("row-without-game", (PINNED_BATCH, PINNED_OLD), [{"game_id": 2040138}] * 1770 + [{"entity_key": "x"}], {}),
        ("nothing-published", ("", {}), None, {}),
    ],
)
def test_approved_scope_revision_rejects_any_other_difference(case, published, rows, identity):
    repository = WhoScoredRepository(writer=MagicMock(), trino=MagicMock())

    assert _approved_revision(repository, published=published, rows=rows, **identity) is False


def _pinned_bundle(incidents):
    base = {"league": "WS-233-85", "season": "2026"}
    return {
        "league": "WS-233-85",
        "season": "2026",
        "entity_group": "season",
        "datasets": {
            "whoscored_schedule": [dict(base, game_id=2040137), dict(base, game_id=2040138)],
            "whoscored_match_incidents": incidents,
        },
        "distinct_keys": {
            "whoscored_schedule": "game_id",
            "whoscored_match_incidents": "entity_key",
        },
        "payload_sha256": "a" * 64,
        "raw_uris": ["s3://raw/schedule.json.gz"],
    }


def _pinned_storage(incidents):
    """Trino and writer fakes for one season commit on top of the pinned snapshot."""
    base = {"league": "WS-233-85", "season": "2026"}
    rows_by_table = {
        "whoscored_schedule": [dict(base, game_id=2040137), dict(base, game_id=2040138)],
        "whoscored_match_incidents": incidents,
    }
    physical: dict[str, int] = {}
    queries: list[str] = []

    def execute_query(sql):
        queries.append(sql)
        if sql.startswith("SELECT entity_counts_json, dataset_states_json"):
            return []
        if sql.startswith("SELECT entity_counts_json FROM"):
            return [('{"whoscored_schedule":2,"whoscored_match_incidents":1774}',)]
        if sql.startswith("SELECT batch_id FROM"):
            return [(PINNED_BATCH,)]
        if sql.startswith("SELECT CAST(game_id AS varchar)"):
            return [(game, str(count)) for game, count in PINNED_OLD.items()]
        if sql.startswith("SELECT COUNT(*) FROM"):
            table = sql.split(" FROM ", 1)[1].split(" ", 1)[0].rsplit(".", 1)[-1]
            return [(physical.get(table, 0),)]
        return []

    trino = MagicMock()
    trino.execute_query.side_effect = execute_query
    writer = MagicMock()

    def write_dataframe(frame, *, table, **_kwargs):
        physical[table] = int(len(frame))

    writer.write_dataframe.side_effect = write_dataframe
    return trino, writer, physical, queries


@pytest.mark.unit
def test_incidents_shrink_is_published_for_the_approved_transition(caplog):
    incidents = [
        {"league": "WS-233-85", "season": "2026", "game_id": 2040138, "entity_key": f"2040138:incidents[{i}]"}
        for i in range(1770)
    ]
    trino, writer, physical, queries = _pinned_storage(incidents)
    repository = WhoScoredRepository(writer=writer, trino=trino)

    with caplog.at_level("INFO"):
        batch_id = repository.commit_scope_bundle(**_pinned_bundle(incidents))

    assert batch_id.startswith("wss2-")
    assert physical["whoscored_match_incidents"] == 1770
    assert physical["whoscored_schedule"] == 2
    # The published rows were read once, bound to the league, the season and the batch.
    read = [sql for sql in queries if sql.startswith("SELECT CAST(game_id AS varchar)")]
    assert len(read) == 1
    assert (
        "FROM iceberg.bronze.whoscored_match_incidents "
        "WHERE league = 'WS-233-85' AND season = '2026' "
        "AND _scope_batch_id = '" + PINNED_BATCH + "' GROUP BY game_id" in read[0]
    )
    assert "approved source revision issue=2473 league=WS-233-85 season=2026" in caplog.text
    assert "game=2040137 rows=4->0" in caplog.text


@pytest.mark.unit
def test_incidents_shrink_with_a_second_lost_game_stays_rejected(caplog):
    incidents = [
        {"league": "WS-233-85", "season": "2026", "game_id": 2040138, "entity_key": f"2040138:incidents[{i}]"}
        for i in range(1769)
    ]
    trino, writer, physical, _queries = _pinned_storage(incidents)
    repository = WhoScoredRepository(writer=writer, trino=trino)

    with caplog.at_level("INFO"), pytest.raises(ValueError) as caught:
        repository.commit_scope_bundle(**_pinned_bundle(incidents))

    assert "approved source revision" not in caplog.text
    assert str(caught.value).endswith(
        "; games with fewer rows: [2040137:4->0, 2040138:1770->1769]"
    )
    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_approved_scope_revision_is_spent_once_the_smaller_snapshot_is_published():
    repository = WhoScoredRepository(writer=MagicMock(), trino=MagicMock())
    published_after = ("wss2-" + "d" * 64, {"2040138": 1770})

    # The approved snapshot is now the published one: a further shrink is a
    # new correction that nobody approved.
    assert _approved_revision(
        repository,
        published=published_after,
        rows=[{"game_id": 2040138}] * 1769,
    ) is False


@pytest.mark.unit
def test_schedule_guard_still_fires_beside_an_approved_incidents_shrink():
    incidents = [
        {"league": "WS-233-85", "season": "2026", "game_id": 2040138, "entity_key": f"2040138:incidents[{i}]"}
        for i in range(1770)
    ]
    trino, writer, _physical, _queries = _pinned_storage(incidents)
    repository = WhoScoredRepository(writer=writer, trino=trino)
    bundle = _pinned_bundle(incidents)
    bundle["datasets"]["whoscored_schedule"] = [
        {"league": "WS-233-85", "season": "2026", "game_id": 2040138}
    ]

    from scrapers.whoscored.repository import ScheduleCompletenessError

    with pytest.raises(ScheduleCompletenessError):
        repository.commit_scope_bundle(**bundle)

    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_incidents_shrink_stays_rejected_when_the_published_rows_cannot_be_read():
    incidents = [
        {"league": "WS-233-85", "season": "2026", "game_id": 2040138, "entity_key": f"2040138:incidents[{i}]"}
        for i in range(1770)
    ]
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [],
        [('{"whoscored_schedule":2,"whoscored_match_incidents":1774}',)],
        [(PINNED_BATCH,)],
        RuntimeError("trino unavailable"),
    ]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    with pytest.raises(ValueError) as caught:
        repository.commit_scope_bundle(**_pinned_bundle(incidents))

    assert str(caught.value) == (
        "whoscored_match_incidents completeness guard: new=1770, old=1774, "
        "published snapshot cannot shrink"
    )
    from scrapers.whoscored.repository import IncidentsCompletenessError

    assert isinstance(caught.value, IncidentsCompletenessError)
    assert caught.value.published_batch_id == ""
    assert caught.value.dropped_games == {}
    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_incidents_shrink_raises_typed_error_carrying_the_published_diff():
    # #WS-233-85: the guard stays strict, but the typed error names the
    # published batch and the per-game before/after so sync_schedule can
    # retain the published rows of games the source emptied.
    from scrapers.whoscored.repository import IncidentsCompletenessError

    trino = MagicMock()
    trino.execute_query.side_effect = [
        [],
        [('{"whoscored_schedule":2,"whoscored_match_incidents":6}',)],
        [("wss2-" + "b" * 64,)],
        [("2040137", "4"), ("2040138", "2")],
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    with pytest.raises(
        IncidentsCompletenessError, match="published snapshot cannot shrink"
    ) as caught:
        repository.commit_scope_bundle(**_shrunk_incidents_bundle())

    exc = caught.value
    assert isinstance(exc, ValueError)
    assert (exc.new_count, exc.old_count) == (2, 6)
    assert exc.published_batch_id == "wss2-" + "b" * 64
    assert exc.dropped_games == {2040137: (4, 0)}
    assert str(exc).endswith("; games with fewer rows: [2040137:4->0]")


@pytest.mark.unit
def test_incidents_shrink_typed_error_names_partial_drops_too():
    # A partial loss (some rows remain) must be visible in the diff so the
    # service refuses to retain instead of re-publishing a smaller snapshot.
    from scrapers.whoscored.repository import IncidentsCompletenessError

    bundle = _shrunk_incidents_bundle()
    bundle["datasets"]["whoscored_match_incidents"] = [
        {"league": "WS-233-85", "season": "2026", "game_id": 2040137,
         "entity_key": "2040137:incidents[0]"},
        *[
            {"league": "WS-233-85", "season": "2026", "game_id": 2040138,
             "entity_key": f"2040138:incidents[{i}]"}
            for i in range(2)
        ],
    ]
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [],
        [('{"whoscored_schedule":2,"whoscored_match_incidents":6}',)],
        [("wss2-" + "b" * 64,)],
        [("2040137", "4"), ("2040138", "2")],
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    with pytest.raises(IncidentsCompletenessError) as caught:
        repository.commit_scope_bundle(**bundle)

    assert caught.value.dropped_games == {2040137: (4, 1)}


def _scope_storage_without_history():
    """Trino and writer fakes for a fresh three-table scope commit."""
    physical: dict[str, int] = {}
    writes: list[tuple[str, dict]] = []

    def execute_query(sql):
        if sql.startswith("SELECT entity_counts_json, dataset_states_json"):
            return []
        if sql.startswith("SELECT entity_counts_json FROM"):
            return []
        if sql.startswith("SELECT COUNT(*) FROM"):
            table = sql.split(" FROM ", 1)[1].split(" ", 1)[0].rsplit(".", 1)[-1]
            return [(physical.get(table, 0),)]
        raise AssertionError(sql)

    trino = MagicMock()
    trino.execute_query.side_effect = execute_query

    def write_dataframe(frame, *, table, **kwargs):
        writes.append((table, kwargs))
        physical[table] = int(len(frame))

    writer = MagicMock()
    writer.write_dataframe.side_effect = write_dataframe
    return trino, writer, writes


@pytest.mark.unit
def test_scope_bundle_writes_bulk_arrow_for_schedule_incidents_and_bets():
    from scrapers.whoscored.repository import _SCOPE_BULK_ARROW_TABLES

    assert _SCOPE_BULK_ARROW_TABLES == frozenset(
        {
            "whoscored_player_stage_stats",
            "whoscored_team_stage_stats",
            "whoscored_referee_stage_stats",
            "whoscored_schedule",
            "whoscored_match_incidents",
            "whoscored_match_bets",
        }
    )
    trino, writer, writes = _scope_storage_without_history()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    base = {"league": "INT-World Cup", "season": "2026"}
    season_table = "whoscored_stage_standings"

    batch_id = repository.commit_scope_bundle(
        league="INT-World Cup",
        season="2026",
        entity_group="season",
        datasets={
            "whoscored_schedule": [dict(base, game_id=1)],
            "whoscored_match_incidents": [
                dict(base, game_id=1, entity_key="1:incidents[0]")
            ],
            "whoscored_match_bets": [dict(base, game_id=1, entity_key="1:offer0")],
            season_table: [dict(base, entity_key="st-0")],
        },
        distinct_keys={
            "whoscored_schedule": "game_id",
            "whoscored_match_incidents": "entity_key",
            "whoscored_match_bets": "entity_key",
            season_table: "entity_key",
        },
        payload_sha256="a" * 64,
        raw_uris=["s3://raw/schedule.json.gz"],
    )

    assert batch_id.startswith("wss2-")
    written = {table: kwargs for table, kwargs in writes}
    for table in (
        "whoscored_schedule",
        "whoscored_match_incidents",
        "whoscored_match_bets",
    ):
        assert written[table]["bulk_arrow"] is True
    # Season tables keep the chunked Trino write path.
    assert written[season_table]["bulk_arrow"] is False
    assert "bulk_arrow" not in written["whoscored_scope_ingest_manifest"]
    # One PyIceberg append per business table instead of chunked inserts.
    assert len(writes) == 5


@pytest.mark.unit
def test_discovered_catalog_persists_each_table_with_one_bulk_arrow_append():
    from scrapers.whoscored.catalog import WhoScoredCatalog
    from scrapers.whoscored.repository import CATALOG_MANIFEST_TABLE

    rows = {
        "competitions": (
            {
                "competition_id": "INT-World Cup",
                "region_id": 247,
                "tournament_id": 36,
                "tournament_name": "World Cup",
                "source_sex": 1,
                "eligibility": "included",
                "classification_reason": "source_sex_male_no_youth_marker",
            },
        ),
        "seasons": (
            {
                "competition_id": "INT-World Cup",
                "source_season_id": 9967,
                "season_id": "2026",
                "source_label": "World Cup 2026",
                "season_format": "single_year",
                "source_url": "https://www.whoscored.com/Seasons/9967",
                "is_active": True,
                "eligibility": "included",
                "classification_reason": "source_season_menu",
            },
        ),
        "stages": (
            {
                "competition_id": "INT-World Cup",
                "league": "INT-World Cup",
                "season": "2026",
                "region_id": 247,
                "tournament_id": 36,
                "source_season_id": 9967,
                "stage_id": 23752,
                "stage": "Group stage",
                "source_url": "https://www.whoscored.com/Seasons/9967/Stages/23752",
                "eligibility": "included",
                "classification_reason": "source_calendar",
            },
        ),
    }
    catalog = WhoScoredCatalog((), discovery_rows=rows)
    payload_sha256 = catalog_payload_sha256(catalog.to_rows())
    raw_inputs = [
        {
            "target_id": "whoscored:catalog:test:wsc2-bulk",
            "url": "https://www.whoscored.com/",
            "raw_uri": "s3://raw/wsc2-bulk.html.gz",
            "sha256": "d" * 64,
            "as_of_date": "2026-07-16",
        }
    ]
    _raw_inputs_json, raw_sha256 = _catalog_raw_identity(
        "wsc2-bulk", as_of=date(2026, 7, 16)
    )
    physical: dict[str, int] = {}
    writes: list[tuple[str, dict]] = []

    def execute_query(sql):
        if sql.startswith("SELECT competitions_count"):
            return []
        if sql.startswith("SELECT COUNT(*)"):
            table = sql.split(" FROM ", 1)[1].split(" ", 1)[0].rsplit(".", 1)[-1]
            return [(physical.get(table, 0),)]
        raise AssertionError(sql)

    trino = MagicMock()
    trino.execute_query.side_effect = execute_query

    def write_dataframe(frame, *, table, **kwargs):
        writes.append((table, kwargs))
        physical[table] = int(len(frame))

    writer = MagicMock()
    writer.write_dataframe.side_effect = write_dataframe
    repository = WhoScoredRepository(writer=writer, trino=trino)

    batch_id = repository.persist_discovered_catalog(
        catalog,
        discovery_batch_id="wsc2-bulk",
        raw_uri="s3://raw/catalog.html.gz",
        payload_sha256=payload_sha256,
        raw_inputs=raw_inputs,
        raw_provenance_sha256=raw_sha256,
        discovery_mode="full_history",
        as_of_date=date(2026, 7, 16),
        parent_catalog_batch_id=None,
        parent_catalog_payload_sha256=None,
        parent_catalog_raw_provenance_sha256=None,
    )

    assert batch_id == "wsc2-bulk"
    written = {table: kwargs for table, kwargs in writes}
    for table in ("whoscored_competitions", "whoscored_seasons", "whoscored_stages"):
        # One PyIceberg Parquet append per table: ~135 chunked Trino VALUES
        # inserts throttled by the shared TrinoBudget time the discovery out.
        assert written[table]["bulk_arrow"] is True
    assert "bulk_arrow" not in written[CATALOG_MANIFEST_TABLE]
    assert len(writes) == 4


@pytest.mark.unit
def test_match_candidates_reselect_isp_block_parse_failed_payloads():
    # #WS-81-6 / #2473: matches bricked by the Turkish BTK block page or a
    # Chrome New Tab page (stored as parse_failed under the current parser)
    # become candidates again without a PARSER_VERSION or
    # MATCH_AVAILABILITY_VERSION bump.
    from scrapers.whoscored.repository import (
        _BROWSER_INTERNAL_PAGE_PAYLOAD_SHA256S,
        _ISP_BLOCK_PAYLOAD_SHA256S,
        _RECOVERABLE_PARSE_FAILED_SHA256S,
    )

    trino = MagicMock()
    trino.execute_query.return_value = []
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    assert repository.list_match_candidates("WS-81-6", "2627") == []

    sql = trino.execute_query.call_args.args[0]
    assert "m.state = 'parse_failed'" in sql
    assert sql.count("m.payload_sha256 IN (") == 1
    expected_in = ", ".join(
        f"'{sha}'" for sha in sorted(_RECOVERABLE_PARSE_FAILED_SHA256S)
    )
    assert f"m.payload_sha256 IN ({expected_in})" in sql
    assert _ISP_BLOCK_PAYLOAD_SHA256S <= _RECOVERABLE_PARSE_FAILED_SHA256S
    assert _BROWSER_INTERNAL_PAGE_PAYLOAD_SHA256S <= _RECOVERABLE_PARSE_FAILED_SHA256S
    # The re-selection is part of the parse_failed branch, not a new verdict.
    assert "m.parser_version IS DISTINCT FROM" in sql
    assert "m.availability_version IS DISTINCT FROM" in sql
    assert "COALESCE(m.error, '') LIKE" in sql
    assert "%].id is not an exactly representable integer: %.1%" in sql


@pytest.mark.unit
def test_stored_maintenance_shells_are_recoverable_parse_failed_payloads():
    # #2177: the exact raw pages stored for 9 bricked WS-233-85=2025 games.
    # Each is the HTTP 200 maintenance shell the live transport now treats as
    # retryable, so its SHA must stay re-selectable (no parser bump).
    import gzip
    import hashlib
    from pathlib import Path

    from scrapers.whoscored.repository import (
        _MAINTENANCE_SHELL_PAYLOAD_SHA256S,
        _RECOVERABLE_PARSE_FAILED_SHA256S,
    )
    from scrapers.whoscored.transport import _is_whoscored_maintenance_page

    fixtures = sorted(
        (Path(__file__).parents[2] / "fixtures/whoscored/maintenance_shells").glob(
            "*.html.gz"
        )
    )
    shas = {path.name.removesuffix(".html.gz") for path in fixtures}
    assert shas == _MAINTENANCE_SHELL_PAYLOAD_SHA256S
    for path in fixtures:
        payload = gzip.decompress(path.read_bytes())
        assert hashlib.sha256(payload).hexdigest() == path.name.removesuffix(".html.gz")
        assert _is_whoscored_maintenance_page(payload) is True
    assert _MAINTENANCE_SHELL_PAYLOAD_SHA256S <= _RECOVERABLE_PARSE_FAILED_SHA256S


@pytest.mark.unit
def test_load_published_scope_incidents_reads_business_columns_of_the_published_batch():
    from scrapers.whoscored.repository import _SCOPE_STORAGE_COLUMNS

    storage_columns = (
        "_scope_batch_id",
        "_payload_sha256",
        "_parser_version",
        "_entity_type",
        "batch_schema_fingerprint",
        "_source",
        "_ingested_at",
        "_batch_id",
    )
    assert set(storage_columns) == set(_SCOPE_STORAGE_COLUMNS)
    business_columns = sorted(
        set(WHOSCORED_BUSINESS_COLUMN_CONTRACTS["whoscored_match_incidents"])
        - set(storage_columns)
    )
    row_values = {column: f"v-{column}" for column in business_columns}
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [
            (
                "c" * 64,
                json.dumps(["s3://raw/season", "s3://raw/month-1", "s3://raw/month-2"]),
            )
        ],
        [tuple(row_values[column] for column in business_columns)],
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    rows, raw_uris, payload_sha256 = repository.load_published_scope_incidents(
        league="WS-233-85",
        season="2026",
        batch_id="wss2-" + "b" * 64,
        game_ids=[2040138, 2040137, 2040138],
    )

    manifest_sql, rows_sql = (
        call.args[0] for call in trino.execute_query.call_args_list
    )
    assert manifest_sql.startswith(
        "SELECT payload_sha256, raw_uris_json FROM "
        "iceberg.bronze.whoscored_scope_ingest_manifest"
    )
    assert "league = 'WS-233-85' AND season = '2026'" in manifest_sql
    assert "batch_id = 'wss2-" + "b" * 64 + "'" in manifest_sql
    assert "state = 'success'" in manifest_sql
    assert rows_sql.startswith(f"SELECT {', '.join(business_columns)} ")
    assert "FROM iceberg.bronze.whoscored_match_incidents" in rows_sql
    assert "league = 'WS-233-85' AND season = '2026'" in rows_sql
    assert "_scope_batch_id = 'wss2-" + "b" * 64 + "'" in rows_sql
    assert "game_id IN (2040137, 2040138)" in rows_sql
    assert raw_uris == ["s3://raw/season", "s3://raw/month-1", "s3://raw/month-2"]
    assert payload_sha256 == "c" * 64
    assert len(rows) == 1
    assert set(rows[0]) == set(business_columns)
    assert rows[0]["entity_key"] == "v-entity_key"
    assert rows[0]["game_id"] == "v-game_id"
    for column in storage_columns:
        assert column not in rows[0]


@pytest.mark.unit
def test_load_published_scope_incidents_is_empty_without_batch_ids_or_manifest():
    repository = WhoScoredRepository(writer=MagicMock(), trino=MagicMock())

    assert repository.load_published_scope_incidents(
        league="WS-233-85", season="2026", batch_id="", game_ids=[2040137]
    ) == ([], [], "")
    assert repository.load_published_scope_incidents(
        league="WS-233-85",
        season="2026",
        batch_id="wss2-" + "b" * 64,
        game_ids=(),
    ) == ([], [], "")

    trino = MagicMock()
    trino.execute_query.return_value = []
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    assert repository.load_published_scope_incidents(
        league="WS-233-85",
        season="2026",
        batch_id="wss2-" + "b" * 64,
        game_ids=[2040137],
    ) == ([], [], "")
    assert trino.execute_query.call_count == 1


@pytest.mark.unit
def test_missing_schedule_ids_are_read_only_and_bound_to_scope():
    trino = MagicMock()
    trino.execute_query.return_value = [(1990155,), (1990104,), (1990155,)]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    assert repository.missing_schedule_game_ids("WS-252-9", "2627", [1990104]) == (1990155,)
    sql = trino.execute_query.call_args.args[0]
    assert sql.startswith("SELECT game_id")
    assert "whoscored_schedule_current" in sql
    assert "league = 'WS-252-9' AND season = '2627'" in sql
    writer.write_dataframe.assert_not_called()
    trino._execute.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize("observed_ids", [(1990104, 2999999), (1990104, 2999999, 3999999)])
def test_schedule_recheck_rejects_missing_ids_even_when_count_recovers(observed_ids):
    from scrapers.whoscored.repository import ScheduleCompletenessError

    trino = MagicMock()
    trino.execute_query.return_value = [(1990155,), (1990104,)]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    with pytest.raises(ScheduleCompletenessError) as caught:
        repository.commit_scope_bundle(
            league="WS-252-9", season="2627", entity_group="season",
            datasets={"whoscored_schedule": [{"game_id": i} for i in observed_ids]},
            distinct_keys={"whoscored_schedule": "game_id"}, payload_sha256="a" * 64,
            raw_uris=["s3://raw/fresh-month.json.gz"], require_schedule_game_ids=True,
        )
    assert caught.value.missing_game_ids == (1990155,)
    assert caught.value.new_count == len(observed_ids)
    assert caught.value.old_count == 2
    assert trino.execute_query.call_count == 1
    assert trino.execute_query.call_args.args[0].startswith("SELECT game_id")
    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_scope_bundle_allows_expired_match_bets_to_shrink():
    trino = MagicMock()
    trino.execute_query.side_effect = [
        [],
        [('{"whoscored_match_bets":9}',)],
        [],
    ]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    batch_id = repository.commit_scope_bundle(
        league="WS-235-196",
        season="2026",
        entity_group="season",
        datasets={"whoscored_match_bets": []},
        distinct_keys={"whoscored_match_bets": "offer_key"},
        payload_sha256="a" * 64,
        raw_uris=["s3://raw/schedule.json.gz"],
        source_empty={"whoscored_match_bets"},
    )

    assert batch_id.startswith("wss2-")
    writer.write_dataframe.assert_called_once()


@pytest.mark.unit
def test_scope_bundle_feed_states_are_canonical_and_idempotent():
    trino = MagicMock()
    trino.table_exists.return_value = True
    stored_counts = '{"whoscored_schedule":1}'
    stored_states = (
        '{"__feeds__":{"23752:player:summary":"empty",'
        '"23752:team:summary":"available"},'
        '"whoscored_schedule":"available"}'
    )
    trino.execute_query.side_effect = [
        [(stored_counts, stored_states)],
        [(1,)],
        [(stored_counts, stored_states)],
        [(1,)],
    ]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    kwargs = {
        "league": "INT-World Cup",
        "season": "2026",
        "entity_group": "season",
        "datasets": {
            "whoscored_schedule": [
                {
                    "league": "INT-World Cup",
                    "season": "2026",
                    "game_id": 1,
                }
            ]
        },
        "distinct_keys": {"whoscored_schedule": "game_id"},
        "payload_sha256": "a" * 64,
        "raw_uris": ["s3://raw/schedule.json.gz"],
    }

    first = repository.commit_scope_bundle(
        **kwargs,
        feed_states={
            "23752:team:summary": "available",
            "23752:player:summary": "empty",
        },
    )
    second = repository.commit_scope_bundle(
        **kwargs,
        feed_states={
            "23752:player:summary": "empty",
            "23752:team:summary": "available",
        },
    )

    assert first == second
    assert first.startswith("wss2-")
    assert (
        trino.execute_query.call_args_list[0].args[0]
        == (trino.execute_query.call_args_list[2].args[0])
    )
    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_scope_bundle_feed_status_changes_batch_identity():
    trino = MagicMock()
    trino.table_exists.return_value = True
    counts = '{"whoscored_schedule":1}'
    trino.execute_query.side_effect = [
        [
            (
                counts,
                '{"__feeds__":{"23752:team:summary":"available"},'
                '"whoscored_schedule":"available"}',
            )
        ],
        [(1,)],
        [
            (
                counts,
                '{"__feeds__":{"23752:team:summary":"empty"},'
                '"whoscored_schedule":"available"}',
            )
        ],
        [(1,)],
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    kwargs = {
        "league": "INT-World Cup",
        "season": "2026",
        "entity_group": "season",
        "datasets": {"whoscored_schedule": [{"game_id": 1}]},
        "distinct_keys": {"whoscored_schedule": "game_id"},
        "payload_sha256": "a" * 64,
        "raw_uris": ["s3://raw/schedule.json.gz"],
    }

    available = repository.commit_scope_bundle(
        **kwargs,
        feed_states={"23752:team:summary": "available"},
    )
    empty = repository.commit_scope_bundle(
        **kwargs,
        feed_states={"23752:team:summary": "empty"},
    )

    assert available != empty


@pytest.mark.unit
def test_scope_bundle_fails_closed_when_stored_feed_states_disagree():
    trino = MagicMock()
    trino.execute_query.return_value = [
        (
            '{"whoscored_schedule":1}',
            '{"__feeds__":{"23752:team:summary":"empty"},'
            '"whoscored_schedule":"available"}',
        )
    ]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)

    with pytest.raises(BatchConflict, match="states: manifest="):
        repository.commit_scope_bundle(
            league="INT-World Cup",
            season="2026",
            entity_group="season",
            datasets={"whoscored_schedule": [{"game_id": 1}]},
            distinct_keys={"whoscored_schedule": "game_id"},
            payload_sha256="a" * 64,
            raw_uris=["s3://raw/schedule.json.gz"],
            feed_states={"23752:team:summary": "available"},
        )

    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_scope_row_spool_large_payload_is_reiterable_and_memory_bounded(tmp_path):
    spool = WhoScoredScopeRowSpool(
        table="whoscored_team_stage_stats",
        league="INT-World Cup",
        season="2026",
        directory=str(tmp_path),
    )
    row_count = 10_000
    payload_size = 4_096

    def rows():
        for index in range(row_count):
            yield {
                "league": "INT-World Cup",
                "season": "2026",
                "stage_id": 23752,
                "row_index": index,
                "source_raw_json": ("x" * (payload_size - 8)) + f"{index:08d}",
            }

    tracemalloc.start()
    try:
        spool.begin_stage()
        spool.append_entity_rows(rows())
        spool.commit_stage()
        _current, peak = tracemalloc.get_traced_memory()
        first = sum(1 for _ in spool)
        second = sum(1 for _ in spool)

        assert len(spool) == first == second == row_count
        assert spool.on_disk_bytes >= row_count * payload_size
        # The logical payload exceeds 39 MiB. The Python heap stays bounded by
        # the 256-row SQLite/iterator batches instead of tracking cardinality.
        assert peak < 12 * 1024 * 1024
        assert spool.content_fingerprint() == spool.content_fingerprint()
    finally:
        tracemalloc.stop()
        spool.close()


@pytest.mark.unit
def test_scope_row_spool_rolls_back_a_partial_stage_atomically(tmp_path):
    spool = WhoScoredScopeRowSpool(
        table="whoscored_team_stage_stats",
        league="INT-World Cup",
        season="2026",
        directory=str(tmp_path),
    )
    try:
        spool.begin_stage()
        spool.append_entity_rows(
            [
                {
                    "league": "INT-World Cup",
                    "season": "2026",
                    "stage_id": 23752,
                    "row_index": 1,
                }
            ]
        )
        spool.commit_stage()
        committed_fingerprint = spool.content_fingerprint()

        spool.begin_stage()
        spool.append_entity_rows(
            [
                {
                    "league": "INT-World Cup",
                    "season": "2026",
                    "stage_id": 23753,
                    "row_index": 2,
                    "partial_only_column": "must disappear",
                }
            ]
        )
        spool.rollback_stage()

        assert len(spool) == 1
        assert [row["stage_id"] for row in spool] == [23752]
        assert "partial_only_column" not in spool.columns
        assert spool.content_fingerprint() == committed_fingerprint
    finally:
        spool.close()


@pytest.mark.unit
def test_scope_row_spool_preserves_sqlite_full_error_after_auto_rollback(tmp_path):
    spool = WhoScoredScopeRowSpool(
        table="whoscored_team_stage_stats",
        league="INT-World Cup",
        season="2026",
        directory=str(tmp_path),
    )
    try:
        page_size = int(spool._connection.execute("PRAGMA page_size").fetchone()[0])
        configured_max = int(
            spool._connection.execute("PRAGMA max_page_count").fetchone()[0]
        )
        assert page_size * configured_max == 2 * 1024**3
        page_count = int(spool._connection.execute("PRAGMA page_count").fetchone()[0])
        spool._connection.execute(f"PRAGMA max_page_count={page_count}")
        spool.begin_stage()

        with pytest.raises(sqlite3.OperationalError, match="database or disk is full"):
            try:
                spool.append_entity_rows(
                    [
                        {
                            "league": "INT-World Cup",
                            "season": "2026",
                            "stage_id": 23752,
                            "large_value": "x" * (1024 * 1024),
                        }
                    ]
                )
            except sqlite3.OperationalError:
                assert spool._connection.in_transaction is False
                spool.rollback_stage()
                raise

        assert len(spool) == 0
        assert spool.columns == frozenset()
        assert spool._stage_snapshot is None
    finally:
        spool.close()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("table", "expected_max_bytes"),
    [
        ("whoscored_team_stage_stats", 2 * 1024**3),
        ("whoscored_player_stage_stats", 4 * 1024**3),
        ("whoscored_referee_stage_stats", 1024**3),
        ("whoscored_schedule", 1024**3),
    ],
)
def test_scope_row_spool_applies_bounded_table_ceiling(
    tmp_path, table, expected_max_bytes
):
    spool = WhoScoredScopeRowSpool(
        table=table,
        league="INT-World Cup",
        season="2026",
        directory=str(tmp_path),
    )
    try:
        page_size = int(spool._connection.execute("PRAGMA page_size").fetchone()[0])
        configured_max = int(
            spool._connection.execute("PRAGMA max_page_count").fetchone()[0]
        )
        assert page_size * configured_max == expected_max_bytes
    finally:
        spool.close()


@pytest.mark.unit
def test_scope_bundle_writes_reiterable_rows_in_bounded_chunks(monkeypatch):
    monkeypatch.setenv("WHOSCORED_SCOPE_WRITE_CHUNK_ROWS", "2")
    trino = MagicMock()
    trino.execute_query.side_effect = [[], []]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    repository._scope_batch_count = MagicMock(side_effect=[0, 5])
    rows = [
        {
            "league": "INT-World Cup",
            "season": "2026",
            "game_id": game_id,
        }
        for game_id in range(1, 6)
    ]

    repository.commit_scope_bundle(
        league="INT-World Cup",
        season="2026",
        entity_group="season",
        datasets={"whoscored_schedule": rows},
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="a" * 64,
        raw_uris=["s3://raw/schedule.json.gz"],
    )

    calls = writer.write_dataframe.call_args_list
    payload_calls = [
        call for call in calls if call.kwargs["table"] == "whoscored_schedule"
    ]
    assert [len(call.args[0]) for call in payload_calls] == [2, 2, 1]
    assert [
        int(value)
        for call in payload_calls
        for value in call.args[0]["game_id"].tolist()
    ] == [1, 2, 3, 4, 5]
    assert calls[-1].kwargs["table"] == "whoscored_scope_ingest_manifest"


@pytest.mark.unit
def test_scope_bundle_recovers_only_its_unpublished_partial_batch(monkeypatch):
    monkeypatch.setenv("WHOSCORED_SCOPE_WRITE_CHUNK_ROWS", "2")
    trino = MagicMock()
    trino.execute_query.side_effect = [[], []]
    writer = MagicMock()
    repository = WhoScoredRepository(writer=writer, trino=trino)
    repository._scope_batch_count = MagicMock(side_effect=[1, 0, 3])

    repository.commit_scope_bundle(
        league="INT-World Cup",
        season="2026",
        entity_group="season",
        datasets={
            "whoscored_schedule": [
                {"game_id": 1},
                {"game_id": 2},
                {"game_id": 3},
            ]
        },
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="b" * 64,
        raw_uris=["s3://raw/schedule.json.gz"],
    )

    delete_sql = trino._execute.call_args_list[0].args[0]
    assert "DELETE FROM iceberg.bronze.whoscored_schedule" in delete_sql
    assert "_scope_batch_id = 'wss2-" in delete_sql
    assert len(writer.write_dataframe.call_args_list) == 3


def test_scope_spool_retains_published_identity_after_business_normalization(tmp_path):
    with WhoScoredScopeRowSpool(
        table="whoscored_player_stage_stats", league="L", season="S",
        directory=str(tmp_path),
    ) as spool:
        source = {"league": "L", "season": "S", "stage_id": 1,
                  "source_category": "xg-stats", "numeric_value": 1.5}
        spool.append_entity_rows([source])
        original = list(spool)[0]
        normalized = {**original, "player": None, "text_value": None}
        assert (
            spool._entity_key(
                {key: value for key, value in normalized.items() if key != "entity_key"}
            )
            != original["entity_key"]
        )
        original_fingerprint = spool.content_fingerprint()

        with WhoScoredScopeRowSpool(
            table=spool.table,
            league="L",
            season="S",
            directory=str(tmp_path),
        ) as retained:
            retained.append_published_rows(iter([normalized]))
            assert list(retained) == [normalized]
            assert retained.content_fingerprint() == original_fingerprint
            retained.append_published_rows([normalized])
            assert len(retained) == 1
            with pytest.raises(ValueError, match="source row already has entity_key"):
                retained.append_entity_rows([normalized])


@pytest.mark.parametrize("key", [None, "", "a" * 63, "a" * 65, "A" * 64, "g" * 64, 123])
def test_scope_spool_rejects_missing_or_invalid_published_key(tmp_path, key):
    with WhoScoredScopeRowSpool(
        table="whoscored_player_stage_stats",
        league="L",
        season="S",
        directory=str(tmp_path),
    ) as spool:
        row = {"league": "L", "season": "S", "stage_id": 1}
        if key is not None:
            row["entity_key"] = key
        with pytest.raises(ValueError, match="64-lowerhex entity_key"):
            spool.append_published_rows([row])
        assert len(spool) == 0
        assert not spool.columns


@pytest.mark.parametrize("column", ["league", "season"])
def test_scope_spool_rejects_published_rows_from_another_scope(tmp_path, column):
    with WhoScoredScopeRowSpool(
        table="whoscored_player_stage_stats",
        league="L",
        season="S",
        directory=str(tmp_path),
    ) as spool:
        row = {"league": "L", "season": "S", "entity_key": "a" * 64, column: "OTHER"}
        with pytest.raises(ValueError, match=f"{column}=.*outside"):
            spool.append_published_rows([row])
        assert len(spool) == 0


def test_scope_spool_published_rows_flush_in_bounded_batches(tmp_path, monkeypatch):
    import scrapers.whoscored.repository as repository_module

    monkeypatch.setattr(repository_module, "_SPOOL_INSERT_BATCH_ROWS", 2)
    with WhoScoredScopeRowSpool(
        table="whoscored_player_stage_stats",
        league="L",
        season="S",
        directory=str(tmp_path),
    ) as spool:
        observations = []

        def rows():
            for index in range(7):
                observations.append(len(spool))
                yield {
                    "entity_key": f"{index:064x}",
                    "league": "L",
                    "season": "S",
                    "numeric_value": float(index),
                }

        spool.append_published_rows(rows())
        assert observations == [0, 0, 2, 2, 4, 4, 6]
        assert len(spool) == 7
        assert [row["entity_key"] for row in spool] == [
            f"{index:064x}" for index in range(7)
        ]


class _StageFeedStorage:
    """Physical rows and manifests with current-view publication semantics."""

    def __init__(self):
        self.tables = {}
        self.manifests = []
        self.queries = []
        self.deletes = []
        self.fail_manifest = False
        self.lock_events = []

    def table_exists(self, schema, table):
        return table in self.tables

    def get_table_columns(self, schema, table):
        return list(
            dict.fromkeys(column for row in self.tables[table] for column in row)
        )

    @staticmethod
    def _literal(sql, column):
        found = re.search(rf"\b{column} = '([^']*)'", sql)
        return found.group(1) if found else None

    def _published(self, sql, table=None):
        league = self._literal(sql, "league")
        season = self._literal(sql, "season")
        batch = self._literal(sql, "batch_id")
        manifests = [
            row
            for row in self.manifests
            if row["league"] == league
            and row["season"] == season
            and row["state"] == "success"
            and (batch is None or row["batch_id"] == batch)
        ]
        tables = re.findall(r"\$\.(whoscored_\w+)'", sql)
        if table:
            tables = [table]
        if tables:
            manifests = [
                row
                for row in manifests
                if any(t in json.loads(row["entity_counts_json"]) for t in tables)
            ]
        return manifests

    def _current(self, sql, table):
        manifests = self._published(sql, table)
        batch = manifests[-1]["batch_id"] if manifests else None
        return [
            row
            for row in self.tables.get(table, [])
            if row["league"] == self._literal(sql, "league")
            and row["season"] == self._literal(sql, "season")
            and row.get("_scope_batch_id") == batch
        ]

    def execute_query(self, sql):
        self.queries.append(sql)
        if "whoscored_scope_ingest_manifest" in sql:
            manifests = self._published(sql)
            if not manifests:
                return []
            latest = manifests[-1]
            if sql.startswith("SELECT entity_counts_json, dataset_states_json"):
                return [(latest["entity_counts_json"], latest["dataset_states_json"])]
            if sql.startswith("SELECT entity_counts_json"):
                return [(latest["entity_counts_json"],)]
            if sql.startswith("SELECT batch_id, raw_uris_json"):
                return [
                    tuple(
                        latest[key]
                        for key in (
                            "batch_id",
                            "raw_uris_json",
                            "payload_sha256",
                            "parser_version",
                            "dataset_states_json",
                        )
                    )
                ]
            if sql.startswith("SELECT batch_id"):
                return [(latest["batch_id"],)]
        table = re.search(r"FROM iceberg\.bronze\.(whoscored_\w+)", sql).group(1)
        current = table.endswith("_current")
        table = table.removesuffix("_current")
        rows = (
            self._current(sql, table)
            if current
            else [
                row
                for row in self.tables.get(table, [])
                if row["league"] == self._literal(sql, "league")
                and row["season"] == self._literal(sql, "season")
                and row.get("_scope_batch_id") == self._literal(sql, "_scope_batch_id")
            ]
        )
        category = self._literal(sql, "source_category")
        if category:
            rows = [row for row in rows if row.get("source_category") == category]
        if sql.startswith("SELECT COUNT(*)"):
            return [(len(rows),)]
        if sql.startswith("SELECT stage_id, source_category, COUNT(*)"):
            counts = {}
            for row in rows:
                key = (row["stage_id"], row["source_category"])
                counts[key] = counts.get(key, 0) + 1
            return [
                (stage, category, count) for (stage, category), count in counts.items()
            ]
        stages = re.search(r"stage_id IN \(([^)]+)\)", sql)
        stage_ids = {int(value) for value in stages.group(1).split(",")}
        rows = [row for row in rows if row["stage_id"] in stage_ids]
        after = re.search(r"entity_key > '([^']+)'", sql)
        if after:
            rows = [row for row in rows if row["entity_key"] > after.group(1)]
        rows.sort(key=lambda row: row["entity_key"])
        limit = int(re.search(r"LIMIT (\d+)", sql).group(1))
        columns = re.findall(r'"([^"]+)"', sql.split(" FROM ")[0])
        return [tuple(row.get(column) for column in columns) for row in rows[:limit]]

    def _execute(self, sql):
        self.deletes.append(sql)
        table = re.search(r"DELETE FROM iceberg\.bronze\.(\w+)", sql).group(1)
        league, season = self._literal(sql, "league"), self._literal(sql, "season")
        if "_scope_batch_id IN (SELECT batch_id" in sql:
            assert "_scope_batch_id IS NOT NULL" in sql
            assert sql.count(f"league = '{league}'") == 3
            assert sql.count(f"season = '{season}'") == 3
            kept = re.search(r"_scope_batch_id <> '([^']+)'", sql).group(1)
            published = self._published(sql, table)
            assert published[-1]["batch_id"] == kept
            candidates = {row["batch_id"] for row in published} - {kept}
        else:
            candidates = {self._literal(sql, "_scope_batch_id")}
        self.tables[table] = [
            row
            for row in self.tables[table]
            if not (
                row["league"] == league
                and row["season"] == season
                and row.get("_scope_batch_id") in candidates
            )
        ]

    def write_dataframe(self, frame, *, table, **kwargs):
        if table == "whoscored_scope_ingest_manifest":
            if self.fail_manifest:
                raise RuntimeError("publication failed")
            self.manifests.extend(frame.to_dict("records"))
        else:
            self.tables.setdefault(table, []).extend(frame.to_dict("records"))

    def seed(
        self,
        *,
        batch="legacy",
        league="L",
        season="S",
        rows=None,
        entity_group="season",
        states=None,
        table="whoscored_player_stage_stats",
    ):
        records = rows or [_xg_row("old-xg", 1), _xg_row("old-family", 1, "summary")]
        self.tables.setdefault(table, []).extend(
            {**row, "league": league, "season": season, "_scope_batch_id": batch}
            for row in records
        )
        self.manifests.append(
            {
                "league": league,
                "season": season,
                "entity_group": entity_group,
                "batch_id": batch,
                "state": "success",
                "payload_sha256": "b" * 64,
                "parser_version": "whoscored-parser-v7",
                "raw_uris_json": '["s3://old"]',
                "entity_counts_json": json.dumps({table: len(records)}),
                "dataset_states_json": json.dumps(states or {table: "available"}),
            }
        )


def _xg_row(key, stage_id, category="xg-stats"):
    return {
        "entity_key": key,
        "stage_id": stage_id,
        "source_category": category,
        "league": "L",
        "season": "S",
        "numeric_value": 1.5,
    }


def _xg_scope_commit(repository, rows, **kwargs):
    return repository.commit_scope_bundle(
        league="L",
        season="S",
        entity_group="stages",
        datasets={"whoscored_player_stage_stats": rows},
        distinct_keys={"whoscored_player_stage_stats": "entity_key"},
        payload_sha256="a" * 64,
        raw_uris=["s3://new"],
        feed_policy="xg-only-v1",
        **kwargs,
    )


def test_xg_policy_replaces_legacy_families_and_cleans_only_displaced_scope():
    storage = _StageFeedStorage()
    storage.seed()
    storage.seed(batch="other", league="OTHER")
    storage.seed(batch="other-season", season="OTHER")
    table = "whoscored_player_stage_stats"
    storage.tables[table].extend(
        [
            {**_xg_row("unpublished", 1), "_scope_batch_id": "hidden"},
            {**_xg_row("null-legacy", 1), "_scope_batch_id": None},
        ]
    )
    repository = WhoScoredRepository(writer=storage, trino=storage)

    batch = _xg_scope_commit(repository, [_xg_row("new-xg", 1)])

    assert {row["entity_key"] for row in storage.tables[table]} == {
        "new-xg",
        "old-xg",
        "old-family",
        "unpublished",
        "null-legacy",
    }
    assert (
        len([row for row in storage.tables[table] if row["_scope_batch_id"] == batch])
        == 1
    )
    assert not any(row["_scope_batch_id"] == "legacy" for row in storage.tables[table])
    assert len(storage.deletes) == 1


@pytest.mark.unit
def test_published_stage_xg_counts_returns_only_requested_stages():
    storage = _StageFeedStorage()
    storage.seed(rows=[_xg_row("a", 1), _xg_row("b", 1), _xg_row("c", 2)])
    repository = WhoScoredRepository(writer=storage, trino=storage)

    counts = repository.published_stage_xg_counts("L", "S", stage_ids=[1, 3])

    # #1899: only requested stages are reported; the count matches what the
    # completeness guard would compare against for stage 1.
    assert counts == {(1, "xg-stats"): 2}


def test_xg_completeness_rejects_stage_shrink_hidden_by_another_stage_growth():
    storage = _StageFeedStorage()
    storage.seed(rows=[_xg_row("a", 1), _xg_row("b", 1), _xg_row("c", 2)])
    repository = WhoScoredRepository(writer=storage, trino=storage)

    with pytest.raises(ValueError, match="stage=1.*new=1, old=2"):
        _xg_scope_commit(
            repository,
            [
                _xg_row("new-a", 1),
                _xg_row("new-b", 2),
                _xg_row("new-c", 2),
            ],
        )

    assert len(storage.manifests) == 1
    assert not storage.deletes


def test_team_xg_policy_compares_feed_rows_and_ignores_old_nonxg_families():
    storage = _StageFeedStorage()
    table = "whoscored_team_stage_stats"
    storage.seed(
        table=table,
        rows=[
            _xg_row("old-xg", 1, "xg-teamstats"),
            _xg_row("old-family", 1, "summary"),
        ],
    )
    repository = WhoScoredRepository(writer=storage, trino=storage)
    row = _xg_row("new-xg", 1, "xg-teamstats")

    batch = repository.commit_scope_bundle(
        league="L",
        season="S",
        entity_group="stages",
        datasets={table: [row]},
        distinct_keys={table: "entity_key"},
        payload_sha256="a" * 64,
        raw_uris=["s3://new"],
        feed_policy="xg-only-v1",
    )

    assert batch.startswith("wss2-")
    assert not storage.deletes  # Cleanup is scoped only to the player table.
    assert [
        row["entity_key"]
        for row in repository.iter_stage_xg_rows(
            "L",
            "S",
            table=table,
            stage_ids=[1],
        )
    ] == ["new-xg"]


def test_xg_policy_rejects_removal_of_a_whole_published_stage():
    storage = _StageFeedStorage()
    storage.seed(rows=[_xg_row("a", 1), _xg_row("b", 2)])
    repository = WhoScoredRepository(writer=storage, trino=storage)
    with pytest.raises(ValueError, match="stage=2.*new=0, old=1"):
        _xg_scope_commit(repository, [_xg_row("new-a", 1), _xg_row("new-b", 1)])


def test_xg_cleanup_does_not_run_when_another_player_batch_is_latest():
    storage = _StageFeedStorage()
    storage.seed(batch="old")
    storage.seed(batch="latest")
    repository = WhoScoredRepository(writer=storage, trino=storage)
    repository._cleanup_superseded_player_stage_batches(
        league="L",
        season="S",
        batch_id="old",
        expected=2,
    )
    assert not storage.deletes


def test_xg_manifest_and_cleanup_hold_player_table_and_scope_locks(monkeypatch):
    from contextlib import contextmanager

    storage = _StageFeedStorage()
    storage.seed()
    repository = WhoScoredRepository(writer=storage, trino=storage)
    active = []

    @contextmanager
    def locks(identities):
        active.extend(identities)
        try:
            yield
        finally:
            for identity in identities:
                active.remove(identity)

    def verify_locks():
        assert "scope:L:S:stages" in active
        assert "scope-stage:L:S" in active
        assert "scope-table:whoscored_player_stage_stats" in active

    original_write = storage.write_dataframe
    original_delete = storage._execute

    def write(frame, *, table, **kwargs):
        if table == "whoscored_scope_ingest_manifest":
            verify_locks()
        return original_write(frame, table=table, **kwargs)

    def delete(sql):
        verify_locks()
        return original_delete(sql)

    monkeypatch.setattr(repository, "_commit_locks", locks)
    monkeypatch.setattr(storage, "write_dataframe", write)
    monkeypatch.setattr(storage, "_execute", delete)
    _xg_scope_commit(repository, [_xg_row("new", 1)])
    assert active == []


def test_xg_retry_recovers_cleanup_failure_after_successful_publication(monkeypatch):
    storage = _StageFeedStorage()
    storage.seed()
    repository = WhoScoredRepository(writer=storage, trino=storage)
    delete = storage._execute
    monkeypatch.setattr(
        storage, "_execute", MagicMock(side_effect=RuntimeError("delete interrupted"))
    )

    with pytest.raises(RuntimeError, match="delete interrupted"):
        _xg_scope_commit(repository, [_xg_row("new", 1)])
    assert len(storage.manifests) == 2
    batch = storage.manifests[-1]["batch_id"]
    monkeypatch.setattr(storage, "_execute", delete)
    assert _xg_scope_commit(repository, [_xg_row("new", 1)]) == batch
    assert len(storage.manifests) == 2
    assert len(storage.tables["whoscored_player_stage_stats"]) == 1


def test_public_stage_cleanup_recovers_committed_failure_with_locks_and_scope_isolation(
    monkeypatch,
):
    from contextlib import contextmanager

    storage = _StageFeedStorage()
    storage.seed()
    storage.seed(batch="other", league="OTHER")
    repository = WhoScoredRepository(writer=storage, trino=storage)
    delete = storage._execute
    monkeypatch.setattr(
        storage, "_execute", MagicMock(side_effect=RuntimeError("cleanup failed"))
    )
    with pytest.raises(RuntimeError, match="cleanup failed"):
        _xg_scope_commit(
            repository,
            [_xg_row("new", 1)],
            feed_checks={
                "1": {"checked_at": "2026-10-09T12:00:00Z", "final": True},
            },
        )
    batch = storage.manifests[-1]["batch_id"]
    manifest_count = len(storage.manifests)
    active = []

    @contextmanager
    def locks(identities):
        active.extend(identities)
        try:
            yield
        finally:
            for identity in identities:
                active.remove(identity)

    def locked_delete(sql):
        assert "scope:L:S:stages" in active
        assert "scope-stage:L:S" in active
        assert "scope-table:whoscored_player_stage_stats" in active
        delete(sql)

    monkeypatch.setattr(repository, "_commit_locks", locks)
    monkeypatch.setattr(storage, "_execute", locked_delete)
    repository.cleanup_stage_feed_snapshot("L", "S", batch_id=batch)
    repository.cleanup_stage_feed_snapshot("L", "S", batch_id=batch)

    assert active == []
    assert len(storage.manifests) == manifest_count
    assert {
        row["_scope_batch_id"] for row in storage.tables["whoscored_player_stage_stats"]
    } == {batch, "other"}


@pytest.mark.parametrize(
    "batch,league,error",
    [
        ("missing", "L", "is not published"),
        ("legacy", "L", "does not use xg-only-v1"),
        ("legacy", "OTHER", "is not published"),
    ],
)
def test_public_stage_cleanup_refuses_unknown_legacy_or_cross_scope_manifest(
    batch, league, error
):
    storage = _StageFeedStorage()
    storage.seed()
    repository = WhoScoredRepository(writer=storage, trino=storage)
    with pytest.raises(BatchConflict, match=error):
        repository.cleanup_stage_feed_snapshot(league, "S", batch_id=batch)
    assert not storage.deletes


@pytest.mark.parametrize("count", [None, -1, True, "1"])
def test_public_stage_cleanup_refuses_invalid_player_manifest_count(count):
    storage = _StageFeedStorage()
    storage.seed(states={"__feed_policy__": "xg-only-v1"})
    storage.manifests[-1]["entity_counts_json"] = json.dumps(
        {
            "whoscored_player_stage_stats": count,
        }
    )
    repository = WhoScoredRepository(writer=storage, trino=storage)
    with pytest.raises(BatchConflict, match="valid published player count"):
        repository.cleanup_stage_feed_snapshot("L", "S", batch_id="legacy")
    assert not storage.deletes


def test_public_stage_cleanup_skips_obsolete_xg_snapshot():
    storage = _StageFeedStorage()
    storage.seed(batch="old", states={"__feed_policy__": "xg-only-v1"})
    storage.seed(batch="latest", states={"__feed_policy__": "xg-only-v1"})
    repository = WhoScoredRepository(writer=storage, trino=storage)
    repository.cleanup_stage_feed_snapshot("L", "S", batch_id="old")
    assert not storage.deletes


def test_xg_cleanup_verifies_retained_physical_count_after_delete(monkeypatch):
    storage = _StageFeedStorage()
    storage.seed()
    repository = WhoScoredRepository(writer=storage, trino=storage)

    def corrupt_delete(sql):
        storage.tables["whoscored_player_stage_stats"].clear()

    monkeypatch.setattr(storage, "_execute", corrupt_delete)
    with pytest.raises(BatchConflict, match="cleanup kept=0, expected=1"):
        _xg_scope_commit(repository, [_xg_row("new", 1)])


def test_scope_identity_is_unchanged_without_explicit_policy_and_checks():
    storage = _StageFeedStorage()
    repository = WhoScoredRepository(writer=storage, trino=storage)
    kwargs = dict(
        league="L",
        season="S",
        entity_group="season",
        datasets={"whoscored_schedule": [{"game_id": 1}]},
        distinct_keys={"whoscored_schedule": "game_id"},
        payload_sha256="a" * 64,
        raw_uris=["s3://new"],
    )
    import hashlib

    legacy_identity = json.dumps(
        {
            "league": "L",
            "season": "S",
            "entity_group": "season",
            "payload_sha256": "a" * 64,
            "parser_version": PARSER_VERSION,
            "feed_states": {},
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )

    batch = repository.commit_scope_bundle(**kwargs)
    assert batch == "wss2-" + hashlib.sha256(legacy_identity.encode()).hexdigest()
    explicit = repository.commit_scope_bundle(**kwargs, feed_checks={})
    assert explicit != batch


def test_xg_publication_failure_never_cleans_published_rows():
    storage = _StageFeedStorage()
    storage.seed()
    storage.fail_manifest = True
    repository = WhoScoredRepository(writer=storage, trino=storage)

    with pytest.raises(RuntimeError, match="publication failed"):
        _xg_scope_commit(repository, [_xg_row("new-xg", 1)])

    assert not storage.deletes
    assert repository.latest_stage_feed_snapshot("L", "S")["batch_id"] == "legacy"
    assert any(
        row["_scope_batch_id"] == "legacy"
        for row in storage.tables["whoscored_player_stage_stats"]
    )


def test_xg_metadata_idempotency_and_retry_cleanup():
    storage = _StageFeedStorage()
    storage.seed()
    repository = WhoScoredRepository(writer=storage, trino=storage)
    checks = {"1": {"checked_at": "2026-10-09T12:00:00Z", "final": False}}
    states = {"1:player:xg-stats:summary": "available"}
    rows = [_xg_row("new-xg", 1)]

    batch = _xg_scope_commit(repository, rows, feed_checks=checks, feed_states=states)
    # A manifest was published but cleanup crashed: retry must recover safely.
    storage.tables["whoscored_player_stage_stats"].append(
        {
            **_xg_row("old-remainder", 1),
            "_scope_batch_id": "legacy",
        }
    )
    repeated = _xg_scope_commit(
        repository, rows, feed_checks=checks, feed_states=states
    )
    snapshot = repository.latest_stage_feed_snapshot("L", "S")

    assert repeated == batch
    assert len(storage.manifests) == 2
    assert snapshot == {
        "batch_id": batch,
        "raw_uris": ["s3://new"],
        "payload_sha256": "a" * 64,
        "parser_version": PARSER_VERSION,
        "feed_states": states,
        "feed_checks": checks,
        "feed_policy": "xg-only-v1",
    }
    assert not any(
        row["_scope_batch_id"] == "legacy"
        for row in storage.tables["whoscored_player_stage_stats"]
    )
    changed = _xg_scope_commit(
        repository,
        rows,
        feed_checks={
            "1": {"checked_at": "2026-10-09T12:00:00Z", "final": True},
        },
        feed_states=states,
    )
    assert changed != batch
    # Retrying the now-displaced batch cannot delete the newer physical rows.
    with pytest.raises(BatchConflict, match="physical=0"):
        _xg_scope_commit(repository, rows, feed_checks=checks, feed_states=states)
    assert (
        storage.tables["whoscored_player_stage_stats"][0]["_scope_batch_id"] == changed
    )


def test_latest_stage_snapshot_reads_legacy_season_and_ignores_nonstage_commit():
    storage = _StageFeedStorage()
    repository = WhoScoredRepository(writer=storage, trino=storage)
    assert repository.latest_stage_feed_snapshot("L", "S") is None
    storage.seed()
    storage.manifests.append(
        {
            **storage.manifests[-1],
            "batch_id": "new-season",
            "entity_counts_json": '{"whoscored_schedule":10}',
        }
    )
    snapshot = repository.latest_stage_feed_snapshot("L", "S")
    assert snapshot["batch_id"] == "legacy"
    assert snapshot["feed_checks"] == {}
    assert snapshot["feed_policy"] is None


def test_iter_stage_xg_rows_pages_current_business_rows_and_stage_chunks(monkeypatch):
    import scrapers.whoscored.repository as repository_module

    monkeypatch.setattr(repository_module, "_STAGE_XG_READ_PAGE_ROWS", 2)
    monkeypatch.setattr(repository_module, "_STAGE_XG_STAGE_CHUNK", 2)
    storage = _StageFeedStorage()
    storage.seed(
        rows=[
            _xg_row("a", 1),
            _xg_row("b", 1),
            _xg_row("c", 2),
            _xg_row("d", 3),
            _xg_row("family", 1, "summary"),
        ]
    )
    table = "whoscored_player_stage_stats"
    storage.tables[table][0].update(
        {"_ingested_at": datetime.now(), "batch_schema_fingerprint": "f"}
    )
    storage.tables[table].append({**_xg_row("hidden", 1), "_scope_batch_id": "hidden"})
    repository = WhoScoredRepository(writer=storage, trino=storage)

    iterator = iter(
        repository.iter_stage_xg_rows("L", "S", table=table, stage_ids=[1, 2, 3])
    )
    assert not storage.queries
    first = next(iterator)
    assert first["entity_key"] == "a"
    assert "_scope_batch_id" not in first and "_ingested_at" not in first
    assert "batch_schema_fingerprint" not in first
    rows = [first, *iterator]
    assert [row["entity_key"] for row in rows] == ["a", "b", "c", "d"]
    assert all("LIMIT 2" in sql for sql in storage.queries)
    assert any("entity_key > 'b'" in sql for sql in storage.queries)
    assert any("stage_id IN (3)" in sql for sql in storage.queries)
    with pytest.raises(ValueError, match="unsupported"):
        list(
            repository.iter_stage_xg_rows(
                "L", "S", table="whoscored_events", stage_ids=[1]
            )
        )


def test_iter_stage_xg_rows_pins_exact_published_batch_across_pages(monkeypatch):
    import scrapers.whoscored.repository as repository_module

    monkeypatch.setattr(repository_module, "_STAGE_XG_READ_PAGE_ROWS", 2)
    storage = _StageFeedStorage()
    storage.seed(batch="original", rows=[_xg_row(key, 1) for key in ("a", "b", "c")])
    storage.seed(batch="newer", rows=[_xg_row("newer-row", 1)])
    repository = WhoScoredRepository(writer=storage, trino=storage)
    table = "whoscored_player_stage_stats"

    pinned = list(repository.iter_stage_xg_rows(
        "L", "S", table=table, stage_ids=[1], batch_id="original",
    ))
    assert [row["entity_key"] for row in pinned] == ["a", "b", "c"]
    physical_queries = [sql for sql in storage.queries if 'SELECT "entity_key"' in sql]
    assert len(physical_queries) == 2
    assert all("_current" not in sql for sql in physical_queries)
    assert all("_scope_batch_id = 'original'" in sql for sql in physical_queries)
    assert [row["entity_key"] for row in repository.iter_stage_xg_rows(
        "L", "S", table=table, stage_ids=[1],
    )] == ["newer-row"]


@pytest.mark.parametrize("batch", ["hidden", "other-scope", "failed"])
def test_iter_stage_xg_rows_rejects_unpublished_or_cross_scope_pin(batch):
    storage = _StageFeedStorage()
    storage.seed()
    storage.seed(batch="other-scope", league="OTHER")
    storage.seed(batch="failed")
    storage.manifests[-1]["state"] = "parse_failed"
    repository = WhoScoredRepository(writer=storage, trino=storage)
    with pytest.raises(BatchConflict, match="is not published for L/S"):
        list(
            repository.iter_stage_xg_rows(
                "L",
                "S",
                table="whoscored_player_stage_stats",
                stage_ids=[1],
                batch_id=batch,
            )
        )


@pytest.mark.parametrize("expected", ["legacy", ""])
def test_scope_bundle_rejects_changed_previous_stage_before_any_write(expected):
    storage = _StageFeedStorage()
    storage.seed()
    storage.seed(batch="newer", rows=[_xg_row("newer-row", 1)])
    writer = MagicMock(wraps=storage)
    repository = WhoScoredRepository(writer=writer, trino=storage)
    with pytest.raises(BatchConflict, match="stage snapshot changed"):
        _xg_scope_commit(
            repository,
            [_xg_row("incoming", 1)],
            expected_previous_stage_batch_id=expected,
        )
    writer.write_dataframe.assert_not_called()
    assert not storage.deletes


def test_stage_publishers_share_scope_lock_before_base_and_completeness_checks(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import contextmanager
    import threading

    monkeypatch.setenv("WHOSCORED_LOCK_DIR", str(tmp_path / "locks"))
    storage = _StageFeedStorage()
    storage.seed(rows=[_xg_row("original", 1)])
    legacy = WhoScoredRepository(writer=storage, trino=storage)
    stale_writer = MagicMock(wraps=storage)
    weekly = WhoScoredRepository(writer=stale_writer, trino=storage)
    manifest_pending = threading.Event()
    release_manifest = threading.Event()
    weekly_waiting = threading.Event()
    weekly_checked = threading.Event()
    original_write = storage.write_dataframe
    original_query = storage.execute_query
    weekly_locks = weekly._commit_locks
    legacy_locks = legacy._commit_locks
    active = threading.local()

    @contextmanager
    def checked_locks(identities, *, original, is_weekly):
        keys = tuple(identities)
        if is_weekly and "scope-stage:L:S" in keys:
            weekly_waiting.set()
        with original(keys):
            held = getattr(active, "keys", [])
            active.keys = held + list(keys)
            try:
                yield
            finally:
                active.keys = held

    def execute(sql):
        # Both the raw identity comparison and published completeness queries
        # must occur within the common lock for either entity_group.
        if (
            sql.startswith("SELECT batch_id, raw_uris_json")
            or sql.startswith("SELECT entity_counts_json FROM")
            or sql.startswith("SELECT stage_id, source_category, COUNT(*)")
        ):
            assert "scope-stage:L:S" in getattr(active, "keys", [])
        if threading.current_thread().name.startswith("weekly"):
            weekly_checked.set()
        return original_query(sql)

    def write(frame, *, table, **kwargs):
        if table == "whoscored_scope_ingest_manifest":
            assert "scope-stage:L:S" in getattr(active, "keys", [])
            manifest_pending.set()
            assert release_manifest.wait(10), "test did not release legacy publication"
        return original_write(frame, table=table, **kwargs)

    monkeypatch.setattr(
        legacy,
        "_commit_locks",
        lambda identities: checked_locks(
            identities,
            original=legacy_locks,
            is_weekly=False,
        ),
    )
    monkeypatch.setattr(
        weekly,
        "_commit_locks",
        lambda identities: checked_locks(
            identities,
            original=weekly_locks,
            is_weekly=True,
        ),
    )
    monkeypatch.setattr(storage, "execute_query", execute)
    monkeypatch.setattr(storage, "write_dataframe", write)

    def publish_legacy():
        return legacy.commit_scope_bundle(
            league="L",
            season="S",
            entity_group="season",
            datasets={
                "whoscored_player_stage_stats": [_xg_row("b1", 1), _xg_row("b2", 1)]
            },
            distinct_keys={"whoscored_player_stage_stats": "entity_key"},
            payload_sha256="b" * 64,
            raw_uris=["s3://legacy-new"],
        )

    with ThreadPoolExecutor(max_workers=1, thread_name_prefix="legacy") as legacy_pool:
        with ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="weekly"
        ) as weekly_pool:
            legacy_future = legacy_pool.submit(publish_legacy)
            try:
                assert manifest_pending.wait(10)
                weekly_future = weekly_pool.submit(
                    _xg_scope_commit,
                    weekly,
                    [_xg_row("stale", 1)],
                    expected_previous_stage_batch_id="legacy",
                )
                assert weekly_waiting.wait(10)
                assert not weekly_checked.is_set()
                assert not weekly_future.done()
            finally:
                release_manifest.set()
            legacy_batch = legacy_future.result(timeout=10)
            with pytest.raises(BatchConflict, match="stage snapshot changed"):
                weekly_future.result(timeout=10)

    stale_writer.write_dataframe.assert_not_called()
    assert weekly_checked.is_set()
    assert storage.manifests[-1]["batch_id"] == legacy_batch
    assert not storage.deletes


def test_scope_bundle_accepts_empty_previous_and_idempotency_ignores_newer_snapshot():
    storage = _StageFeedStorage()
    repository = WhoScoredRepository(writer=storage, trino=storage)
    rows = [_xg_row("incoming", 1)]
    batch = _xg_scope_commit(repository, rows, expected_previous_stage_batch_id="")
    storage.seed(batch="newer", rows=[_xg_row("newer-row", 1)])
    assert (
        _xg_scope_commit(
            repository,
            rows,
            expected_previous_stage_batch_id="",
        )
        == batch
    )
    assert len(storage.manifests) == 2
    assert any(
        row["_scope_batch_id"] == "newer"
        for row in storage.tables["whoscored_player_stage_stats"]
    )


@pytest.mark.parametrize(
    "check",
    [
        {"checked_at": "2026-10-09T12:00:00", "final": False},
        {"checked_at": "2026-10-09T12:00:00+03:00", "final": False},
        {"checked_at": "invalid", "final": False},
        {"checked_at": "2026-10-09T12:00:00Z", "final": "false"},
    ],
)
def test_xg_feed_checks_require_utc_timestamp_and_boolean(check):
    repository = WhoScoredRepository(writer=MagicMock(), trino=MagicMock())
    with pytest.raises(ValueError, match="feed check"):
        _xg_scope_commit(repository, [_xg_row("new", 1)], feed_checks={"1": check})


def _daily_candidate_sql(**kwargs):
    trino = MagicMock()
    trino.execute_query.return_value = []
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    repository.list_match_candidates("ENG-Premier League", "2627", **kwargs)
    return " ".join(trino.execute_query.call_args.args[0].split())


@pytest.mark.unit
def test_daily_match_candidates_have_no_kickoff_window_and_newest_first():
    sql = _daily_candidate_sql(limit=300)

    assert "s.date >= TIMESTAMP" not in sql
    assert "ORDER BY date DESC, game_id DESC LIMIT 300" in sql
    assert "s.status = 6 AND s.is_lineup_confirmed = TRUE" in sql
    # A successful final match of the current parser is never re-fetched.
    assert "INTERVAL '7' DAY" not in sql
    assert "INTERVAL '30' DAY AS TIMESTAMP ) AND COALESCE( m.fetched_at" not in sql


@pytest.mark.unit
def test_daily_match_candidates_gate_on_stage_availability():
    from scrapers.whoscored.repository import (
        DAILY_RETRYABLE_MAX_ATTEMPTS,
        NOT_AVAILABLE_REPROBE_HOURS,
        STAGE_REPROBE_DAYS,
    )

    sql = _daily_candidate_sql()

    assert NOT_AVAILABLE_REPROBE_HOURS == 72
    assert STAGE_REPROBE_DAYS == 30
    assert "WHEN COUNT_IF(m.state = 'success') > 0 THEN 'available'" in sql
    assert (
        "WHEN COUNT_IF( m.state = 'not_available' AND s.is_lineup_confirmed = TRUE"
        " ) >= CASE WHEN COUNT_IF( s.status = 6 AND s.is_lineup_confirmed = TRUE"
        " ) <= 1 THEN 1 ELSE 2 END THEN 'unavailable' ELSE 'unknown'"
    ) in sql
    # Unknown/unavailable stage: one probe, its latest played game, every 30 days.
    assert "PARTITION BY s.stage_id ORDER BY s.date DESC, s.game_id DESC" in sql
    assert (
        "WHERE (stage_availability = 'available' AND game_reprobe_due) OR ("
        " stage_availability <> 'available' AND stage_probe_rank = 1"
    ) in sql
    assert "INTERVAL '30' DAY AS TIMESTAMP" in sql
    # "Not available" in an available stage: exactly one re-probe after 72 h.
    assert "COALESCE(na.not_available_count, 0) <= 1" in sql
    assert "INTERVAL '72' HOUR" in sql
    assert f"COALESCE(m.attempt_no, 0) < {DAILY_RETRYABLE_MAX_ATTEMPTS}" in sql


@pytest.mark.unit
def test_explicit_match_ids_keep_the_ungated_candidate_policy():
    sql = _daily_candidate_sql(match_ids=[11, 12])

    assert "stage_availability" not in sql
    assert "is_lineup_confirmed" not in sql
    assert "'not_available'" not in sql
    assert "ORDER BY date, game_id" in sql


@pytest.fixture
def source_revision_1998901():
    """Parse the verified, unmodified source response through the real parser."""
    import gzip
    import hashlib
    from pathlib import Path
    from scrapers.whoscored.parsers import (
        extract_matchcentre_data,
        parse_matchcentre_data,
    )

    root = Path(__file__).parents[2] / "fixtures" / "whoscored"
    pins = json.loads((root / "match-1998901-revision.json").read_text())
    raw = gzip.decompress((root / "match-1998901-corrected.raw.gz").read_bytes())
    assert hashlib.sha256(raw).hexdigest() == pins["new"]["payload_sha256"]
    parsed = parse_matchcentre_data(
        extract_matchcentre_data(raw.decode()),
        scope=WhoScoredScope.parse("INT-World Cup=2026", season_format="single_year"),
        game_id=1998901,
        game=pins["game"],
    )
    commit = MatchCommit(
        game_id=1998901,
        league="INT-World Cup",
        season="2026",
        game=pins["game"],
        payload_sha256=pins["new"]["payload_sha256"],
        raw_uri=pins["new"]["raw_uri"],
        events=parsed.events.rows,
        lineups=parsed.lineups.rows,
        lineups_available=True,
        transport_mode="raw_cache",
        parser_version=pins["new"]["parser_version"],
        is_opta=True,
        schedule_status=6,
        datasets={
            n: d.rows
            for n, d in parsed.datasets.items()
            if n not in {"events", "lineups"}
        },
        dataset_statuses={n: d.status.value for n, d in parsed.datasets.items()},
    )
    assert commit.batch_id == pins["new"]["batch_id"]
    return pins, commit


def _source_revision_harness(monkeypatch, pins, commit):
    """Stateful append-only storage, including the old physical version."""
    from scrapers.whoscored.repository import MATCH_DATASET_TABLES

    writer, trino = MagicMock(), MagicMock()
    repo = WhoScoredRepository(writer=writer, trino=trino)
    old = pins["old"]
    prior = [
        [old[k] for k in ("batch_id", "payload_sha256", "raw_uri", "parser_version")]
        + [json.dumps(old["counts"])]
    ]
    physical = {
        table: {old["batch_id"]: count}
        for name, table in MATCH_DATASET_TABLES.items()
        for count in [old["counts"][name]]
    }
    manifests = []
    baseline = {tuple(pins["identity"]): dict(old["counts"])}
    monkeypatch.setattr(repo, "_current_dataset_counts", lambda _: baseline)
    trino.table_exists.return_value = True

    def query(sql):
        if (
            "SELECT batch_id, payload_sha256, raw_uri, parser_version, entity_counts_json"
            in sql
        ):
            assert "league = 'INT-World Cup'" in sql
            assert "season = '2026'" in sql
            assert "game_id = 1998901" in sql
            return prior
        if "GROUP BY batch_id, events_count, lineups_count, entity_counts_json" in sql:
            return [
                (
                    r["batch_id"],
                    r["events_count"],
                    r["lineups_count"],
                    r["entity_counts_json"],
                    1,
                )
                for r in manifests
            ]
        if "GROUP BY _game_batch_id" in sql:
            table = next(t for t in physical if f".{t} " in sql)
            return [(b, n) for b, n in physical[table].items() if b in sql]
        if "SELECT league, season, game_id, batch_id, state, fetched_at" in sql:
            return [
                (
                    r["league"],
                    r["season"],
                    r["game_id"],
                    r["batch_id"],
                    r["state"],
                    r["fetched_at"],
                )
                for r in manifests[-1:]
            ]
        raise AssertionError(f"Unexpected SQL: {sql}")

    def write(frame, *, table, **kwargs):
        if table == "whoscored_match_ingest_manifest":
            manifests.extend(frame.to_dict("records"))
            baseline[tuple(pins["identity"])] = json.loads(
                manifests[-1]["entity_counts_json"]
            )
        else:
            for batch, n in frame.groupby("_game_batch_id").size().items():
                physical[table][batch] = physical[table].get(batch, 0) + int(n)

    trino.execute_query.side_effect = query
    writer.write_dataframe.side_effect = write
    return repo, writer, trino, prior, physical, manifests, baseline


@pytest.mark.unit
def test_approved_1998901_source_revision_publishes_all_datasets(
    monkeypatch, source_revision_1998901
):
    from scrapers.whoscored.repository import MATCH_DATASET_TABLES

    pins, commit = source_revision_1998901
    repo, writer, trino, prior, physical, manifests, baseline = (
        _source_revision_harness(monkeypatch, pins, commit)
    )
    assert repo.commit_matches((commit,)) == (pins["new"]["batch_id"],)
    assert len(writer.write_dataframe.call_args_list) == 8
    for name, table in MATCH_DATASET_TABLES.items():
        assert physical[table] == {
            pins["old"]["batch_id"]: pins["old"]["counts"][name],
            pins["new"]["batch_id"]: pins["new"]["counts"][name],
        }
    assert len(manifests) == 1
    for key in ("batch_id", "payload_sha256", "raw_uri", "parser_version"):
        assert manifests[0][key] == pins["new"][key]
    assert manifests[0]["state"] == "success"
    assert json.loads(manifests[0]["entity_counts_json"]) == pins["new"]["counts"]
    writer.reset_mock()
    trino.reset_mock()
    assert repo.commit_matches((commit,)) == (commit.batch_id,)
    writer.write_dataframe.assert_not_called()
    assert len(manifests) == 1
    assert not any(
        "SELECT batch_id, payload_sha256" in c.args[0]
        for c in trino.execute_query.call_args_list
    )


@pytest.mark.unit
@pytest.mark.parametrize(
    "change",
    [
        "game_id",
        "league",
        "season",
        "game",
        "payload_sha256",
        "parser_version",
        "raw_uri",
        "not_completed",
        "old_batch",
        "old_raw",
        "old_parser",
        "old_uri",
        "old_counts",
        "baseline_counts",
        "empty_manifest",
        "duplicate_manifest",
        "invalid_json",
        "non_object_counts",
        "float_counts",
        "bool_counts",
        "missing_counts",
        "events",
        "lineups",
        "substitutions",
        "formations",
        "team_match_stats",
        "player_match_stats",
        "event_x",
        "stats_numeric",
        "nan_row",
    ],
)
def test_source_revision_1998901_rejects_unpinned_transition(
    monkeypatch,
    source_revision_1998901,
    change,
):
    pins, commit = source_revision_1998901
    repo, writer, trino, prior, physical, manifests, baseline = (
        _source_revision_harness(monkeypatch, pins, commit)
    )
    query_expected = change in {
        "old_batch",
        "old_raw",
        "old_parser",
        "old_uri",
        "old_counts",
        "empty_manifest",
        "duplicate_manifest",
        "invalid_json",
        "non_object_counts",
        "float_counts",
        "bool_counts",
        "missing_counts",
    }
    if change in {"game_id", "league", "season"}:
        commit = replace(
            commit,
            **{
                change: {"game_id": 1998902, "league": "OTHER", "season": "2025"}[
                    change
                ]
            },
        )
        baseline.clear()
        baseline[(commit.league, commit.season, commit.game_id)] = dict(
            pins["old"]["counts"]
        )
    elif change in {"payload_sha256", "parser_version", "raw_uri"}:
        commit = replace(commit, **{change: "different"})
    elif change == "game":
        # Writer overrides parser rows with this label after checking the digest.
        commit = replace(commit, game="Different game")
    elif change == "not_completed":
        commit = replace(commit, schedule_status=2)
    elif change in {"old_batch", "old_raw", "old_uri", "old_parser"}:
        prior[0][
            {"old_batch": 0, "old_raw": 1, "old_uri": 2, "old_parser": 3}[change]
        ] = "different"
    elif change == "empty_manifest":
        prior.clear()
    elif change == "duplicate_manifest":
        prior.append(list(prior[0]))
    elif change in {"old_counts", "float_counts", "bool_counts", "missing_counts"}:
        counts = dict(pins["old"]["counts"])
        if change == "missing_counts":
            del counts["matches"]
        else:
            counts["matches"] = {
                "old_counts": 2,
                "float_counts": 1.0,
                "bool_counts": True,
            }[change]
        prior[0][4] = json.dumps(counts)
    elif change == "invalid_json":
        prior[0][4] = "{"
    elif change == "non_object_counts":
        prior[0][4] = "[]"
    elif change == "baseline_counts":
        baseline[tuple(pins["identity"])]["events"] += 1
    elif change in {"events", "lineups"}:
        commit = replace(commit, **{change: getattr(commit, change)[1:]})
    elif change in {
        "substitutions",
        "formations",
        "team_match_stats",
        "player_match_stats",
    }:
        commit = replace(
            commit, datasets={**commit.datasets, change: commit.datasets[change][1:]}
        )
    elif change in {"event_x", "nan_row"}:
        events = list(commit.events)
        events[0] = {**events[0], "x": float("nan") if change == "nan_row" else 99.999}
        commit = replace(commit, events=events)
    elif change == "stats_numeric":
        rows = list(commit.datasets["team_match_stats"])
        rows[0] = {**rows[0], "numeric_value": 999999.0}
        commit = replace(commit, datasets={**commit.datasets, "team_match_stats": rows})
    else:
        raise AssertionError(change)
    with pytest.raises(BatchConflict, match="completeness regression"):
        repo.commit_matches((commit,))
    writer.write_dataframe.assert_not_called()
    assert trino.execute_query.call_count == int(query_expected)
    assert manifests == []


@pytest.mark.unit
def test_source_revision_1998901_prior_query_failure_propagates(
    monkeypatch, source_revision_1998901
):
    pins, commit = source_revision_1998901
    repo, writer, trino, *_ = _source_revision_harness(monkeypatch, pins, commit)
    trino.execute_query.side_effect = RuntimeError("Trino unavailable")
    with pytest.raises(RuntimeError, match="Trino unavailable"):
        repo.commit_matches((commit,))
    writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_source_revision_1998901_accepts_row_permutations(
    monkeypatch, source_revision_1998901
):
    pins, commit = source_revision_1998901
    commit = replace(
        commit,
        events=tuple(reversed(commit.events)),
        lineups=tuple(reversed(commit.lineups)),
        datasets={
            name: tuple(reversed(rows)) for name, rows in commit.datasets.items()
        },
    )
    repo, writer, trino, prior, physical, manifests, baseline = (
        _source_revision_harness(monkeypatch, pins, commit)
    )
    assert repo.commit_matches((commit,)) == (commit.batch_id,)
    assert json.loads(manifests[0]["entity_counts_json"]) == pins["new"]["counts"]


@pytest.mark.unit
@pytest.mark.parametrize("approved_first", [True, False])
def test_source_revision_1998901_does_not_authorize_mixed_batch(
    monkeypatch, source_revision_1998901, approved_first
):
    pins, approved = source_revision_1998901
    repo, writer, trino, prior, physical, manifests, baseline = (
        _source_revision_harness(monkeypatch, pins, approved)
    )
    other = replace(approved, game_id=1998902)
    baseline[(other.league, other.season, other.game_id)] = dict(pins["old"]["counts"])
    commits = (approved, other) if approved_first else (other, approved)
    with pytest.raises(
        BatchConflict, match="game 1998902/events completeness regression"
    ):
        repo.commit_matches(commits)
    writer.write_dataframe.assert_not_called()
    assert manifests == []
    assert all(
        set(batches) == {pins["old"]["batch_id"]} for batches in physical.values()
    )


def test_schedule_checked_stages_are_canonical_and_part_of_batch_identity():
    trino = MagicMock()
    trino.table_exists.return_value = True
    counts = '{"whoscored_schedule":1}'
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    kwargs = dict(league="L", season="S", entity_group="season",
                  datasets={"whoscored_schedule": [{"league": "L", "season": "S", "game_id": 1}]},
                  distinct_keys={"whoscored_schedule": "game_id"},
                  payload_sha256="a" * 64, raw_uris=["s3://raw/schedule"])
    batches = []
    for ids in ([2, 1, 1], [1, 2], [1, 2, 3]):
        states = json.dumps({"whoscored_schedule": "available", "__checked_stage_ids__": sorted(set(ids))})
        trino.execute_query.side_effect = [[(counts, states)], [(1,)]]
        batches.append(repository.commit_scope_bundle(**kwargs, checked_stage_ids=ids))
        trino.execute_query.side_effect = None
        trino.execute_query.return_value = [(states,)]
        assert repository.latest_schedule_stage_ids("L", "S") == tuple(sorted(set(ids)))
        sql = trino.execute_query.call_args.args[0]
        assert "state = 'success'" in sql and "completed_at DESC" in sql
    assert batches[0] == batches[1] != batches[2]
    repository.writer.write_dataframe.assert_not_called()


@pytest.mark.unit
def test_cleanup_legacy_scope_matches_skips_when_no_physical_legacy_rows():
    trino = MagicMock()
    trino.table_exists.return_value = True
    trino.execute_query.return_value = []
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    assert repository.cleanup_legacy_scope_matches("ENG-Premier League", "2526") == {}
    assert trino.execute_query.call_count == 1
    trino._execute.assert_not_called()


@pytest.mark.unit
def test_cleanup_legacy_scope_matches_deletes_only_v2_backed_rows_under_scope_locks(
    monkeypatch, tmp_path
):
    from contextlib import contextmanager

    from scrapers.whoscored.trino_budget import TrinoBudget

    monkeypatch.setenv("WHOSCORED_LOCK_DIR", str(tmp_path / "locks"))
    now = [1000.0]
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        now[0] += seconds

    trino = MagicMock()
    trino.budget = TrinoBudget(
        tmp_path / "locks" / "trino",
        clock=lambda: now[0],
        sleep=fake_sleep,
    )
    trino.table_exists.return_value = True
    trino.execute_query.side_effect = [
        # Step 1: physical legacy preflight
        [
            ("whoscored_events", 3200),
            ("whoscored_lineups", 88),
            ("whoscored_missing_players", 12),
        ],
        # Step 2: before audit (legacy_total, replaceable, v2_rows)
        # Note: missing_players has 12 legacy rows for an unreplaced game (replaceable=0)
        [
            ("whoscored_events", 3200, 3000, 4500),
            ("whoscored_lineups", 88, 44, 60),
            ("whoscored_missing_players", 12, 0, 10),
        ],
        # Step 3: post-delete audit on deleted tables only
        [
            ("whoscored_events", 200, 0, 4500),
            ("whoscored_lineups", 44, 0, 60),
        ],
    ]
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)
    locked_identities: list[tuple[str, ...]] = []
    real_locks = repository._commit_locks

    @contextmanager
    def record_locks(identities):
        items = tuple(sorted({str(v) for v in identities if str(v)}))
        locked_identities.append(items)
        with real_locks(items):
            yield

    repository._commit_locks = record_locks

    summary = repository.cleanup_legacy_scope_matches(
        league="ENG-Premier League",
        season="2526",
        optimize=True,
        retention_threshold="7d",
    )

    assert summary == {
        "whoscored_events": {
            "legacy_before": 3200,
            "replaceable": 3000,
            "deleted": 3000,
            "legacy_after": 200,
            "v2_rows": 4500,
        },
        "whoscored_lineups": {
            "legacy_before": 88,
            "replaceable": 44,
            "deleted": 44,
            "legacy_after": 44,
            "v2_rows": 60,
        },
    }
    assert (
        "scope:ENG-Premier League:2526:legacy",
        "scope:ENG-Premier League:2526:matches",
        "scope:ENG-Premier League:2526:previews",
    ) in locked_identities

    query_sqls = [call.args[0] for call in trino.execute_query.call_args_list]
    assert "_preview_batch_id IS NULL" in query_sqls[0]
    assert "whoscored_preview_ingest_latest_success" in query_sqls[1]
    assert "wsp2-%" in query_sqls[1]

    executed_sql = [call.args[0] for call in trino._execute.call_args_list]
    delete_sqls = [sql for sql in executed_sql if sql.startswith("DELETE FROM")]
    assert len(delete_sqls) == 2
    assert all("_game_batch_id IS NULL" in sql for sql in delete_sqls)
    assert all("whoscored_match_ingest_latest_success" in sql for sql in delete_sqls)
    assert all("whoscored_missing_players" not in sql for sql in delete_sqls)
    assert not any("CREATE OR REPLACE VIEW" in sql for sql in executed_sql)
    assert sum("EXECUTE optimize" in sql for sql in executed_sql) == 2
    assert sum("EXECUTE expire_snapshots(retention_threshold => '7d')" in sql for sql in executed_sql) == 2
    # Each table gets paced between optimize and expire_snapshots on its commit: slot.
    assert len(sleeps) == 2 and all(s == 60.0 for s in sleeps)


@pytest.mark.unit
def test_commit_sequence_locks_include_scope_keys_for_matches_and_previews(
    monkeypatch, tmp_path
):
    from contextlib import contextmanager
    from types import SimpleNamespace

    from scrapers.whoscored.repository import _lock_commit_sequence

    monkeypatch.setenv("WHOSCORED_LOCK_DIR", str(tmp_path / "locks"))
    repository = WhoScoredRepository(writer=MagicMock(), trino=MagicMock())
    seen: list[tuple[str, ...]] = []

    @contextmanager
    def capture(identities):
        seen.append(tuple(sorted(set(identities))))
        yield

    repository._commit_locks = capture

    def commit_matches(self, commits):
        return tuple(c.game_id for c in commits)

    def commit_previews(self, commits):
        return tuple(c.game_id for c in commits)

    wrapped_matches = _lock_commit_sequence(commit_matches)
    wrapped_previews = _lock_commit_sequence(commit_previews)

    item = SimpleNamespace(league="ENG-Premier League", season="2526", game_id=101)
    assert wrapped_matches(repository, [item]) == (101,)
    assert wrapped_previews(repository, [item]) == (101,)
    assert seen == [
        (
            "commit_matches:ENG-Premier League:2526:101",
            "scope:ENG-Premier League:2526:matches",
        ),
        (
            "commit_previews:ENG-Premier League:2526:101",
            "scope:ENG-Premier League:2526:previews",
        ),
    ]


@pytest.mark.unit
def test_cleanup_legacy_scope_matches_dry_run_and_guards(monkeypatch, tmp_path):
    monkeypatch.setenv("WHOSCORED_LOCK_DIR", str(tmp_path / "locks"))
    trino = MagicMock()
    trino.table_exists.return_value = True
    repository = WhoScoredRepository(writer=MagicMock(), trino=trino)

    with pytest.raises(ValueError, match="retention_threshold"):
        repository.cleanup_legacy_scope_matches(
            league="ENG-Premier League",
            season="2526",
            optimize=True,
            retention_threshold="7d; DROP TABLE x",
        )

    trino.execute_query.side_effect = [
        [("whoscored_events", 1500)],
        [("whoscored_events", 1500, 1500, 1600)],
    ]
    dry = repository.cleanup_legacy_scope_matches(
        league="ENG-Premier League",
        season="2526",
        dry_run=True,
    )
    assert dry == {
        "whoscored_events": {
            "legacy_before": 1500,
            "replaceable": 1500,
            "deleted": 0,
            "legacy_after": 1500,
            "v2_rows": 1600,
        }
    }
    trino._execute.assert_not_called()

    # Guard against unexpected V2 row shrink after DELETE
    trino.execute_query.side_effect = [
        [("whoscored_events", 1500)],
        [("whoscored_events", 1500, 1500, 1600)],
        [("whoscored_events", 0, 0, 1599)],
    ]
    with pytest.raises(BatchConflict, match="shrank V2 rows"):
        repository.cleanup_legacy_scope_matches(
            league="ENG-Premier League",
            season="2526",
        )
