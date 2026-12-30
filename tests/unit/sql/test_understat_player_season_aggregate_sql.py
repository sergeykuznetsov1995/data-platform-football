"""
Unit tests for ``dags/sql/silver/understat_player_season_aggregate.sql``.

Pure regex / keyword sanity — no Trino engine. Verifies the (canonical_id,
league, season) grain, mandatory ``(league, season)`` JOIN predicate against
``silver.xref_player`` (CLAUDE.md fan-out rule), and projection of HARD_FACT
+ UNIQUE_UNDERSTAT columns consumed by Gold layer.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest


PROJECT_ROOT = Path(__file__).resolve().parents[3]
SQL_PATH = (
    PROJECT_ROOT / "dags" / "sql" / "silver" / "understat_player_season_aggregate.sql"
)


def _read_sql() -> str:
    return SQL_PATH.read_text(encoding="utf-8")


def _strip_comments(sql: str) -> str:
    return "\n".join(
        line for line in sql.splitlines() if not line.lstrip().startswith("--")
    )


pytestmark = pytest.mark.unit


def test_sql_file_exists():
    assert SQL_PATH.exists(), f"missing SQL file: {SQL_PATH}"


def test_reads_bronze_understat_only():
    """Reads bronze.understat_players without retired silver.xref_player."""
    body = _strip_comments(_read_sql())
    assert "iceberg.bronze.understat_players" in body
    assert "iceberg.silver.xref_player" not in body
    # No other silver sources — this aggregate is a thin source-scoped projection
    assert "fbref_player_season_profile" not in body
    assert "fotmob_player_season_profile" not in body
    assert "whoscored_player_season_aggregate" not in body


def test_canonical_id_uses_source_scoped_prefix():
    body = _strip_comments(_read_sql())
    assert re.search(r"b\.player_id\s+IS\s+NOT\s+NULL", body, re.IGNORECASE)
    assert re.search(
        r"'us_'\s*\|\|\s*CAST\s*\(\s*b\.player_id\s+AS\s+varchar\s*\)\s+AS\s+canonical_id",
        body,
        re.IGNORECASE,
    )


def test_hard_fact_columns_projected():
    """HARD_FACT columns Gold layer COALESCEs in fct_player_season_stats.sql."""
    body = _strip_comments(_read_sql())
    for col in ['games_played', 'minutes_played', 'goals', 'assists',
                'yellow_cards', 'red_cards']:
        assert re.search(rf"\bAS\s+{col}\b", body, re.IGNORECASE), (
            f"HARD_FACT column `{col}` must be projected"
        )


def test_unique_understat_columns_projected():
    """xG / xA / build-up — Understat-exclusive."""
    body = _strip_comments(_read_sql())
    for col in ['expected_goals', 'expected_assists', 'non_penalty_goals',
                'non_penalty_xg', 'xg_chain', 'xg_buildup',
                'key_passes', 'shots']:
        assert re.search(rf"\bAS\s+{col}\b", body, re.IGNORECASE), (
            f"UNIQUE_UNDERSTAT column `{col}` must be projected"
        )


def test_grain_emits_canonical_id_and_partition_keys():
    """Output grain = (canonical_id, league, season). league/season as last
    columns for Iceberg partitioning convention."""
    body = _strip_comments(_read_sql())
    assert "canonical_id" in body
    assert re.search(r"\bleague,\s*\n\s*b?\.?season,?\s*\n", body), (
        "partition columns league/season must be emitted as last columns"
    )


def test_pure_select_no_create_table():
    body = _strip_comments(_read_sql())
    assert "CREATE TABLE" not in body.upper(), (
        "SQL must remain pure SELECT — CTAS wrapping is done by run_silver_transform"
    )
