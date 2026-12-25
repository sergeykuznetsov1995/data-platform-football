"""Focused contracts for Bronze Transfermarkt registry OpenMetadata and lossless MV Gold.

Legacy Silver `*_v2.sql` and `silver_transfermarkt_*_v2.yaml` assertions were
retired in #2848 (Charter §8 core schema registration).
"""
from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest
import yaml


sqlglot = pytest.importorskip("sqlglot")
duckdb = pytest.importorskip("duckdb")

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
GOLD = ROOT / "dags" / "sql" / "gold"
OM = ROOT / "configs" / "openmetadata" / "descriptions"


def _text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _duckdb_sql(path: Path) -> str:
    rendered = sqlglot.transpile(_text(path), read="trino", write="duckdb")[0]
    return (
        rendered.replace("iceberg.bronze.", "bronze.")
        .replace("iceberg.silver.", "silver.")
        .replace("iceberg.gold.", "gold.")
    )


def _bootstrap_market_value(con, transfermarkt_table: str) -> None:
    con.execute("CREATE SCHEMA silver")
    con.execute(
        f'''CREATE TABLE silver.{transfermarkt_table} (
            player_id varchar, canonical_id varchar, mv_date date,
            value_eur bigint, _bronze_ingested_at timestamp
        )'''
    )
    con.executemany(
        f"INSERT INTO silver.{transfermarkt_table} VALUES (?,?,?,?,?)",
        [
            ("1", "fb_1", date(2026, 1, 1), 11, "2026-07-11"),
            ("2", None, date(2026, 1, 1), 22, "2026-07-11"),
        ],
    )


@pytest.mark.parametrize(
    ("sql_name", "transfermarkt_table"),
    [
        ("fct_player_market_value.sql", "transfermarkt_market_value_history"),
        ("fct_player_market_value_v2.sql", "transfermarkt_market_value_points_v2"),
    ],
)
def test_market_value_gold_retains_unresolved_and_ambiguous_players(
    sql_name, transfermarkt_table
):
    con = duckdb.connect(":memory:")
    _bootstrap_market_value(con, transfermarkt_table)

    rows = con.execute(_duckdb_sql(GOLD / sql_name)).fetchall()
    names = [column[0] for column in con.description]
    facts = [dict(zip(names, row)) for row in rows]
    keys = {(fact["player_id"], fact["source"]) for fact in facts}

    # #1590: the FotMob branch (legacy FotMob Silver) was removed.
    assert len(facts) == 2
    assert ("fb_1", "transfermarkt") in keys
    assert ("tm_2", "transfermarkt") in keys  # unresolved is lossless
    assert len(keys) == len(facts)


def test_market_value_gold_uses_source_aware_natural_key():
    for sql_name in ("fct_player_market_value.sql", "fct_player_market_value_v2.sql"):
        sql = _text(GOLD / sql_name)
        partition = sql.rsplit("PARTITION BY", 1)[1].split("ORDER BY", 1)[0]
        assert "player_id" in partition
        assert "valuation_date" in partition
        assert "source" in partition
        assert "silver.fotmob_" not in sql  # #1590
        assert "CONCAT('fm_'" not in sql
        assert "CONCAT('tm_'" in sql


@pytest.mark.parametrize(
    "name",
    [
        "bronze_transfermarkt_competitions.yaml",
        "bronze_transfermarkt_competition_editions.yaml",
        "bronze_transfermarkt_player_contract_observations.yaml",
    ],
)
def test_openmetadata_contract_documents_operational_invariants(name):
    spec = yaml.safe_load(_text(OM / name))
    description = spec["table"]["description"].lower()
    assert "grain" in description
    assert "natural key" in description
    assert "lineage" in description
    assert "freshness" in description
    assert "completeness" in description
    assert spec["table"]["fullyQualifiedName"].startswith(
        "trino_iceberg.iceberg."
    )
