"""Focused contracts for Bronze Transfermarkt registry OpenMetadata.

Legacy Silver `*_v2.sql` and `silver_transfermarkt_*_v2.yaml` assertions were
retired in #2848; legacy Gold SQL assertions were retired in #2903.
"""
from __future__ import annotations

from pathlib import Path

import pytest
import yaml


pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[3]
OM = ROOT / "configs" / "openmetadata" / "descriptions"


def _text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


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
