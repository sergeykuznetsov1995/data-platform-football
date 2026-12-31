"""The committed Transfermarkt standing approval policy stays exact to live Core."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from dags.utils.transfermarkt_approval import (
    DAILY_REFRESH_DAG_ID as DAG_ID,
    StandingPolicy,
    load_standing_policy,
    required_daily_refresh_tables,
    validate_daily_refresh_standing_policy,
)
from scrapers.transfermarkt import core

POLICY_PATH = (
    Path(__file__).resolve().parents[3]
    / "dags" / "configs" / "transfermarkt" / "standing_approval_policy.json"
)
BACKFILL_POLICY_PATH = (
    Path(__file__).resolve().parents[3]
    / "dags" / "configs" / "transfermarkt" / "standing_backfill_policy.json"
)


def _expected_core_tables() -> set[str]:
    return {
        *{f"iceberg.bronze.{name}" for name in core.CORE_TABLES.values()},
        "iceberg.ops.transfermarkt_core_pages_v1",
        "iceberg.ops.transfermarkt_core_receipts_v1",
    }


def test_committed_policy_contains_exactly_the_37_live_core_tables():
    policy = load_standing_policy(POLICY_PATH)
    expected = _expected_core_tables()

    assert isinstance(policy, StandingPolicy)
    assert policy.dag_id == DAG_ID == "dag_ingest_transfermarkt"
    assert policy.policy_version == 11
    assert len(policy.policy_hash) == 64
    assert len(expected) == 37
    assert len(policy.allowed_write_tables) == 37
    assert set(policy.allowed_write_tables) == expected
    assert required_daily_refresh_tables() <= set(policy.allowed_write_tables)
    assert not BACKFILL_POLICY_PATH.exists()


def test_committed_policy_caps_and_validity_window_are_well_formed():
    raw = json.loads(POLICY_PATH.read_text("utf-8"))
    for field in ("approved_at", "expires_at"):
        value = datetime.fromisoformat(str(raw[field]).replace("Z", "+00:00"))
        assert value.tzinfo is not None
        assert value.utcoffset() == timezone.utc.utcoffset(None)

    policy = load_standing_policy(POLICY_PATH)
    assert policy.paid_proxy.byte_cap_bytes == 25_165_824
    assert policy.paid_proxy.request_limit == 1_900
    assert policy.paid_proxy.retry_limit == 800
    assert policy.paid_proxy.concurrency == 1
    assert policy.production_write.byte_cap_bytes == 0
    assert policy.production_write.request_limit == 0
    assert policy.production_write.retry_limit == 0
    assert policy.production_write.concurrency == 1
    assert policy.approved_at == datetime(2026, 11, 28, 16, 16, 33, tzinfo=timezone.utc)
    assert policy.expires_at >= policy.approved_at.replace(year=policy.approved_at.year + 1)


def test_daily_refresh_validates_committed_policy_and_rejects_defects(monkeypatch, tmp_path):
    monkeypatch.setenv("TM_STANDING_POLICY_ENABLED", "true")
    monkeypatch.setenv("TM_STANDING_POLICY_PATH", str(POLICY_PATH))
    validated = validate_daily_refresh_standing_policy(
        now=datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
    )
    assert validated.policy_version == 11

    with pytest.raises(RuntimeError, match="expired"):
        validate_daily_refresh_standing_policy(
            now=datetime(2027, 12, 1, 0, 0, tzinfo=timezone.utc)
        )

    payload = json.loads(POLICY_PATH.read_text("utf-8"))
    wrong_dag = tmp_path / "wrong_dag.json"
    wrong_dag.write_text(json.dumps({**payload, "dag_id": "other_dag"}), "utf-8")
    with pytest.raises(ValueError, match="dag_id mismatch"):
        validate_daily_refresh_standing_policy(
            now=datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc),
            policy_path=wrong_dag,
        )

    missing_table = tmp_path / "missing_table.json"
    trimmed = [t for t in payload["allowed_write_tables"] if "transfermarkt_transfer_events" not in t]
    missing_table.write_text(json.dumps({**payload, "allowed_write_tables": trimmed}), "utf-8")
    with pytest.raises(ValueError, match="missing required daily_refresh tables"):
        validate_daily_refresh_standing_policy(
            now=datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc),
            policy_path=missing_table,
        )
