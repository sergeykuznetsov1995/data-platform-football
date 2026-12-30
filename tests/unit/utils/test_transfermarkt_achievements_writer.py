"""Zero-Trino PyIceberg tests for Transfermarkt achievements writer & policy."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path

import pytest

from dags.utils import transfermarkt_achievements as achievements
from dags.utils.transfermarkt_approval import load_standing_policy
from scrapers.transfermarkt.achievements import (
    AchievementRecipient,
    AchievementUniverse,
    achievement_url,
)
from scrapers.transfermarkt.models import FetchOutcome, FetchStatus
from scrapers.transfermarkt.raw_store import RawResponseStore
from tests.unit.scrapers._tm_pyiceberg_test_harness import make_pyiceberg_writer

pytestmark = pytest.mark.unit
NOW = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)


class _FakeClient:
    def __init__(self, store: RawResponseStore, body_by_url: dict[str, bytes]):
        self._raw_store = store
        self._bodies = body_by_url

    def fetch(self, url, *, label, as_json=False, context=None, validator=None):
        body = self._bodies[url]
        rec = self._raw_store.store_attempt(
            url=url,
            body=body,
            status_code=200,
            headers={'Content-Type': 'application/json' if as_json else 'text/html'},
            fetched_at=NOW.isoformat(),
            cycle_id=(context or {}).get('cycle_id', 'c1'),
            scope_id=(context or {}).get('scope_id', 's1'),
            endpoint=label,
            attempt=1,
        )
        return FetchOutcome(
            status=FetchStatus.OK,
            value=body.decode('utf-8'),
            status_code=200,
            raw_capture_id=rec.capture_id,
            raw_body_hash=rec.content_hash,
            raw_fetched_at=rec.fetched_at,
        )


@pytest.fixture
def achievement_policy(tmp_path):
    source = Path("dags/configs/transfermarkt/achievements_standing_approval_policy.json")
    path = tmp_path / "achievements-policy.json"
    path.write_text(source.read_text())
    return path


def test_recipient_and_url_validation():
    p = AchievementRecipient("player", "007")
    assert p.recipient_id == "7"
    assert achievement_url(**p.inventory_entry()) == "https://tmapi.transfermarkt.technology/player/7/achievement"
    c = AchievementRecipient("coach", 9, "jose-mourinho")
    assert achievement_url(**c.inventory_entry()) == "https://www.transfermarkt.com/jose-mourinho/erfolge/trainer/9"
    with pytest.raises(ValueError):
        AchievementRecipient("coach", 9, None)
    u = AchievementUniverse("v1", (p, c))
    assert len(u.assessment_manifest_id) == 64


def test_capture_present_and_empty_write_canonical_pyiceberg(tmp_path, achievement_policy):
    py_writer = make_pyiceberg_writer(tmp_path, "ach_writer")
    store = RawResponseStore.from_uri((tmp_path / "raw").as_uri())

    club = AchievementRecipient("club", 61)
    club_body = json.dumps({
        "success": True,
        "data": {
            "aggregated": [{"id": 17, "receivedCount": 1, "name": "Cup"}],
            "achievements": [{
                "id": 17, "name": "Cup", "trophyId": 31,
                "seasonId": 2022, "season": {"id": 2022, "display": "2022"},
                "details": {"clubId": 61, "competitionId": "Q1"},
            }],
        },
    }).encode()
    empty_club = AchievementRecipient("club", 62)
    empty_body = b'{"success":true,"data":{"aggregated":[],"achievements":[]}}'

    client = _FakeClient(store, {
        achievement_url(**club.inventory_entry()): club_body,
        achievement_url(**empty_club.inventory_entry()): empty_body,
    })

    present_receipt = achievements.capture_and_write_achievement_recipient(
        client, py_writer, club,
        run_id="run-ach-1", universe_version="v1",
        policy_path=str(achievement_policy), extracted_at=NOW.isoformat(),
    )
    assert present_receipt["verified"] is True and present_receipt["receipt_readback"] is True
    assert present_receipt["status"] == "observed_present" and present_receipt["row_count"] == 1

    # Core tables store 0 Bronze rows for observed_empty and a conclusive receipt in core_receipts_v1.
    empty_receipt = achievements.capture_and_write_achievement_recipient(
        client, py_writer, empty_club,
        run_id="run-ach-1", universe_version="v1",
        policy_path=str(achievement_policy), extracted_at=NOW.isoformat(),
    )
    assert empty_receipt["verified"] is True
    assert empty_receipt["status"] == "observed_empty" and empty_receipt["row_count"] == 0

    bronze_rows = py_writer.scan_table("bronze", "transfermarkt_achievement_observations").to_pylist()
    assert len(bronze_rows) == 1
    assert bronze_rows[0]["recipient_id"] == "61"
    assert bronze_rows[0]["status_reason"]
    assert py_writer.scan_table("ops", "transfermarkt_core_receipts_v1").num_rows == 2


@pytest.mark.parametrize("mutation", ["extra_table", "byte_cap", "requests", "retries", "expired"])
def test_policy_requires_exact_canonical_bounded_unexpired_contract(achievement_policy, mutation):
    policy = json.loads(achievement_policy.read_text())
    if mutation == "extra_table":
        policy["allowed_write_tables"].append("iceberg.bronze.unrelated")
    elif mutation == "byte_cap":
        policy["paid_proxy"]["byte_cap_bytes"] += 1
    elif mutation == "requests":
        policy["paid_proxy"]["request_limit"] += 1
    elif mutation == "retries":
        policy["paid_proxy"]["retry_limit"] += 1
    else:
        policy["expires_at"] = "2026-11-20T12:00:00Z"
    achievement_policy.write_text(json.dumps(policy))
    loaded = load_standing_policy(achievement_policy)
    with pytest.raises(Exception):
        achievements.validate_achievement_write_policy(loaded, now=NOW)
