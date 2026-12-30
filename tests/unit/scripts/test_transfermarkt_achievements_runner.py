from datetime import datetime, timedelta, timezone
import json
import time
from types import SimpleNamespace

import pytest

from dags.scripts import run_transfermarkt_achievements as runner
from scrapers.transfermarkt.achievement_state import AchievementState
from scrapers.transfermarkt.achievements import (
    AchievementRecipient,
    AchievementUniverse,
)
from tests.unit.scrapers._tm_pyiceberg_test_harness import make_pyiceberg_writer

NOW = datetime(2026, 11, 20, 12, tzinfo=timezone.utc)


def universe(version="v1"):
    return AchievementUniverse(version, (
        AchievementRecipient("player", 7),
        AchievementRecipient("club", 8),
        AchievementRecipient("coach", 9, "coach-nine"),
    ))


class FakeClient:
    def __init__(self):
        self.calls = []
        self.fail_ids = set()


def fake_writer(client, py_writer, recipient, *, run_id, universe_version):
    client.calls.append((recipient.recipient_type, recipient.recipient_id))
    if recipient.recipient_id in client.fail_ids:
        raise ValueError("achievement_capture_failed:parse_error")
    cap_id = f"{recipient.recipient_id:>064}"
    return {
        "verified": True,
        "receipt_readback": True,
        "source_capture_id": cap_id,
        "receipt_id": "receipt-" + recipient.recipient_id,
        "status": "observed_present",
        "row_count": 1,
    }


def run(client, py_writer, state, roster, *, at=NOW, limit=3, proof=None, deadline=None):
    return runner.run_achievement_portion(
        client,
        py_writer,
        state,
        roster,
        run_id="run-" + at.isoformat(),
        now=at,
        max_recipients=limit,
        post_season_proof_value=proof,
        deadline_monotonic=deadline,
        recipient_writer=fake_writer,
        dq_runner=lambda *args, **kwargs: {"status": "GREEN"},
    )


def test_chunked_capture_resumes_frozen_universe(tmp_path):
    client = FakeClient()
    with AchievementState(tmp_path / "state.sqlite3") as state:
        first = run(client, SimpleNamespace(), state, universe(), limit=2)
        assert first["processed"] == 2 and first["remaining"] == 1
        assert first["status"] == "in_progress"
        second = run(client, SimpleNamespace(), state, universe("changed-source"), limit=2)
        assert second["processed"] == 1 and second["remaining"] == 0
        assert second["status"] == "complete"
        assert second["assessment_manifest_id"] == first["assessment_manifest_id"]
        assert set(client.calls) == {("player", "7"), ("club", "8"), ("coach", "9")}


def test_monthly_noop_then_next_assessment(tmp_path):
    client = FakeClient()
    with AchievementState(tmp_path / "state.sqlite3") as state:
        run(client, SimpleNamespace(), state, universe())
        calls = len(client.calls)
        later = run(client, SimpleNamespace(), state, universe(), at=NOW + timedelta(days=1))
        assert later["status"] == "no_op" and later["processed"] == 0
        assert len(client.calls) == calls
        monthly = run(client, SimpleNamespace(), state, universe("v2"), at=NOW + timedelta(days=31))
        assert monthly["status"] == "complete" and monthly["processed"] == 3
        assert monthly["assessment_manifest_id"] != later["assessment_manifest_id"]


def test_post_season_proof_forces_once_only_refresh(tmp_path):
    client = FakeClient()
    with AchievementState(tmp_path / "state.sqlite3") as state:
        run(client, SimpleNamespace(), state, universe(), proof="season-2025")
        refreshed = run(
            client, SimpleNamespace(), state, universe("v2"), at=NOW + timedelta(days=1), proof="season-2026",
        )
        assert refreshed["processed"] == 3 and refreshed["post_season_proof"] == "season-2026"
        repeated = run(
            client, SimpleNamespace(), state, universe("v2"), at=NOW + timedelta(days=2), proof="season-2026",
        )
        assert repeated["status"] == "no_op"


def test_error_is_unresolved_and_retried_with_same_assessment(tmp_path):
    client = FakeClient()
    client.fail_ids.add("9")
    with AchievementState(tmp_path / "state.sqlite3") as state:
        first = run(client, SimpleNamespace(), state, universe())
        assert first["errors"] == 1 and first["status"] == "in_progress"
        assert first["remaining"] == 1
        client.fail_ids.clear()
        second = run(client, SimpleNamespace(), state, universe())
        assert second["errors"] == 0 and second["status"] == "complete"
        assert second["assessment_manifest_id"] == first["assessment_manifest_id"]


def test_deadline_preserves_remaining_work_without_http(tmp_path):
    client = FakeClient()
    with AchievementState(tmp_path / "state.sqlite3") as state:
        report = run(client, SimpleNamespace(), state, universe(), limit=2, deadline=time.monotonic() - 1)
        assert report["processed"] == 0 and report["remaining"] == 3
        assert client.calls == []


def test_post_season_proof_and_universe_use_pyiceberg_zero_trino(tmp_path):
    import pyarrow as pa
    from scrapers.base.pyiceberg_writer import WriteSpec

    py_writer = make_pyiceberg_writer(tmp_path, "ach_runner")
    assert runner.post_season_proof(py_writer, today=NOW) is None

    py_writer.ensure_table(
        "bronze",
        "transfermarkt_club_profile_observations",
        pa.schema([pa.field("club_id", pa.string())]),
    )
    py_writer.commit_batch(
        [{"club_id": "101"}, {"club_id": "202"}],
        WriteSpec(
            database="bronze", table="transfermarkt_club_profile_observations", mode="append",
            natural_key=("club_id",), scope_filter={}, source="transfermarkt",
        ),
    )
    py_writer.ensure_table(
        "bronze",
        "transfermarkt_coach_stints",
        pa.schema([
            pa.field("club_id", pa.string()),
            pa.field("coach_id", pa.string()),
            pa.field("coach_slug", pa.string()),
            pa.field("observed_at", pa.string()),
        ]),
    )
    py_writer.commit_batch(
        [
            {"club_id": "202", "coach_id": "55", "coach_slug": "old-slug", "observed_at": "2026-01-01T00:00:00Z"},
            {"club_id": "303", "coach_id": "55", "coach_slug": "new-slug", "observed_at": "2026-06-01T00:00:00Z"},
        ],
        WriteSpec(
            database="bronze", table="transfermarkt_coach_stints", mode="append",
            natural_key=("club_id", "coach_id", "observed_at"), scope_filter={}, source="transfermarkt",
        ),
    )
    py_writer.ensure_table(
        "bronze",
        "transfermarkt_coach_profiles",
        pa.schema([
            pa.field("coach_id", pa.string()),
            pa.field("source_url", pa.string()),
        ]),
    )
    py_writer.commit_batch(
        [{"coach_id": "66", "source_url": "https://www.transfermarkt.com/from-url/profil/trainer/66"}],
        WriteSpec(
            database="bronze", table="transfermarkt_coach_profiles", mode="append",
            natural_key=("coach_id",), scope_filter={}, source="transfermarkt",
        ),
    )

    loaded = runner.load_achievement_universe(py_writer, universe_version="v-zero")
    assert [(r.recipient_type, r.recipient_id, r.slug) for r in loaded.recipients] == [
        ("club", "101", None),
        ("club", "202", None),
        ("club", "303", None),
        ("coach", "55", "new-slug"),
        ("coach", "66", "from-url"),
    ]


def test_post_season_proof_uses_canonical_promoted_snapshot_only(tmp_path):
    import json
    import pyarrow as pa
    from dags.utils import transfermarkt_registry_publish as reg_pub
    from scrapers.base.pyiceberg_writer import WriteSpec

    py_writer = make_pyiceberg_writer(tmp_path, "ach_post_season")
    py_writer.ensure_table(
        "ops", "transfermarkt_registry_state_v2", reg_pub.registry_state_arrow_schema(),
    )
    py_writer.commit_batch(
        [{
            "state_key": "canonical",
            "registry_snapshot_id": "snap-promoted",
            "source_hash": "a" * 64,
            "competition_count": 1,
            "edition_count": 2,
            "unknown_active_count": 0,
            "status": "promoted",
            "revision": 1,
            "promoted_at": NOW.replace(tzinfo=None),
        }],
        WriteSpec(
            database="ops", table="transfermarkt_registry_state_v2", mode="append",
            natural_key=("state_key",), scope_filter={}, source="transfermarkt",
        ),
    )
    py_writer.ensure_table(
        "bronze",
        "transfermarkt_competition_editions",
        pa.schema([
            pa.field("competition_id", pa.string()),
            pa.field("edition_id", pa.string()),
            pa.field("registry_snapshot_id", pa.string()),
            pa.field("current", pa.bool_()),
            pa.field("end_date", pa.string()),
        ]),
    )
    py_writer.commit_batch(
        [
            {"competition_id": "GB1", "edition_id": "2025", "registry_snapshot_id": "snap-promoted", "current": False, "end_date": "2026-05-30"},
            {"competition_id": "GB1", "edition_id": "2026", "registry_snapshot_id": "snap-promoted", "current": True, "end_date": "2027-05-30"},
            {"competition_id": "ES1", "edition_id": "2025", "registry_snapshot_id": "snap-unpromoted", "current": False, "end_date": "2026-06-15"},
            {"competition_id": "ES1", "edition_id": "2026", "registry_snapshot_id": "snap-unpromoted", "current": True, "end_date": "2027-06-15"},
        ],
        WriteSpec(
            database="bronze", table="transfermarkt_competition_editions", mode="append",
            natural_key=("competition_id", "edition_id", "registry_snapshot_id"), scope_filter={}, source="transfermarkt",
        ),
    )

    proof = runner.post_season_proof(py_writer, today=NOW)
    assert proof is not None
    parsed = json.loads(proof)
    assert parsed["competition_id"] == "GB1"
    assert parsed["edition_id"] == "2025"
    assert parsed["registry_snapshot_id"] == "snap-promoted"


def test_runtime_refuses_unmetered_execution():
    with pytest.raises(ValueError, match="TM_REQUIRE_METERED_PROXY"):
        runner._require_metered_proxy_environment({})
    with pytest.raises(ValueError, match="control URL"):
        runner._require_metered_proxy_environment({"TM_REQUIRE_METERED_PROXY": "true"})
    runner._require_metered_proxy_environment({
        "TM_REQUIRE_METERED_PROXY": "true",
        "TM_PROXY_CONTROL_URL": "http://proxy-filter.invalid:8899",
    })


def test_resolve_run_id_uses_airflow_ctx_and_rejects_unrendered_jinja_literal():
    assert runner._resolve_run_id({"TM_RUN_ID": "explicit-1"}, NOW) == "explicit-1"
    assert runner._resolve_run_id({"AIRFLOW_CTX_DAG_RUN_ID": "scheduled__2026-12-05T00:00:00+00:00"}, NOW) == (
        "scheduled__2026-12-05T00:00:00+00:00"
    )
    assert runner._resolve_run_id(
        {"TM_RUN_ID": "{{ run_id }}", "AIRFLOW_CTX_DAG_RUN_ID": "manual__real"},
        NOW,
    ) == "manual__real"
    assert runner._resolve_run_id({"TM_RUN_ID": "{{ run_id }}"}, NOW) == f"tm-achievements-{NOW.isoformat()}"
