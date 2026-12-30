from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from pyarrow import fs

from scrapers.sofascore.adapters import project_legacy_match_status, raw_lineage_map
from scrapers.sofascore.capture_engine import (
    CaptureResult,
    HttpPayload,
    RetryPolicy,
    SofaScoreCaptureEngine,
)
from scrapers.sofascore.manifest import (
    EndpointManifest,
    InMemoryManifestStore,
    ManifestStatus,
)
from scrapers.sofascore.pipeline import (
    CaptureRuntime,
    DeferredCaptureSink,
    EVENT_PATHS,
    PLAYER_PATHS,
    PLAYER_TARGET_TYPES,
    apply_endpoint_exclusions,
    build_capture_runtime,
    build_event_spec,
    build_player_spec,
    endpoint_resume_plan,
    finalize_materialized_results,
    ingest_prefetched_records,
    materialize_player_datasets,
    promote_repaired_results,
    replay_event_specs,
    replay_player_specs,
    scope_probe_exclusions,
    scope_endpoint_availability,
)
from scrapers.sofascore.live_capture import _AllocationBudgetView
from scrapers.sofascore.raw_store import RawPayloadStore
from scrapers.sofascore.workload_plan import (
    WorkloadAllocation,
    _signed_plan,
    allocation_budget_bytes,
)
from scripts.proxy_filter.budget import BudgetPolicy


FIXTURE_ROOT = Path(__file__).resolve().parents[2] / "fixtures"
EVENT_ID = "14023925"
PLAYER_ID = "11111"
FIXTURES = {
    "event": FIXTURE_ROOT / f"sofascore_event_{EVENT_ID}.json",
    "lineups": FIXTURE_ROOT / f"sofascore_event_{EVENT_ID}_lineups.json",
    "statistics": FIXTURE_ROOT / f"sofascore_event_{EVENT_ID}_statistics.json",
    "shotmap": FIXTURE_ROOT / f"sofascore_event_{EVENT_ID}_shotmap.json",
    "incidents": FIXTURE_ROOT / f"sofascore_event_{EVENT_ID}_incidents.json",
}
PLAYER_FIXTURES = {
    "player_profile": FIXTURE_ROOT / f"sofascore_player_{PLAYER_ID}.json",
    "player_season_statistics": (
        FIXTURE_ROOT / f"sofascore_player_{PLAYER_ID}_season_statistics.json"
    ),
}


class UnlimitedLimiter:
    def acquire(self):
        return True


class NoNetworkTransport:
    def __init__(self):
        self.calls = 0

    def request(self, url, *, provider_budget):
        self.calls += 1
        raise AssertionError("offline/prefetched pipeline performed a network call")


class SuccessSink:
    def __init__(self):
        self.calls = []

    def write(self, key, datasets, raw):
        self.calls.append((key, datasets, raw))


class FailOnceSink(SuccessSink):
    def __init__(self):
        super().__init__()
        self.fail = True

    def write(self, key, datasets, raw):
        super().write(key, datasets, raw)
        if self.fail:
            raise RuntimeError("simulated Iceberg commit failure")


def _spec(endpoint: str, *, freshness_key="final"):
    return build_event_spec(
        source_tournament_id=17,
        source_season_id=76986,
        target_id=EVENT_ID,
        endpoint=endpoint,
        freshness_key=freshness_key,
        paid_proxy=False,
    )


def _player_spec(endpoint: str, *, freshness_key="final"):
    return build_player_spec(
        source_tournament_id=17,
        source_season_id=76986,
        target_id=PLAYER_ID,
        endpoint=endpoint,
        freshness_key=freshness_key,
        paid_proxy=False,
    )


def _runtime(tmp_path, sink=None):
    raw = RawPayloadStore(fs.LocalFileSystem(), str(tmp_path / "raw"))
    manifest = InMemoryManifestStore()
    transport = NoNetworkTransport()
    engine = SofaScoreCaptureEngine(
        raw_store=raw,
        manifest_store=manifest,
        transport=transport,
        run_id="fixture-run",
        task_id="match-capture",
        sink=sink or DeferredCaptureSink(),
        rate_limiter=UnlimitedLimiter(),
        retry_policy=RetryPolicy(max_attempts=1),
        max_workers=2,
    )
    return CaptureRuntime(engine, manifest, raw), transport


def _record(endpoint: str) -> dict:
    body = FIXTURES[endpoint].read_bytes()
    return {
        "match_id": EVENT_ID,
        "endpoint": endpoint,
        "status": 200,
        "headers": {"content-type": "application/json"},
        "body": body,
    }


def _player_record(endpoint: str) -> dict:
    return {
        "player_id": PLAYER_ID,
        "endpoint": endpoint,
        "status": 200,
        "headers": {"content-type": "application/json"},
        "body": PLAYER_FIXTURES[endpoint].read_bytes(),
    }


def test_runtime_reads_static_budget_configuration_without_blocking_replay(
    tmp_path,
    monkeypatch,
):
    artifact = Path(__file__).resolve().parents[3] / (
        "configs/sofascore/workload_policy.json"
    )
    monkeypatch.setenv("SOFASCORE_PROXY_BUDGET_ARTIFACT", str(artifact))
    monkeypatch.setenv(
        "SOFASCORE_PROXY_BUDGET_LEDGER", str(tmp_path / "budget.json")
    )
    monkeypatch.setenv(
        "SOFASCORE_MANIFEST_PATH", str(tmp_path / "manifest.json")
    )

    runtime = build_capture_runtime(
        run_id="offline-run",
        task_id="offline-replay",
        raw_store_uri=f"file://{tmp_path / 'raw'}",
        manifest_backend="json",
    )

    assert runtime.engine.budget is None
    assert "explicit workload_class" in runtime.budget_error


def _class_policy(hard_task_bytes=456_951):
    return BudgetPolicy(
        artifact_id="c" * 64,
        hard_run_bytes=hard_task_bytes,
        endpoint_reservation_bytes={"event": hard_task_bytes},
        sample_count=20,
        distinct_proxy_exits=20,
        workload_class="match_batch_25",
        parent_artifact_id="a" * 64,
    )


def test_runtime_wires_a_reviewed_policy_and_shared_ledger(
    tmp_path,
    monkeypatch,
):
    policy = _class_policy()
    ledger = object()
    monkeypatch.setenv("SOFASCORE_PROXY_BUDGET_ARTIFACT", "/canary.json")
    monkeypatch.setenv(
        "SOFASCORE_PROXY_BUDGET_LEDGER", str(tmp_path / "budget.json")
    )
    monkeypatch.setenv(
        "SOFASCORE_MANIFEST_PATH", str(tmp_path / "manifest.json")
    )

    with (
        patch(
            "scrapers.sofascore.pipeline.load_verified_policy",
            return_value=policy,
        ) as load_policy,
        patch(
            "scrapers.sofascore.pipeline.SharedBudgetLedger", return_value=ledger
        ) as ledger_class,
    ):
        runtime = build_capture_runtime(
            run_id="paid-run",
            task_id="match-capture",
            raw_store_uri=f"file://{tmp_path / 'raw'}",
            manifest_backend="json",
            workload_class="match_batch_25",
        )

    assert runtime.engine.budget is ledger
    assert runtime.budget_error is None
    load_policy.assert_called_once_with(
        "/canary.json", workload_class="match_batch_25"
    )
    # Локальные enforcement-капы несут тот же headroom, что и подписанная
    # аллокация (#1044); улики артефакта при этом не мутируются.
    wired = ledger_class.call_args.args[1]
    assert wired.hard_run_bytes == allocation_budget_bytes(456_951)
    assert wired.endpoint_reservation_bytes == {
        "event": allocation_budget_bytes(456_951)
    }
    assert policy.hard_run_bytes == 456_951


def test_local_ledger_cap_equals_the_signed_allocation_budget(
    tmp_path,
    monkeypatch,
):
    # #1044: план и локальный леджер должны сойтись байт в байт. Если headroom
    # применён только к плану, _AllocationBudgetView роняет КАЖДЫЙ платный
    # захват как "local budget policy differs from signed allocation
    # provenance", а без него локальный кап срезает headroom обратно.
    policy = _class_policy()
    monkeypatch.setenv("SOFASCORE_PROXY_BUDGET_ARTIFACT", "/canary.json")
    monkeypatch.setenv(
        "SOFASCORE_PROXY_BUDGET_LEDGER", str(tmp_path / "budget.json")
    )
    monkeypatch.setenv(
        "SOFASCORE_MANIFEST_PATH", str(tmp_path / "manifest.json")
    )

    with patch(
        "scrapers.sofascore.pipeline.load_verified_policy", return_value=policy
    ):
        runtime = build_capture_runtime(
            run_id="paid-run",
            task_id="match-capture",
            raw_store_uri=f"file://{tmp_path / 'raw'}",
            manifest_backend="json",
            workload_class="match_batch_25",
        )

    allocation = WorkloadAllocation(
        allocation_id="alloc-" + "1" * 32,
        task_id="match-capture",
        scope="match",
        workload_class="match_batch_25",
        batch_index=0,
        units=("1",),
        budget_bytes=allocation_budget_bytes(policy.hard_run_bytes),
    )
    plan = _signed_plan(
        artifact_id=policy.parent_artifact_id,
        dag_id="dag_ingest_sofascore",
        run_id="paid-run",
        player_universe_ids=(),
        allocations=(allocation,),
        control_token=b"x" * 32,
    )

    view = _AllocationBudgetView(
        runtime.engine.budget, plan=plan, allocation=allocation
    )

    assert view.policy.hard_run_bytes == allocation.budget_bytes
    assert runtime.engine.budget.policy.hard_run_bytes == allocation.budget_bytes


class MetadataScraper:
    @staticmethod
    def _add_metadata(frame, entity_type):
        frame = frame.copy()
        frame["_source"] = "sofascore"
        frame["_entity_type"] = entity_type
        frame["_batch_id"] = "fixture-batch"
        return frame


@pytest.mark.parametrize(
    ("endpoint", "datasets"),
    [
        ("event", {"events", "event_participants", "venue"}),
        ("lineups", {"player_ratings", "lineups", "event_player_stats"}),
        ("statistics", {"match_stats"}),
        ("shotmap", {"event_shotmap"}),
        ("incidents", {"incidents"}),
    ],
)
def test_fixture_endpoint_specs_validate_and_parse_every_branch(endpoint, datasets):
    spec = _spec(endpoint)
    payload = json.loads(FIXTURES[endpoint].read_text(encoding="utf-8"))

    assert spec.url == (
        "https://www.sofascore.com"
        + EVENT_PATHS[endpoint].format(target_id=EVENT_ID)
    )
    assert spec.key.as_tuple() == (
        "17", "76986", "event", EVENT_ID, endpoint, "final"
    )
    assert spec.schema_validator(payload) is True
    assert spec.empty_predicate(payload) is False
    # final-спек: 404 завершённого матча терминален (#1039); до финала — ()
    assert spec.not_supported_http_statuses == (404,)
    assert _spec(endpoint, freshness_key="day-2026-07-01").not_supported_http_statuses == ()
    assert set(spec.parsers) == datasets
    parsed = {name: parser(payload) for name, parser in spec.parsers.items()}
    assert all(isinstance(rows, list) and rows for rows in parsed.values())
    assert all(
        isinstance(row, dict)
        for rows in parsed.values()
        for row in rows
    )


def test_endpoint_spec_schema_drift_is_rejected_for_each_fixture_shape():
    for endpoint in EVENT_PATHS:
        spec = _spec(endpoint)
        assert spec.schema_validator([]) is False
        wrong_payload = {"unexpected": []}
        assert spec.schema_validator(wrong_payload) is False


def test_lineups_missing_players_array_is_schema_drift_not_legitimate_empty():
    spec = _spec("lineups")

    missing_home = {"home": {}, "away": {"players": []}}
    missing_away = {"home": {"players": []}, "away": {}}
    explicit_empty = {
        "home": {"players": []},
        "away": {"players": []},
    }

    assert spec.schema_validator(missing_home) is False
    assert spec.schema_validator(missing_away) is False
    assert spec.schema_validator(explicit_empty) is True
    assert spec.empty_predicate(explicit_empty) is True


def test_event_specs_enforce_coverage_required_paths_and_preserved_arrays():
    statistics = _spec("statistics")
    # This passes the endpoint's top-level list/type check but violates the
    # versioned preserved-array contract below a non-empty group.
    missing_items = {
        "statistics": [
            {
                "period": "ALL",
                "groups": [{"groupName": "Match overview"}],
            }
        ]
    }
    assert statistics.schema_validator(missing_items) is False

    # Explicitly empty arrays remain a structurally valid legitimate empty.
    explicit_empty = {"statistics": []}
    assert statistics.schema_validator(explicit_empty) is True
    assert statistics.empty_predicate(explicit_empty) is True


def test_lineups_missing_players_array_persists_raw_schema_error(tmp_path):
    runtime, transport = _runtime(tmp_path)
    spec = _spec("lineups")
    body = json.dumps(
        {"home": {}, "away": {"players": []}},
        separators=(",", ":"),
    ).encode("utf-8")

    result = runtime.engine.ingest_prefetched(
        spec,
        HttpPayload(
            200,
            body,
            headers={"content-type": "application/json"},
            provider_bytes=0,
        ),
        authorization=None,
    )

    assert transport.calls == 0
    assert result.manifest.status == ManifestStatus.SCHEMA_ERROR
    assert result.manifest.error_type == "SchemaValidationError"
    stored, raw = runtime.raw_store.load_bytes(spec.raw_target)
    assert stored == body
    assert raw.content_hash == hashlib.sha256(body).hexdigest()


def test_lineups_raw_to_normalized_cardinality_loss_is_schema_error(tmp_path):
    runtime, transport = _runtime(tmp_path)
    spec = _spec("lineups")
    payload = json.loads(FIXTURES["lineups"].read_text(encoding="utf-8"))
    payload["home"]["players"].append("schema-drift-not-a-player-object")
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")

    result = runtime.engine.ingest_prefetched(
        spec,
        HttpPayload(
            200,
            body,
            headers={"content-type": "application/json"},
            provider_bytes=0,
        ),
        authorization=None,
    )

    assert transport.calls == 0
    assert result.manifest.status == ManifestStatus.SCHEMA_ERROR
    assert result.manifest.error_type == "SchemaValidationError"
    assert "normalized_cardinality_drift" in result.manifest.error_message
    stored, _ = runtime.raw_store.load_bytes(spec.raw_target)
    assert stored == body


@pytest.mark.parametrize(
    ("endpoint", "dataset", "target_type"),
    [
        ("player_profile", "player_profile", "player"),
        (
            "player_season_statistics",
            "player_season_stats",
            "season_player",
        ),
    ],
)
def test_player_fixture_specs_use_exact_urls_and_existing_flatteners(
    endpoint,
    dataset,
    target_type,
):
    spec = _player_spec(endpoint)
    payload = json.loads(
        PLAYER_FIXTURES[endpoint].read_text(encoding="utf-8")
    )

    assert spec.url == (
        "https://www.sofascore.com"
        + PLAYER_PATHS[endpoint].format(
            target_id=PLAYER_ID,
            source_tournament_id="17",
            source_season_id="76986",
        )
    )
    assert PLAYER_TARGET_TYPES[endpoint] == target_type
    assert spec.key.as_tuple() == (
        "17",
        "76986",
        target_type,
        PLAYER_ID,
        endpoint,
        "final",
    )
    assert spec.schema_validator(payload) is True
    assert spec.empty_predicate(payload) is False
    assert spec.not_supported_http_statuses == (404,)
    if endpoint == "player_profile":
        assert _player_spec(endpoint, freshness_key="week-2026-W53").not_supported_http_statuses == ()
    assert set(spec.parsers) == {dataset}
    rows = spec.parsers[dataset](payload)
    assert len(rows) == 1
    assert rows[0]["player_id"] == PLAYER_ID
    if endpoint == "player_season_statistics":
        assert rows[0]["unique_tournament_id"] == 17
        assert rows[0]["sofascore_season_id"] == 76986
        assert rows[0]["rating"] == 7.42
        assert rows[0]["total_goals"] == 12


def test_player_specs_fail_closed_on_wrong_identity_and_schema_drift():
    profile = _player_spec("player_profile")
    season_stats = _player_spec("player_season_statistics")

    assert profile.schema_validator({"player": {"id": 99999}}) is False
    assert profile.schema_validator({"unexpected": {}}) is False
    assert season_stats.schema_validator({"statistics": []}) is False
    assert season_stats.schema_validator({"statistics": {}, "team": []}) is False

    with pytest.raises(ValueError, match="unsupported player endpoint"):
        _player_spec("latest_default_statistics")
    with pytest.raises(ValueError, match="must be integers"):
        build_player_spec(
            source_tournament_id="epl",
            source_season_id=76986,
            target_id=PLAYER_ID,
            endpoint="player_profile",
            freshness_key="final",
            paid_proxy=False,
        )


@pytest.mark.parametrize(
    ("spec", "expected_status", "resume_expected"),
    [
        # До финального свистка 404 = «ещё не опубликовано» — ретраится.
        (
            _spec("event", freshness_key="day-2026-07-01"),
            ManifestStatus.RETRYABLE_FAILURE,
            True,
        ),
        (
            _spec("lineups", freshness_key="day-2026-07-01"),
            ManifestStatus.RETRYABLE_FAILURE,
            True,
        ),
        # Для завершённого матча (final) 404 — источник никогда не публиковал
        # этот эндпоинт (#1039): терминальный NOT_SUPPORTED, resume скипает.
        (_spec("event"), ManifestStatus.NOT_SUPPORTED, False),
        (_spec("lineups"), ManifestStatus.NOT_SUPPORTED, False),
        # Для закрытого сезона (final) 404 профиля — удалённый на сайте игрок:
        # терминальный NOT_SUPPORTED (гейт 95% по-прежнему ловит массовый 404).
        (_player_spec("player_profile"), ManifestStatus.NOT_SUPPORTED, False),
        (
            _player_spec("player_profile", freshness_key="week-2026-W53"),
            ManifestStatus.RETRYABLE_FAILURE,
            True,
        ),
        (
            _player_spec("player_season_statistics"),
            ManifestStatus.NOT_SUPPORTED,
            False,
        ),
    ],
)
def test_required_404_stays_resumable_but_optional_player_stats_is_terminal(
    tmp_path,
    spec,
    expected_status,
    resume_expected,
):
    runtime, transport = _runtime(tmp_path)

    result = runtime.engine.ingest_prefetched(
        spec,
        HttpPayload(
            404,
            b'{"error":"not found"}',
            headers={"content-type": "application/json"},
            provider_bytes=0,
        ),
        authorization=None,
    )

    assert transport.calls == 0
    assert result.manifest.status == expected_status
    pending = endpoint_resume_plan(runtime.manifest_store, [spec])
    assert (spec.key.target_id in pending) is resume_expected


@pytest.mark.parametrize(
    ("endpoint", "payload"),
    [
        ("player_profile", {"player": None}),
        (
            "player_season_statistics",
            {"team": None, "statistics": {}},
        ),
    ],
)
def test_player_explicit_empty_payload_is_legitimate_empty(
    tmp_path,
    endpoint,
    payload,
):
    runtime, transport = _runtime(tmp_path)
    spec = _player_spec(endpoint)
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")

    result = runtime.engine.ingest_prefetched(
        spec,
        HttpPayload(
            200,
            body,
            headers={"content-type": "application/json"},
            provider_bytes=0,
        ),
        authorization=None,
    )

    assert transport.calls == 0
    assert spec.schema_validator(payload) is True
    assert spec.empty_predicate(payload) is True
    assert result.manifest.status == ManifestStatus.LEGITIMATE_EMPTY
    stored, _ = runtime.raw_store.load_bytes(spec.raw_target)
    assert stored == body


def test_player_fixtures_are_raw_first_materializable_and_offline_replayable(
    tmp_path,
):
    runtime, transport = _runtime(tmp_path)
    specs = {
        (PLAYER_ID, endpoint): _player_spec(endpoint)
        for endpoint in PLAYER_PATHS
    }
    records = {
        endpoint: _player_record(endpoint)
        for endpoint in PLAYER_PATHS
    }

    results = ingest_prefetched_records(runtime, specs=specs, records=records)

    assert transport.calls == 0
    assert len(results) == 2
    assert all(
        result.manifest.status == ManifestStatus.RETRYABLE_FAILURE
        and result.manifest.error_type == "DeferredMaterialization"
        for result in results
    )
    for result in results:
        endpoint = result.manifest.key.endpoint
        expected = PLAYER_FIXTURES[endpoint].read_bytes()
        stored, raw = runtime.raw_store.load_bytes(
            specs[(PLAYER_ID, endpoint)].raw_target
        )
        assert stored == expected
        assert raw.content_hash == hashlib.sha256(expected).hexdigest()

    frames = materialize_player_datasets(
        MetadataScraper(),
        results,
        league="ENG-Premier League",
        season="2526",
    )
    assert set(frames) == {"player_profile", "player_season_stats"}
    assert len(frames["player_profile"]) == 1
    assert len(frames["player_season_stats"]) == 1
    for frame in frames.values():
        row = frame.iloc[0]
        assert row["player_id"] == PLAYER_ID
        assert row["source_tournament_id"] == "17"
        assert row["source_season_id"] == "76986"
        assert row["raw_content_hash"]
        assert row["raw_blob_key"]
        assert row["league"] == "ENG-Premier League"
        assert row["season"] == "2526"

    # A successful Bronze commit may finalize both long manifest rows. Forced
    # offline replay then parses those same immutable blobs with no transport.
    finalize_materialized_results(runtime, results)
    assert endpoint_resume_plan(runtime.manifest_store, specs.values()) == {}
    requests_before = runtime.engine.metrics.snapshot()["request_count"]
    runtime.engine.sink = SuccessSink()
    replayed = replay_player_specs(runtime, list(specs.values()))
    assert len(replayed) == 2
    assert all(result.manifest.status == ManifestStatus.SUCCESS for result in replayed)
    assert all(result.replay_hit and not result.network_used for result in replayed)
    assert transport.calls == 0
    assert runtime.engine.metrics.snapshot()["request_count"] == requests_before


def test_repair_promotes_terminal_lineage_to_final_after_materialization(tmp_path):
    runtime, transport = _runtime(tmp_path)
    final_spec = _spec("event")
    repair_spec = _spec("event", freshness_key="repair-run-1")
    original = FIXTURES["event"].read_bytes()
    repaired_payload = json.loads(original)
    repaired_payload["event"]["repairMarker"] = "new-source-snapshot"
    repaired_body = json.dumps(
        repaired_payload, separators=(",", ":")
    ).encode("utf-8")

    old = runtime.engine.ingest_prefetched(
        final_spec,
        HttpPayload(200, original, provider_bytes=0),
        authorization=None,
    )
    finalize_materialized_results(runtime, [old])
    old_final = runtime.manifest_store.get(final_spec.key)
    repair = runtime.engine.ingest_prefetched(
        repair_spec,
        HttpPayload(200, repaired_body, provider_bytes=0),
        authorization=None,
    )

    # A failed/not-yet-run Bronze MERGE leaves the old canonical row untouched
    # and promotion itself refuses the deferred repair state.
    with pytest.raises(ValueError, match="committed terminal repair manifest"):
        promote_repaired_results(runtime, [repair])
    assert runtime.manifest_store.get(final_spec.key) == old_final

    finalize_materialized_results(runtime, [repair])
    promoted = promote_repaired_results(runtime, [repair])

    assert transport.calls == 0
    assert len(promoted) == 1
    canonical = runtime.manifest_store.get(final_spec.key)
    repaired = runtime.manifest_store.get(repair_spec.key)
    assert canonical.status == ManifestStatus.SUCCESS
    assert canonical.key.freshness_key == "final"
    assert canonical.raw_content_hash == repaired.raw_content_hash
    assert canonical.raw_content_hash != old_final.raw_content_hash
    assert canonical.attempts == repaired.attempts
    assert canonical.run_id == repaired.run_id
    canonical_body, canonical_raw = runtime.raw_store.load_bytes(
        final_spec.raw_target
    )
    assert canonical_body == repaired_body
    assert canonical_raw.content_hash == canonical.raw_content_hash

    # Retrying the same post-MERGE promotion is an exact lineage no-op.
    assert promote_repaired_results(runtime, [repair]) == promoted
    assert runtime.manifest_store.get(final_spec.key) == canonical

    weekly = promote_repaired_results(
        runtime,
        [repair],
        canonical_freshness_key="week-2026-W28",
    )
    assert weekly[0].key.freshness_key == "week-2026-W28"
    assert weekly[0].raw_content_hash == repaired.raw_content_hash


def test_player_materialization_rejects_target_mismatch(tmp_path):
    runtime, _ = _runtime(tmp_path)
    spec = _player_spec("player_profile")
    result = ingest_prefetched_records(
        runtime,
        specs={(PLAYER_ID, "player_profile"): spec},
        records={"profile": _player_record("player_profile")},
    )[0]
    row = dict(result.datasets["player_profile"].rows[0])
    row["player_id"] = "99999"
    from scrapers.sofascore.capture_engine import ParsedDataset

    poisoned = CaptureResult(
        manifest=result.manifest,
        datasets={"player_profile": ParsedDataset("player_profile", [row])},
        raw=result.raw,
    )
    with pytest.raises(ValueError, match="player row target mismatch"):
        materialize_player_datasets(
            MetadataScraper(),
            [poisoned],
            league="ENG-Premier League",
            season="2526",
        )


def test_player_materialization_journals_target_mismatch_when_asked(tmp_path):
    """#1352: with a rejects list, one mismatched record no longer fails the league."""
    runtime, _ = _runtime(tmp_path)
    spec = _player_spec("player_profile")
    result = ingest_prefetched_records(
        runtime,
        specs={(PLAYER_ID, "player_profile"): spec},
        records={"profile": _player_record("player_profile")},
    )[0]
    row = dict(result.datasets["player_profile"].rows[0])
    row["player_id"] = "99999"
    from scrapers.sofascore.capture_engine import ParsedDataset

    poisoned = CaptureResult(
        manifest=result.manifest,
        datasets={"player_profile": ParsedDataset("player_profile", [row])},
        raw=result.raw,
    )
    rejected: list = []
    frames = materialize_player_datasets(
        MetadataScraper(),
        [poisoned, result],
        league="ENG-Premier League",
        season="2526",
        rejected=rejected,
    )
    assert [item[0] for item in rejected] == [poisoned]
    assert "player row target mismatch" in rejected[0][1]
    assert list(frames["player_profile"]["player_id"]) == [PLAYER_ID]


def _runner_player_scraper():
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._resolve_player_ids_from_bronze.return_value = [PLAYER_ID]
    scraper._add_metadata.side_effect = MetadataScraper._add_metadata
    scraper.save_to_iceberg.side_effect = lambda **kwargs: (
        "iceberg.bronze." + kwargs["table_name"]
    )
    return scraper


def _patch_complete_season_player_universe(monkeypatch):
    from scrapers.sofascore import season_pipeline

    plan = MagicMock(complete=True)
    monkeypatch.setattr(
        season_pipeline, "plan_season_partition", lambda *args, **kwargs: plan
    )
    monkeypatch.setattr(
        season_pipeline, "squad_player_ids", lambda *args, **kwargs: ()
    )


def test_player_runner_offline_replay_writes_both_tables_without_network(
    tmp_path,
    monkeypatch,
):
    from dags.scripts import run_sofascore_scraper as runner

    monkeypatch.setenv("SOFASCORE_PLAYER_FRESHNESS_KEY", "fixture-week")
    _patch_complete_season_player_universe(monkeypatch)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    runtime, transport = _runtime(tmp_path)
    specs = {
        (PLAYER_ID, endpoint): _player_spec(
            endpoint, freshness_key="fixture-week"
        )
        for endpoint in PLAYER_PATHS
    }
    ingest_prefetched_records(
        runtime,
        specs=specs,
        records={
            endpoint: _player_record(endpoint) for endpoint in PLAYER_PATHS
        },
    )
    # Offline replay is a new logical runner process: reuse durable raw/manifest
    # state, but start with a fresh metrics/transport instance.
    replay_transport = NoNetworkTransport()
    replay_engine = SofaScoreCaptureEngine(
        raw_store=runtime.raw_store,
        manifest_store=runtime.manifest_store,
        transport=replay_transport,
        run_id="offline-replay-run",
        task_id="player-capture",
        sink=DeferredCaptureSink(),
        rate_limiter=UnlimitedLimiter(),
        retry_policy=RetryPolicy(max_attempts=1),
        max_workers=2,
    )
    runtime = CaptureRuntime(
        replay_engine, runtime.manifest_store, runtime.raw_store
    )
    scraper = _runner_player_scraper()
    output = tmp_path / "player-replay.json"

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=True,
        )

    assert rc == 0
    assert transport.calls == 0
    assert replay_transport.calls == 0
    assert [
        call.kwargs["table_name"]
        for call in scraper.save_to_iceberg.call_args_list
    ] == [
        "sofascore_player_universe",
        "sofascore_player_profile",
        "sofascore_player_season_stats",
    ]
    assert all(runtime.manifest_store.get(spec.key).is_terminal for spec in specs.values())
    result = json.loads(output.read_text(encoding="utf-8"))
    assert result["traffic"]["request_count"] == 0
    assert result["profile_players"] == 1
    assert result["season_stats_players"] == 1
    # #1367: every published table carries a publication receipt — the
    # replay validator fails closed on a receipt-less table location.
    receipts = {
        receipt["table"]: receipt for receipt in result["publication_receipts"]
    }
    assert "sofascore_player_universe" in receipts
    assert receipts["sofascore_player_universe"]["rows"] == result[
        "universe_players"
    ]
    assert "sofascore_player_profile" in receipts
    assert "sofascore_player_season_stats" in receipts


def _player_records_for(player_id: str, *, broken: bool = False) -> dict:
    records = {}
    for endpoint in PLAYER_PATHS:
        payload = json.loads(PLAYER_FIXTURES[endpoint].read_bytes())
        if endpoint == "player_profile" and not broken:
            payload["player"]["id"] = int(player_id)
        records[f"{player_id}:{endpoint}"] = {
            "player_id": player_id,
            "endpoint": endpoint,
            "status": 200,
            "headers": {"content-type": "application/json"},
            # A broken profile names another player: the schema validator
            # records it as schema_error (the POR 504-profile case).
            "body": json.dumps(payload).encode("utf-8"),
        }
    return records


def _player_batch_runtime(tmp_path, player_ids, broken_id):
    runtime, transport = _runtime(tmp_path)
    specs = {
        (player_id, endpoint): build_player_spec(
            source_tournament_id=17,
            source_season_id=76986,
            target_id=player_id,
            endpoint=endpoint,
            freshness_key="fixture-week",
            paid_proxy=False,
        )
        for player_id in player_ids
        for endpoint in PLAYER_PATHS
    }
    records = {}
    for player_id in player_ids:
        records.update(
            _player_records_for(player_id, broken=player_id == broken_id)
        )
    ingest_prefetched_records(runtime, specs=specs, records=records)
    return runtime, transport, specs


def test_player_runner_journals_one_schema_error_and_publishes_the_league(
    tmp_path,
    monkeypatch,
):
    """#1352: one schema_error player no longer drops the league (POR, 504)."""
    from dags.scripts import run_sofascore_scraper as runner

    monkeypatch.setenv("SOFASCORE_PLAYER_FRESHNESS_KEY", "fixture-week")
    _patch_complete_season_player_universe(monkeypatch)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    player_ids = [str(30_000 + n) for n in range(25)]
    broken_id = player_ids[3]
    runtime, transport, specs = _player_batch_runtime(
        tmp_path, player_ids, broken_id
    )
    assert (
        runtime.manifest_store.get(specs[(broken_id, "player_profile")].key).status
        == ManifestStatus.SCHEMA_ERROR
    )
    scraper = _runner_player_scraper()
    scraper._resolve_player_ids_from_bronze.return_value = list(player_ids)
    saved = {}

    def save(**kwargs):
        saved[kwargs["table_name"]] = kwargs
        return "iceberg.bronze." + kwargs["table_name"]

    scraper.save_to_iceberg.side_effect = save
    output = tmp_path / "player-reject.json"

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=True,
        )

    result = json.loads(output.read_text(encoding="utf-8"))
    assert rc == 0, result["errors"]
    assert transport.calls == 0
    profiles = saved["sofascore_player_profile"]["df"]
    assert sorted(profiles["player_id"].astype(str)) == sorted(
        set(player_ids) - {broken_id}
    )
    journal = saved["sofascore_rejected_rows"]["df"]
    assert list(journal["reason_code"]) == ["schema_error"]
    assert list(journal["table_name"]) == ["bronze.sofascore_player_profile"]
    assert list(journal["natural_key"]) == [f"ENG-Premier League|2526|{broken_id}"]
    assert list(journal["phase"]) == ["players"]
    assert result["rejected_players"] == 1
    assert result["rejected_rows"] == {
        "bronze.sofascore_player_profile": {"schema_error": 1}
    }
    assert result["planned_endpoints"] == 50
    assert result["rejected_endpoints"] == 1
    assert result["endpoint_completeness"] == pytest.approx(0.98)
    # The broken record stays schema_error (a parser fix replays it from raw);
    # every other endpoint is finalized.
    for (player_id, endpoint), spec in specs.items():
        committed = runtime.manifest_store.get(spec.key)
        if (player_id, endpoint) == (broken_id, "player_profile"):
            assert committed.status == ManifestStatus.SCHEMA_ERROR
        else:
            assert committed.is_terminal


def test_live_player_runner_carries_a_schema_error_through_capture_live_specs(
    tmp_path,
    monkeypatch,
):
    """#1352 (Astra r1 #1): the live player path goes through the real
    ``capture_live_specs`` (retained raw, no lease) and still publishes the
    league with the broken record journaled."""
    from dags.scripts import run_sofascore_scraper as runner

    monkeypatch.setenv("SOFASCORE_PLAYER_FRESHNESS_KEY", "fixture-week")
    _patch_complete_season_player_universe(monkeypatch)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    player_ids = [str(30_000 + n) for n in range(25)]
    broken_id = player_ids[9]
    runtime, _, specs = _player_batch_runtime(tmp_path, player_ids, broken_id)
    # A new runner process: durable raw/manifest state, fresh engine metrics.
    transport = NoNetworkTransport()
    runtime = CaptureRuntime(
        SofaScoreCaptureEngine(
            raw_store=runtime.raw_store,
            manifest_store=runtime.manifest_store,
            transport=transport,
            run_id="live-player-run",
            task_id="player-capture",
            sink=DeferredCaptureSink(),
            rate_limiter=UnlimitedLimiter(),
            retry_policy=RetryPolicy(max_attempts=1),
            max_workers=2,
        ),
        runtime.manifest_store,
        runtime.raw_store,
    )
    scraper = _runner_player_scraper()
    scraper._resolve_player_ids_from_bronze.return_value = list(player_ids)
    saved = {}

    def save(**kwargs):
        saved[kwargs["table_name"]] = kwargs
        return "iceberg.bronze." + kwargs["table_name"]

    scraper.save_to_iceberg.side_effect = save
    output = tmp_path / "player-live-reject.json"

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=False,
        )

    result = json.loads(output.read_text(encoding="utf-8"))
    assert rc == 0, result["errors"]
    assert transport.calls == 0
    assert len(saved["sofascore_player_profile"]["df"]) == 24
    assert result["rejected_players"] == 1
    assert list(saved["sofascore_rejected_rows"]["df"]["natural_key"]) == [
        f"ENG-Premier League|2526|{broken_id}"
    ]


def test_signed_player_runner_carries_a_schema_error_through_capture_live_specs(
    tmp_path,
    monkeypatch,
):
    """#1352 (Astra r2 #3): the production branch — a signed player plan with
    allocations — reaches the real ``capture_live_specs`` with the tolerance
    flag; dropping the flag from that branch fails here."""
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore.workload_plan import (
        WorkloadAllocation,
        qualify_work_unit,
    )
    from scrapers.sofascore.workload_runtime import partition_key

    _patch_complete_season_player_universe(monkeypatch)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    player_ids = [str(30_000 + n) for n in range(25)]
    broken_id = player_ids[11]
    runtime, _, specs = _player_batch_runtime(tmp_path, player_ids, broken_id)
    transport = NoNetworkTransport()
    runtime = CaptureRuntime(
        SofaScoreCaptureEngine(
            raw_store=runtime.raw_store,
            manifest_store=runtime.manifest_store,
            transport=transport,
            run_id="scheduled__signed::players",
            task_id="player-capture",
            sink=DeferredCaptureSink(),
            rate_limiter=UnlimitedLimiter(),
            retry_policy=RetryPolicy(max_attempts=1),
            max_workers=2,
        ),
        runtime.manifest_store,
        runtime.raw_store,
    )
    partition = partition_key("ENG-Premier League", "2526")
    units = tuple(qualify_work_unit(partition, pid) for pid in player_ids)
    signed = SimpleNamespace(
        player_universe_ids=units,
        freshness_key=lambda scope: {
            "season": "fixture-season",
            "match": "final",
            "player": "fixture-week",
        }[scope],
    )
    allocation = WorkloadAllocation(
        allocation_id="alloc-" + "6" * 32,
        task_id="capture_player_batch_00000",
        scope="player",
        workload_class="player_batch_50",
        batch_index=0,
        units=units,
        budget_bytes=10_000,
    )
    scraper = _runner_player_scraper()
    scraper._resolve_player_ids_from_bronze.return_value = list(player_ids)
    saved = {}

    def save(**kwargs):
        saved[kwargs["table_name"]] = kwargs
        return "iceberg.bronze." + kwargs["table_name"]

    scraper.save_to_iceberg.side_effect = save
    output = tmp_path / "player-signed-reject.json"

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=signed,
            workload_allocations=(allocation,),
            offline_replay=False,
        )

    result = json.loads(output.read_text(encoding="utf-8"))
    assert rc == 0, result["errors"]
    assert transport.calls == 0
    assert len(saved["sofascore_player_profile"]["df"]) == 24
    assert result["rejected_players"] == 1


def test_player_runner_journals_a_target_mismatch_and_publishes_the_league(
    tmp_path,
    monkeypatch,
):
    """#1352: ``player row target mismatch`` is a record reject, not a league failure."""
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore import pipeline

    monkeypatch.setenv("SOFASCORE_PLAYER_FRESHNESS_KEY", "fixture-week")
    _patch_complete_season_player_universe(monkeypatch)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    player_ids = [str(30_000 + n) for n in range(25)]
    poisoned_id = player_ids[5]
    runtime, transport, specs = _player_batch_runtime(tmp_path, player_ids, None)
    real_replay = pipeline.replay_player_specs

    def poisoned_replay(capture_runtime, replay_specs):
        from scrapers.sofascore.capture_engine import ParsedDataset

        replayed = []
        for result in real_replay(capture_runtime, replay_specs):
            key = result.manifest.key
            if (key.target_id, key.endpoint) == (poisoned_id, "player_profile"):
                row = dict(result.datasets["player_profile"].rows[0])
                row["player_id"] = "99999"
                result = CaptureResult(
                    manifest=result.manifest,
                    datasets={"player_profile": ParsedDataset("player_profile", [row])},
                    raw=result.raw,
                )
            replayed.append(result)
        return replayed

    monkeypatch.setattr(pipeline, "replay_player_specs", poisoned_replay)
    scraper = _runner_player_scraper()
    scraper._resolve_player_ids_from_bronze.return_value = list(player_ids)
    saved = {}

    def save(**kwargs):
        saved[kwargs["table_name"]] = kwargs
        return "iceberg.bronze." + kwargs["table_name"]

    scraper.save_to_iceberg.side_effect = save
    output = tmp_path / "player-mismatch.json"

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=True,
        )

    result = json.loads(output.read_text(encoding="utf-8"))
    assert rc == 0, result["errors"]
    profiles = saved["sofascore_player_profile"]["df"]
    assert poisoned_id not in set(profiles["player_id"].astype(str))
    assert len(profiles) == 24
    journal = saved["sofascore_rejected_rows"]["df"]
    assert list(journal["reason_code"]) == ["schema_error"]
    assert "player row target mismatch" in journal.iloc[0]["reason"]
    assert result["rejected_players"] == 1
    held = runtime.manifest_store.get(specs[(poisoned_id, "player_profile")].key)
    assert held.status == ManifestStatus.SCHEMA_ERROR
    assert held.error_type == "RowRejected"


def _recording_writer_lock(monkeypatch, events, on_exit=lambda: None):
    """Replace the D5 bronze writer lock with one that records its span."""
    from scrapers.sofascore import writer_lock

    @contextmanager
    def fake_lock(environ=None, **_kwargs):
        events.append("lock:enter")
        try:
            yield True
        finally:
            on_exit()
            events.append("lock:exit")

    monkeypatch.setattr(writer_lock, "bronze_writer_lock", fake_lock)


def _recording_scraper(events):
    scraper = _runner_player_scraper()

    def save(**kwargs):
        events.append("save:" + kwargs["table_name"])
        return "iceberg.bronze." + kwargs["table_name"]

    scraper.save_to_iceberg.side_effect = save
    return scraper


def test_player_runner_merges_bronze_only_inside_the_writer_lock(
    tmp_path,
    monkeypatch,
):
    """D5: every Bronze MERGE of the player phase runs under the writer lock.

    The universe MERGE precedes the paid batch, so it takes its own lock span;
    the lock is never held across the network capture in between.
    """
    from dags.scripts import run_sofascore_scraper as runner

    monkeypatch.setenv("SOFASCORE_PLAYER_FRESHNESS_KEY", "fixture-week")
    _patch_complete_season_player_universe(monkeypatch)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    runtime, _ = _runtime(tmp_path)
    ingest_prefetched_records(
        runtime,
        specs={
            (PLAYER_ID, endpoint): _player_spec(
                endpoint, freshness_key="fixture-week"
            )
            for endpoint in PLAYER_PATHS
        },
        records={
            endpoint: _player_record(endpoint) for endpoint in PLAYER_PATHS
        },
    )
    events: list[str] = []
    _recording_writer_lock(monkeypatch, events)
    scraper = _recording_scraper(events)

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(tmp_path / "player-lock.json"),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=True,
        )

    assert rc == 0
    assert events == [
        "lock:enter",
        "save:sofascore_player_universe",
        "lock:exit",
        "lock:enter",
        "save:sofascore_player_profile",
        "save:sofascore_player_season_stats",
        "lock:exit",
    ]


def test_match_runner_merges_bronze_inside_the_writer_lock_and_finalizes_after(
    tmp_path,
    monkeypatch,
):
    """D5: one lock span covers all match-phase MERGEs; the manifest is not
    finalized under the lock (its own MERGE retries, and it must not extend
    the serialized window)."""
    from dags.scripts import run_sofascore_scraper as runner

    runtime, transport = _runtime(tmp_path)
    specs = {(EVENT_ID, endpoint): _spec(endpoint) for endpoint in EVENT_PATHS}
    ingest_prefetched_records(
        runtime,
        specs=specs,
        records={endpoint: _record(endpoint) for endpoint in EVENT_PATHS},
    )
    monkeypatch.setattr(
        runner,
        "_resolve_match_ids_from_bronze",
        lambda *args, **kwargs: [EVENT_ID],
    )
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    monkeypatch.setattr(
        runner,
        "_tournament_canonical_url",
        lambda *args: "https://www.sofascore.com/tournament/premier-league/17",
    )
    from dags.utils import sofascore_dq

    passed = SimpleNamespace(
        require=lambda: None,
        partition=lambda rows, **_kwargs: (list(rows), []),
        rejected_indices={},
    )
    for validator in (
        "validate_table_rows",
        "validate_lineup_semantics",
        "validate_event_participants",
        "validate_season_alignment",
    ):
        monkeypatch.setattr(sofascore_dq, validator, lambda *args, **kwargs: passed)
    events: list[str] = []
    terminal_at_lock_exit: list[bool] = []
    _recording_writer_lock(
        monkeypatch,
        events,
        on_exit=lambda: terminal_at_lock_exit.append(
            all(
                runtime.manifest_store.get(spec.key).is_terminal
                for spec in specs.values()
            )
        ),
    )
    scraper = _recording_scraper(events)

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(tmp_path / "match-lock.json"),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=True,
        )

    assert rc == 0
    assert transport.calls == 0
    saves = [event for event in events if event.startswith("save:")]
    assert saves
    assert events == ["lock:enter", *saves, "lock:exit"]
    assert saves[-1] == "save:sofascore_match_capture_status"
    assert terminal_at_lock_exit == [False]
    assert all(
        runtime.manifest_store.get(spec.key).is_terminal for spec in specs.values()
    )


def _event_records_for(
    match_id: str,
    *,
    away_gender: str = "M",
    home_gender: str = "M",
    incidents: bool = True,
    jersey_number=None,
    season_id=None,
    tournament_id=None,
) -> dict:
    records = {}
    for endpoint in EVENT_PATHS:
        body = FIXTURES[endpoint].read_bytes()
        if endpoint == "event":
            payload = json.loads(body)
            payload["event"]["id"] = int(match_id)
            payload["event"]["homeTeam"]["gender"] = home_gender
            payload["event"]["awayTeam"]["gender"] = away_gender
            if season_id is not None:
                payload["event"]["season"]["id"] = season_id
            if tournament_id is not None:
                # Live payloads nest it: event.tournament.uniqueTournament.id.
                payload["event"].pop("uniqueTournament", None)
                payload["event"]["tournament"] = {
                    "uniqueTournament": {"id": tournament_id}
                }
            body = json.dumps(payload).encode("utf-8")
        if endpoint == "lineups" and jersey_number is not None:
            payload = json.loads(body)
            payload["home"]["players"][0]["jerseyNumber"] = jersey_number
            body = json.dumps(payload).encode("utf-8")
        if endpoint == "incidents" and not incidents:
            body = b'{"incidents":[]}'

        records[f"{match_id}:{endpoint}"] = {
            "match_id": match_id,
            "endpoint": endpoint,
            "status": 200,
            "headers": {"content-type": "application/json"},
            "body": body,
        }
    return records


def _match_batch_runtime(
    tmp_path,
    match_ids,
    bad_match,
    *,
    women=False,
    incidents_only_bad=False,
    bad_gender=True,
    bad_jersey_number=None,
    good_jersey_number=None,
    bad_season_id=None,
    bad_tournament_id=None,
):
    runtime, transport = _runtime(tmp_path)
    specs = {
        (match_id, endpoint): _event_spec(match_id, endpoint)
        for match_id in match_ids
        for endpoint in EVENT_PATHS
    }
    records = {}
    for match_id in match_ids:
        bad = match_id == bad_match
        records.update(
            _event_records_for(
                match_id,
                away_gender="F" if bad and bad_gender else "M",
                home_gender="F" if bad and women else "M",
                incidents=bad or not incidents_only_bad,
                jersey_number=(
                    bad_jersey_number if bad else good_jersey_number
                ),
                season_id=bad_season_id if bad else None,
                tournament_id=bad_tournament_id if bad else None,
            )
        )
    ingest_prefetched_records(runtime, specs=specs, records=records)
    return runtime, transport, specs


def _run_match_pass(runtime, match_ids, output, monkeypatch, *, plan_factory=None):
    """One offline match pass over ``match_ids``; returns (rc, result, saves)."""
    from dags.scripts import run_sofascore_scraper as runner

    monkeypatch.setattr(
        runner,
        "_resolve_match_ids_from_bronze",
        lambda *args, **kwargs: list(match_ids),
    )
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    monkeypatch.setattr(
        runner,
        "_tournament_canonical_url",
        lambda *args: "https://www.sofascore.com/tournament/premier-league/17",
    )
    events: list[str] = []
    _recording_writer_lock(monkeypatch, events)
    saved = {}
    scraper = _runner_player_scraper()

    def add_metadata(frame, entity_type):
        frame = MetadataScraper._add_metadata(frame, entity_type)
        frame["_ingested_at"] = "2026-09-23T00:00:00Z"
        return frame

    scraper._add_metadata.side_effect = add_metadata

    def save(**kwargs):
        events.append("save:" + kwargs["table_name"])
        saved[kwargs["table_name"]] = kwargs
        return "iceberg.bronze." + kwargs["table_name"]

    scraper.save_to_iceberg.side_effect = save
    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=plan_factory(runtime) if plan_factory else None,
            offline_replay=plan_factory is None,
            **({"workload_allocations": ()} if plan_factory else {}),
        )
    result = json.loads(output.read_text(encoding="utf-8"))
    return rc, result, saved, events


def test_match_runner_rejects_one_bad_row_and_publishes_the_other_24_matches(
    tmp_path,
    monkeypatch,
):
    """#1352: one non-male participant no longer drops a 25-match batch.

    The bad row goes to the rejects journal, the other 24 matches reach
    Bronze and finalize, and the bad match stays nonterminal (schema_error)
    so the next pass replays it from raw with zero traffic.
    """
    match_ids = [str(20_000_000 + n) for n in range(25)]
    bad_match = match_ids[7]
    runtime, transport, specs = _match_batch_runtime(tmp_path, match_ids, bad_match)

    rc, result, saved, events = _run_match_pass(
        runtime, match_ids, tmp_path / "match-reject.json", monkeypatch
    )

    assert rc == 0, result["errors"]
    assert transport.calls == 0
    assert result["errors"] == []
    events_df = saved["sofascore_events"]["df"]
    assert sorted(events_df["match_id"].astype(str)) == sorted(
        set(match_ids) - {bad_match}
    )
    participants = saved["sofascore_event_participants"]["df"]
    assert bad_match not in set(participants["match_id"].astype(str))
    assert len(participants) == 48
    rejected = saved["sofascore_rejected_rows"]
    assert rejected["natural_keys"] == ["table_name", "natural_key", "run_id"]
    assert rejected["partition_cols"] == ["league", "season"]
    journal = rejected["df"]
    assert len(journal) == 1
    row = journal.iloc[0]
    assert row["table_name"] == "bronze.sofascore_event_participants"
    assert row["reason_code"] == "invalid_enum_value"
    assert row["run_id"] == "fixture-run"
    assert row["phase"] == "matches"
    assert json.loads(row["row_json"])["gender"] == "F"
    assert events[-2:] == ["save:sofascore_rejected_rows", "lock:exit"]
    assert result["rejected_rows"] == {
        "bronze.sofascore_event_participants": {"invalid_enum_value": 1}
    }
    assert result["rejected_endpoints"] == len(EVENT_PATHS)
    # Astra r3: honest completeness — rejects are journaled, not terminal.
    assert result["planned_endpoints"] == 125
    assert result["terminal_endpoints"] == 120
    assert result["endpoint_completeness"] == pytest.approx(0.96)
    assert result["traffic"]["endpoint_completeness"] == pytest.approx(0.96)
    for (match_id, _endpoint), spec in specs.items():
        committed = runtime.manifest_store.get(spec.key)
        if match_id == bad_match:
            assert committed.status == ManifestStatus.SCHEMA_ERROR
            assert committed.error_type == "RowRejected"
        else:
            assert committed.is_terminal
    assert result["matches_complete"] == 24
    # The held match is nonterminal, so the next pass replays only it.
    assert set(endpoint_resume_plan(runtime.manifest_store, specs.values())) == {
        bad_match
    }

    # Astra r1 #3: that quarantine replay is journaled again and stays green,
    # although nothing of the pass survives (no per-slice red loop).
    rc, again, saved, _ = _run_match_pass(
        runtime, [bad_match], tmp_path / "match-requarantine.json", monkeypatch
    )
    assert rc == 0, again["errors"]
    assert transport.calls == 0
    assert "sofascore_events" not in saved
    assert len(saved["sofascore_rejected_rows"]["df"]) == 1
    assert again["rejected_endpoints"] == len(EVENT_PATHS)
    assert again["terminal_endpoints"] == 0
    assert again["endpoint_completeness"] == 0.0
    for endpoint in EVENT_PATHS:
        held = runtime.manifest_store.get(specs[(bad_match, endpoint)].key)
        assert held.status == ManifestStatus.SCHEMA_ERROR
        assert held.error_type == "RowRejected"


def test_match_runner_holds_match_moved_to_another_season_and_publishes_the_rest(
    tmp_path,
    monkeypatch,
):
    """#1778: SofaScore moved one scheduled match to another season; the stale
    schedule row must not fail the whole season on every pass."""
    match_ids = [str(20_000_300 + n) for n in range(95)]
    bad_match = match_ids[42]
    runtime, transport, specs = _match_batch_runtime(
        tmp_path, match_ids, bad_match, bad_gender=False, bad_season_id=87177
    )

    rc, result, saved, _ = _run_match_pass(
        runtime, match_ids, tmp_path / "moved-season.json", monkeypatch
    )

    assert rc == 0, result["errors"]
    assert transport.calls == 0
    assert sorted(saved["sofascore_events"]["df"]["match_id"].astype(str)) == sorted(
        set(match_ids) - {bad_match}
    )
    journal = saved["sofascore_rejected_rows"]["df"]
    assert set(journal["reason_code"]) == {"season_mismatch"}
    assert set(journal["natural_key"]) == {f"76986|{bad_match}"}
    assert list(journal["table_name"]) == ["bronze.sofascore_events"]
    assert result["matches_complete"] == 94
    held = runtime.manifest_store.get(specs[(bad_match, "event")].key)
    assert held.status == ManifestStatus.SCHEMA_ERROR
    assert held.error_type == "RowRejected"

    # The held match replays alone from raw: journaled again, not red.
    rc, alone, saved, _ = _run_match_pass(
        runtime, [bad_match], tmp_path / "moved-alone.json", monkeypatch
    )
    assert rc == 0, alone["errors"]
    assert set(saved["sofascore_rejected_rows"]["df"]["reason_code"]) == {
        "season_mismatch"
    }


def test_signed_plan_replay_holds_a_moved_match_like_the_offline_pass(
    tmp_path, monkeypatch
):
    """#1778: production replays raw under a signed plan, not offline_replay."""
    match_ids = [str(20_000_500 + n) for n in range(25)]
    bad_match = match_ids[9]
    runtime, transport, specs = _match_batch_runtime(
        tmp_path, match_ids, bad_match, bad_gender=False, bad_season_id=87177
    )
    rc, result, saved, _ = _run_match_pass(
        runtime, match_ids, tmp_path / "moved-signed.json", monkeypatch,
        plan_factory=lambda rt: _unallocated_plan(rt),
    )
    assert rc == 0, result["errors"]
    assert transport.calls == 0
    assert len(saved["sofascore_events"]["df"]) == 24
    assert set(saved["sofascore_rejected_rows"]["df"]["reason_code"]) == {
        "season_mismatch"
    }
    assert (
        runtime.manifest_store.get(specs[(bad_match, "event")].key).error_type
        == "RowRejected"
    )


def test_match_runner_fresh_pass_with_no_aligned_match_stays_strictly_red(tmp_path, monkeypatch):
    bad_match = "20000400"
    runtime, _, _ = _match_batch_runtime(
        tmp_path, [bad_match], bad_match, bad_gender=False, bad_season_id=87177
    )
    rc, result, saved, _ = _run_match_pass(
        runtime, [bad_match], tmp_path / "moved-fresh.json", monkeypatch
    )
    assert rc == 1
    assert result["errors"][0].startswith("season_mismatch: 1 rows do not match")
    assert "sofascore_rejected_rows" not in saved


def test_match_runner_holds_a_pass_the_source_moved_to_another_tournament(
    tmp_path, monkeypatch
):
    """#1962: SofaScore merged a tournament into another one; every scheduled
    match now names the new tournament and season. The stale scope is held and
    journaled (the new tournament collects them), not red and not duplicated."""
    bad_match = "20000410"
    runtime, transport, specs = _match_batch_runtime(
        tmp_path, [bad_match], bad_match, bad_gender=False,
        bad_season_id=88974, bad_tournament_id=32089,
    )
    rc, result, saved, _ = _run_match_pass(
        runtime, [bad_match], tmp_path / "moved-tournament.json", monkeypatch
    )
    assert rc == 0, result["errors"]
    assert transport.calls == 0
    assert "sofascore_events" not in saved
    journal = saved["sofascore_rejected_rows"]["df"]
    assert set(journal["reason_code"]) == {"season_mismatch"}
    assert set(journal["natural_key"]) == {f"76986|{bad_match}"}
    assert "moved to tournament 32089" in journal["reason"].iloc[0]
    held = runtime.manifest_store.get(specs[(bad_match, "event")].key)
    assert held.error_type == "RowRejected"

    # The held replay stays green with zero traffic.
    rc, again, saved, _ = _run_match_pass(
        runtime, [bad_match], tmp_path / "moved-tournament-again.json", monkeypatch
    )
    assert rc == 0, again["errors"]
    assert transport.calls == 0
    assert "sofascore_events" not in saved
    assert "moved to tournament 32089" in (
        saved["sofascore_rejected_rows"]["df"]["reason"].iloc[0]
    )


def test_match_runner_wrong_season_of_the_same_tournament_stays_strictly_red(
    tmp_path, monkeypatch
):
    """#1962 keeps #1778: the payload names our tournament, so a foreign season
    for the whole pass is a wrong season in config, not a source move."""
    bad_match = "20000420"
    runtime, _, _ = _match_batch_runtime(
        tmp_path, [bad_match], bad_match, bad_gender=False,
        bad_season_id=87177, bad_tournament_id=17,
    )
    rc, result, saved, _ = _run_match_pass(
        runtime, [bad_match], tmp_path / "same-tournament.json", monkeypatch
    )
    assert rc == 1
    assert result["errors"][0].startswith("season_mismatch: 1 rows do not match")
    assert "sofascore_rejected_rows" not in saved


def test_match_runner_quarantines_fractional_jersey_and_publishes_integral_match(
    tmp_path,
    monkeypatch,
):
    good_match = "20000101"
    bad_match = "20000102"
    runtime, transport, specs = _match_batch_runtime(
        tmp_path,
        [good_match, bad_match],
        bad_match,
        bad_gender=False,
        bad_jersey_number=".34",
        good_jersey_number="34",
    )

    rc, result, saved, _ = _run_match_pass(
        runtime,
        [good_match, bad_match],
        tmp_path / "fractional-jersey.json",
        monkeypatch,
    )

    assert rc == 0, result["errors"]
    assert transport.calls == 0
    lineups = saved["sofascore_lineups"]["df"]
    assert bad_match not in set(lineups["match_id"].astype(str))
    assert set(lineups["match_id"].astype(str)) == {good_match}
    assert lineups.loc[lineups["jersey_number"].notna(), "jersey_number"].tolist() == [
        34.0
    ]
    rejected = saved["sofascore_rejected_rows"]["df"].iloc[0]
    assert rejected["reason_code"] == "physical_type_mismatch"
    assert json.loads(rejected["row_json"])["jersey_number"] == 0.34
    assert (
        runtime.manifest_store.get(specs[(bad_match, "lineups")].key).error_type
        == "RowRejected"
    )


def test_match_runner_fresh_all_rejected_is_red_once_then_quarantined(
    tmp_path,
    monkeypatch,
):
    """#1352: fresh data refused wholesale stays an honest red, but only once.

    The match is held before the red, so the next pass is a quarantine replay
    (journal, green) rather than a free red loop at zero traffic (lesson 101).
    """
    bad_match = "20000100"
    runtime, transport, specs = _match_batch_runtime(
        tmp_path, [bad_match], bad_match, women=True
    )

    rc, result, saved, _ = _run_match_pass(
        runtime, [bad_match], tmp_path / "fresh-red.json", monkeypatch
    )

    assert rc == 1
    assert result["errors"] == [
        "all 2 rows of bronze.sofascore_event_participants rejected: "
        "invalid_enum_value"
    ]
    assert saved == {}
    for endpoint in EVENT_PATHS:
        held = runtime.manifest_store.get(specs[(bad_match, endpoint)].key)
        assert held.status == ManifestStatus.SCHEMA_ERROR
        assert held.error_type == "RowRejected"

    rc, again, saved, _ = _run_match_pass(
        runtime, [bad_match], tmp_path / "then-journal.json", monkeypatch
    )
    assert rc == 0, again["errors"]
    assert transport.calls == 0
    assert list(saved["sofascore_rejected_rows"]["df"]["reason_code"]) == [
        "invalid_enum_value",
        "invalid_enum_value",
    ]


def test_match_runner_rejected_match_that_alone_had_a_table_keeps_the_batch(
    tmp_path,
    monkeypatch,
):
    """#1352 (Astra r2 #1): dropping the rejected match may empty a table only
    it filled (incidents); that is not "all rows rejected" — 24 + 1 stands."""
    match_ids = [str(20_000_200 + n) for n in range(25)]
    bad_match = match_ids[3]
    runtime, transport, specs = _match_batch_runtime(
        tmp_path, match_ids, bad_match, incidents_only_bad=True
    )

    rc, result, saved, _ = _run_match_pass(
        runtime, match_ids, tmp_path / "incidents-only-bad.json", monkeypatch
    )

    assert rc == 0, result["errors"]
    assert transport.calls == 0
    assert "sofascore_incidents" not in saved
    assert len(saved["sofascore_events"]["df"]) == 24
    assert len(saved["sofascore_rejected_rows"]["df"]) == 1
    held = runtime.manifest_store.get(specs[(bad_match, "incidents")].key)
    assert held.error_type == "RowRejected"


def _event_spec(match_id: str, endpoint: str):
    return build_event_spec(
        source_tournament_id=17,
        source_season_id=76986,
        target_id=match_id,
        endpoint=endpoint,
        freshness_key="final",
        paid_proxy=False,
    )


def _not_supported_manifest(spec, http_status=404):
    return EndpointManifest(
        key=spec.key,
        status=ManifestStatus.NOT_SUPPORTED,
        run_id="run",
        task_id="capture",
        attempts=1,
        row_count=0,
        http_status=http_status,
    )


def _retryable_manifest(spec):
    return EndpointManifest(
        key=spec.key,
        status=ManifestStatus.RETRYABLE_FAILURE,
        run_id="run",
        task_id="capture",
        attempts=1,
        row_count=0,
        http_status=503,
    )


def test_scope_probe_excludes_only_endpoints_every_sampled_match_lacks():
    """A2: SS-186 (787/1320 not_supported) — after the probe allocation the
    source is not asked for an endpoint it publishes for none of the sampled
    matches; ``event`` is never a candidate."""
    matches = ("1", "2", "3")
    store = InMemoryManifestStore()
    for match_id in matches:
        # lineups: 404 for all three -> excluded
        store.upsert(_not_supported_manifest(_event_spec(match_id, "lineups")))
        # event: 404 for all three too (hypothetically) -> still never excluded
        store.upsert(_not_supported_manifest(_event_spec(match_id, "event")))
        # incidents: not terminal -> not evidence
        store.upsert(_retryable_manifest(_event_spec(match_id, "incidents")))
    # statistics: 2 of 3 not_supported, one success -> published sometimes
    for match_id in matches[:2]:
        store.upsert(_not_supported_manifest(_event_spec(match_id, "statistics")))
    store.upsert(_successful_manifest(_event_spec("3", "statistics")))
    # shotmap: only two sampled matches terminal -> below min_matches
    for match_id in matches[:2]:
        store.upsert(_not_supported_manifest(_event_spec(match_id, "shotmap")))
    probe = [
        _event_spec(match_id, endpoint)
        for match_id in matches
        for endpoint in EVENT_PATHS
    ]

    excluded = scope_probe_exclusions(store, probe)

    assert excluded == frozenset({"lineups"})
    assert "event" not in excluded
    assert scope_probe_exclusions(store, probe, min_matches=2) == frozenset(
        {"lineups", "shotmap"}
    )


def test_scope_probe_needs_min_matches_of_evidence():
    store = InMemoryManifestStore()
    for match_id in ("1", "2"):
        store.upsert(_not_supported_manifest(_event_spec(match_id, "lineups")))
    probe = [_event_spec(match_id, "lineups") for match_id in ("1", "2", "3")]

    assert scope_probe_exclusions(store, probe) == frozenset()


def test_apply_endpoint_exclusions_marks_only_excluded_endpoints_unsupported(
    tmp_path,
):
    raw_store = _runtime(tmp_path)[0].raw_store
    specs = [_event_spec("7", endpoint) for endpoint in EVENT_PATHS]

    applied = apply_endpoint_exclusions(
        specs, frozenset({"lineups"}), raw_store=raw_store
    )

    assert [spec.key for spec in applied] == [spec.key for spec in specs]
    by_endpoint = {spec.key.endpoint: spec for spec in applied}
    assert by_endpoint["lineups"].supported is False
    assert "scope probe" in by_endpoint["lineups"].unsupported_reason
    assert "lineups" in by_endpoint["lineups"].unsupported_reason
    for endpoint in ("event", "statistics", "shotmap", "incidents"):
        assert by_endpoint[endpoint] is specs[list(EVENT_PATHS).index(endpoint)]
    assert apply_endpoint_exclusions(specs, frozenset(), raw_store=raw_store) == specs


def test_exclusion_spares_a_spec_whose_2xx_raw_is_still_unmaterialized(tmp_path):
    """Sol r2 #1: a nonterminal DeferredMaterialization (raw 200 saved, Bronze
    MERGE interrupted) keeps its raw evidence — the scope probe must not
    overwrite it with a synthetic not_supported.  Only a spec without usable
    raw is excluded."""
    from scrapers.sofascore.live_capture import capture_live_specs

    runtime, transport = _runtime(tmp_path)
    with_raw = _event_spec(EVENT_ID, "lineups")
    without_raw = _event_spec("14023926", "lineups")
    body = FIXTURES["lineups"].read_bytes()
    runtime.raw_store.store_bytes(
        with_raw.raw_target, body, request_url=with_raw.url, http_status=200
    )
    runtime.manifest_store.upsert(
        EndpointManifest(
            key=with_raw.key,
            status=ManifestStatus.RETRYABLE_FAILURE,
            run_id="run",
            task_id="capture",
            attempts=1,
            row_count=0,
            http_status=200,
            error_type="DeferredMaterialization",
        )
    )

    applied = apply_endpoint_exclusions(
        [with_raw, without_raw], frozenset({"lineups"}), raw_store=runtime.raw_store
    )

    assert [spec.supported for spec in applied] == [True, False]
    assert applied[0] is with_raw

    results, traffic = capture_live_specs(
        runtime,
        applied,
        canonical_url="https://www.sofascore.com/tournament/premier-league/17",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("replayable raw opened a lease")
        ),
    )

    assert transport.calls == 0
    assert traffic["request_count"] == 0
    materialized, excluded = results
    assert materialized.manifest.error_type == "DeferredMaterialization"
    assert materialized.raw is not None
    assert materialized.raw.content_hash == hashlib.sha256(body).hexdigest()
    assert materialized.manifest.row_count > 0
    finalize_materialized_results(runtime, [materialized])
    assert runtime.manifest_store.get(with_raw.key).status == ManifestStatus.SUCCESS
    assert excluded.manifest.status == ManifestStatus.NOT_SUPPORTED
    assert "scope probe" in excluded.manifest.error_message


def test_excluded_endpoint_is_recorded_not_supported_without_transport(tmp_path):
    from scrapers.sofascore.live_capture import capture_live_specs

    runtime, transport = _runtime(tmp_path)
    [excluded] = apply_endpoint_exclusions(
        [_event_spec(EVENT_ID, "lineups")],
        frozenset({"lineups"}),
        raw_store=runtime.raw_store,
    )

    results, traffic = capture_live_specs(
        runtime,
        [excluded],
        canonical_url="https://www.sofascore.com/tournament/premier-league/17",
        scope="ENG-Premier League:2526",
        entity="match_capture",
        transport_factory=lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("excluded endpoint opened a lease")
        ),
    )

    assert transport.calls == 0
    assert traffic["request_count"] == 0
    [result] = results
    assert result.manifest.status == ManifestStatus.NOT_SUPPORTED
    assert result.manifest.http_status is None
    assert "scope probe" in result.manifest.error_message
    assert runtime.manifest_store.get(excluded.key).is_terminal


# Three probe matches (``min_matches``) in the first allocation, one in the next.
PROBE_MATCH_IDS = (EVENT_ID, "14023926", "14023927")
SECOND_MATCH_IDS = ("14023928",)


def _two_allocation_plan(runtime):
    from scrapers.sofascore.workload_plan import qualify_work_unit
    from scrapers.sofascore.workload_runtime import partition_key

    key = partition_key("ENG-Premier League", "2526")
    allocations = tuple(
        WorkloadAllocation(
            allocation_id=f"alloc-{index}" + str(index) * 27,
            task_id=f"capture_match_batch_{index}",
            scope="match",
            workload_class="match_batch_25",
            batch_index=index,
            units=tuple(qualify_work_unit(key, match_id) for match_id in ids),
            budget_bytes=10_000,
        )
        for index, ids in enumerate((PROBE_MATCH_IDS, SECOND_MATCH_IDS))
    )
    plan = _signed_plan(
        artifact_id="a" * 64,
        dag_id="dag_ingest_sofascore",
        run_id=runtime.engine.run_id,
        player_universe_ids=(),
        allocations=allocations,
        control_token="c" * 32,
    )
    return plan, allocations


def _patch_match_runner_environment(monkeypatch, runner, match_ids):
    monkeypatch.setattr(
        runner, "_resolve_match_ids_from_bronze", lambda *args, **kwargs: match_ids
    )
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    monkeypatch.setattr(
        runner,
        "_tournament_canonical_url",
        lambda *args: "https://www.sofascore.com/tournament/premier-league/17",
    )
    from dags.utils import sofascore_dq

    passed = SimpleNamespace(
        require=lambda: None,
        partition=lambda rows, **_kwargs: (list(rows), []),
        rejected_indices={},
    )
    for validator in (
        "validate_table_rows",
        "validate_lineup_semantics",
        "validate_event_participants",
        "validate_season_alignment",
    ):
        monkeypatch.setattr(sofascore_dq, validator, lambda *args, **kwargs: passed)


def test_match_runner_keeps_unobserved_endpoints_after_an_all_404_first_allocation(
    tmp_path, monkeypatch
):
    """Three early 404s cannot synthesize unsupported on later matches."""
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore import live_capture
    from scrapers.sofascore.live_capture import _zero_traffic

    match_ids = [*PROBE_MATCH_IDS, *SECOND_MATCH_IDS]
    runtime, transport = _runtime(tmp_path)
    plan, allocations = _two_allocation_plan(runtime)
    _patch_match_runner_environment(monkeypatch, runner, match_ids)
    seen: list[list[tuple[str, str, bool]]] = []

    def source_without_lineups(runtime, specs, **kwargs):
        # The stand-in source answers 404 to every endpoint but ``event``.
        seen.append([(s.key.target_id, s.key.endpoint, s.supported) for s in specs])
        results = []
        for spec in specs:
            if not spec.supported:
                results.append(runtime.engine.capture(spec))
                continue
            if spec.key.endpoint == "event":
                manifest = _successful_manifest(spec)
            else:
                manifest = _not_supported_manifest(spec)
            runtime.manifest_store.upsert(manifest)
            results.append(CaptureResult(manifest=manifest, network_used=True))
        return results, _zero_traffic()

    monkeypatch.setattr(live_capture, "capture_live_specs", source_without_lineups)
    output = tmp_path / "match-probe.json"

    with patch(
        "scrapers.sofascore.SofaScoreScraper", return_value=_runner_player_scraper()
    ):
        rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=plan,
            workload_allocations=allocations,
            offline_replay=False,
        )

    assert rc == 0
    assert transport.calls == 0
    assert len(seen) == 2
    # Probe: the full set, everything supported.
    assert seen[0] == [
        (match_id, endpoint, True)
        for match_id in PROBE_MATCH_IDS
        for endpoint in EVENT_PATHS
    ]
    # Later allocation keeps the full endpoint set; no synthetic exclusion.
    assert seen[1] == [
        (match_id, endpoint, True)
        for match_id in SECOND_MATCH_IDS
        for endpoint in EVENT_PATHS
    ]
    result = json.loads(output.read_text(encoding="utf-8"))
    assert "excluded_endpoints" not in result
    for endpoint in EVENT_PATHS:
        record = runtime.manifest_store.get(
            _event_spec(SECOND_MATCH_IDS[0], endpoint).key
        )
        assert record.is_terminal
        if endpoint != "event":
            assert record.status == ManifestStatus.NOT_SUPPORTED
            assert not (record.error_message or "").startswith("scope probe:")


def _event_only_source(seen, clock=None, step=0, paid_bytes=0):
    """A stand-in source: ``event`` answers, every other endpoint is 404."""

    from scrapers.sofascore.live_capture import _zero_traffic

    def source(runtime, specs, **kwargs):
        seen.append(sorted({spec.key.target_id for spec in specs}))
        results = []
        for spec in specs:
            if not spec.supported:
                results.append(runtime.engine.capture(spec))
                continue
            if spec.key.endpoint == "event":
                manifest = _successful_manifest(spec)
            else:
                manifest = _not_supported_manifest(spec)
            runtime.manifest_store.upsert(manifest)
            results.append(CaptureResult(manifest=manifest, network_used=True))
        if clock is not None:
            clock["now"] += step
        traffic = _zero_traffic()
        traffic["paid_proxy_bytes"] = paid_bytes
        return results, traffic

    return source


def _run_two_allocation_scope(tmp_path, monkeypatch, *, allocations=None, env=None,
                              clock=None, step=0, paid_bytes=0, before=None):
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore import live_capture

    for name in (
        "SOFASCORE_SCOPE_DEADLINE_EPOCH", "SOFASCORE_SCOPE_BYTE_CAP",
        "SOFASCORE_SCOPE_MAX_MATCHES", "SOFASCORE_REFRESH_SECONDS_PER_MATCH",
    ):
        monkeypatch.delenv(name, raising=False)
    for name, value in (env or {}).items():
        monkeypatch.setenv(name, value)
    if clock is not None:
        import time as real_time

        monkeypatch.setattr(
            runner,
            "time",
            SimpleNamespace(time=lambda: clock["now"], monotonic=real_time.monotonic),
        )
    match_ids = [*PROBE_MATCH_IDS, *SECOND_MATCH_IDS]
    runtime, transport = _runtime(tmp_path)
    if before is not None:
        before(runtime)
    plan, planned = _two_allocation_plan(runtime)
    _patch_match_runner_environment(monkeypatch, runner, match_ids)
    seen: list[list[str]] = []
    monkeypatch.setattr(
        live_capture,
        "capture_live_specs",
        _event_only_source(seen, clock, step, paid_bytes),
    )
    output = tmp_path / "match-partial.json"
    with patch(
        "scrapers.sofascore.SofaScoreScraper", return_value=_runner_player_scraper()
    ):
        rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=plan,
            workload_allocations=planned if allocations is None else allocations(planned),
            offline_replay=False,
        )
    return rc, json.loads(output.read_text(encoding="utf-8")), runtime, seen


def test_match_runner_stops_before_its_deadline_and_reports_partial(
    tmp_path, monkeypatch
):
    """#1358: the next allocation would not end 5 min before the task's
    timeout, so it is left for the next run; what was captured is committed
    and the manifest flushed, and the result says ``partial``."""
    clock = {"now": 1_000.0}
    # The probe allocation (3 matches x 25 s) fits; the source then takes
    # 400 s, and the second allocation would end past deadline - 300 s.
    rc, result, runtime, seen = _run_two_allocation_scope(
        tmp_path, monkeypatch,
        env={"SOFASCORE_SCOPE_DEADLINE_EPOCH": str(1_000 + 300 + 400)},
        clock=clock, step=400,
    )

    assert rc == 0
    assert result["errors"] == []
    assert seen == [sorted(PROBE_MATCH_IDS)]
    assert result["partial"]["remaining_matches"] == 1
    assert result["partial"]["stop_reason"] == "time_budget"
    assert result["partial"]["bytes"] == 0
    assert "elapsed_s" in result["partial"]
    # The captured matches are closed in the durable manifest ...
    for match_id in PROBE_MATCH_IDS:
        assert runtime.manifest_store.get(
            _event_spec(match_id, "event").key
        ).is_terminal
    # ... and the deferred one was not touched at all.
    assert runtime.manifest_store.get(
        _event_spec(SECOND_MATCH_IDS[0], "event").key
    ) is None
    assert result["capture_status_rows"] == len(PROBE_MATCH_IDS)


def test_capture_stop_reason_reads_the_byte_cap_and_the_deadline():
    from dags.scripts import run_sofascore_scraper as runner

    bytes_only = runner._scope_capture_limits({
        "SOFASCORE_SCOPE_BYTE_CAP": "1000",
        "SOFASCORE_SCOPE_MAX_MATCHES": "10",
    })
    # The next allocation is charged at 100 B per match before it starts.
    assert runner._capture_stop_reason(bytes_only, 0, 10, now=0) is None
    assert runner._capture_stop_reason(bytes_only, 900, 1, now=0) is None
    assert runner._capture_stop_reason(bytes_only, 901, 1, now=0) == "byte_cap"
    assert runner._capture_stop_reason(bytes_only, 999, 25, now=0) == "byte_cap"
    # The byte ceiling is spent: no further allocation.
    assert runner._capture_stop_reason(bytes_only, 1_000, 1, now=0) == "byte_cap"

    limits = runner._scope_capture_limits({
        "SOFASCORE_SCOPE_DEADLINE_EPOCH": "5000",
        "SOFASCORE_REFRESH_SECONDS_PER_MATCH": "25",
    })
    # 25 matches x 25 s, at twice their estimate, must end 300 s before the
    # deadline: an allocation is not interrupted once it runs.
    assert runner._capture_stop_reason(limits, 0, 25, now=5000 - 300 - 1250) is None
    assert runner._capture_stop_reason(limits, 0, 25, now=5000 - 300 - 1249) == (
        "time_budget"
    )
    # Outside the refresh lane there is no ceiling at all.
    assert runner._capture_stop_reason(
        runner._scope_capture_limits({}), 10**12, 10**6, now=10**12
    ) is None


def test_match_runner_with_no_room_left_captures_nothing_and_stays_green(
    tmp_path, monkeypatch
):
    clock = {"now": 1_000.0}
    rc, result, _runtime_, seen = _run_two_allocation_scope(
        tmp_path, monkeypatch,
        env={"SOFASCORE_SCOPE_DEADLINE_EPOCH": "1100"},
        clock=clock,
    )

    assert rc == 0
    assert seen == []
    assert result["partial"]["remaining_matches"] == 4
    assert result["partial"]["stop_reason"] == "time_budget"
    assert result["errors"] == []


def test_match_runner_leaves_targets_cut_by_the_match_cap_for_the_next_run(
    tmp_path, monkeypatch
):
    """The signed plan was cut to SOFASCORE_SCOPE_MAX_MATCHES: the unallocated
    match with no raw is the next run's, not a planner-dropped partition."""
    rc, result, _runtime_, seen = _run_two_allocation_scope(
        tmp_path, monkeypatch,
        env={"SOFASCORE_SCOPE_MAX_MATCHES": "3"},
        allocations=lambda planned: planned[:1],
    )

    assert rc == 0
    assert seen == [sorted(PROBE_MATCH_IDS)]
    assert result["partial"]["stop_reason"] == "match_cap"
    assert result["partial"]["remaining_matches"] == 1


def test_match_runner_defers_a_cut_target_whose_raw_cannot_be_replayed(
    tmp_path, monkeypatch
):
    """Astra #1358 finding 1: the match outside the slice has a saved 429 —
    an offline replay would raise before the MERGE of what was captured, so
    it is deferred like a match without raw."""

    def _save_429(runtime):
        for endpoint in ("event", "lineups", "statistics", "shotmap", "incidents"):
            spec = _event_spec(SECOND_MATCH_IDS[0], endpoint)
            runtime.raw_store.store_bytes(
                spec.raw_target, b'{"error": "rate"}', request_url=spec.url,
                http_status=429,
            )

    rc, result, runtime, seen = _run_two_allocation_scope(
        tmp_path, monkeypatch,
        env={"SOFASCORE_SCOPE_MAX_MATCHES": "3"},
        allocations=lambda planned: planned[:1],
        before=_save_429,
    )

    assert rc == 0
    assert result["errors"] == []
    assert seen == [sorted(PROBE_MATCH_IDS)]
    assert result["partial"]["stop_reason"] == "match_cap"
    assert result["partial"]["remaining_matches"] == 1
    assert result["capture_status_rows"] == len(PROBE_MATCH_IDS)


def test_replay_would_hit_only_on_answers_the_engine_replays(tmp_path):
    from dags.scripts import run_sofascore_scraper as runner

    runtime, _transport = _runtime(tmp_path)
    for status, hit in ((200, True), (404, True), (429, False), (503, False)):
        spec = _event_spec(f"9{status}", "event")
        runtime.raw_store.store_bytes(
            spec.raw_target, b"{}", request_url=spec.url, http_status=status
        )
        assert runner._replay_would_hit(runtime, spec) is hit, status
    assert runner._replay_would_hit(runtime, _event_spec("9999", "event")) is False


def test_match_runner_without_the_refresh_ceilings_is_unchanged(
    tmp_path, monkeypatch
):
    rc, result, _runtime_, seen = _run_two_allocation_scope(tmp_path, monkeypatch)

    assert rc == 0
    assert "partial" not in result
    assert len(seen) == 2


def test_match_runner_terminal_first_allocation_does_not_exclude_later_lineups(
    tmp_path, monkeypatch
):
    """Saved early404s skip exact keys and cannot suppress later lineups."""
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore import live_capture
    from scrapers.sofascore.live_capture import _zero_traffic

    runtime, transport = _runtime(tmp_path)
    plan, allocations = _two_allocation_plan(runtime)
    _patch_match_runner_environment(
        monkeypatch, runner, [*PROBE_MATCH_IDS, *SECOND_MATCH_IDS]
    )
    # The first try already made the probe allocation terminal: lineups 404
    # for all three matches, everything else captured.
    for match_id in PROBE_MATCH_IDS:
        for endpoint in EVENT_PATHS:
            spec = _event_spec(match_id, endpoint)
            runtime.manifest_store.upsert(
                _not_supported_manifest(spec)
                if endpoint == "lineups"
                else _successful_manifest(spec)
            )
    seen: list[list[tuple[str, str, bool]]] = []

    def source(runtime, specs, **kwargs):
        seen.append([(s.key.target_id, s.key.endpoint, s.supported) for s in specs])
        results = []
        for spec in specs:
            if not spec.supported:
                results.append(runtime.engine.capture(spec))
                continue
            manifest = _successful_manifest(spec)
            runtime.manifest_store.upsert(manifest)
            results.append(CaptureResult(manifest=manifest, network_used=True))
        return results, _zero_traffic()

    monkeypatch.setattr(live_capture, "capture_live_specs", source)
    output = tmp_path / "match-probe-retry.json"

    with patch(
        "scrapers.sofascore.SofaScoreScraper", return_value=_runner_player_scraper()
    ):
        rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=plan,
            workload_allocations=allocations,
            offline_replay=False,
        )

    assert rc == 0
    assert transport.calls == 0
    # Nothing live in the probe allocation: the source is asked once, for the
    # second allocation, including lineups that were never observed.
    assert seen == [
        [
            (match_id, endpoint, True)
            for match_id in SECOND_MATCH_IDS
            for endpoint in EVENT_PATHS
        ]
    ]
    result = json.loads(output.read_text(encoding="utf-8"))
    assert "excluded_endpoints" not in result
    record = runtime.manifest_store.get(_event_spec(SECOND_MATCH_IDS[0], "lineups").key)
    assert record.status == ManifestStatus.SUCCESS


def test_match_runner_repair_never_applies_the_scope_probe(tmp_path, monkeypatch):
    """A2: ``--force-replace`` re-captures 404s (#1039) — no exclusions."""
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore import live_capture
    from scrapers.sofascore.live_capture import _zero_traffic

    runtime, _ = _runtime(tmp_path)
    plan, allocations = _two_allocation_plan(runtime)
    _patch_match_runner_environment(
        monkeypatch, runner, [*PROBE_MATCH_IDS, *SECOND_MATCH_IDS]
    )
    seen: list[list[bool]] = []

    def all_not_supported(runtime, specs, **kwargs):
        seen.append([spec.supported for spec in specs])
        results = []
        for spec in specs:
            manifest = _not_supported_manifest(spec)
            runtime.manifest_store.upsert(manifest)
            results.append(CaptureResult(manifest=manifest, network_used=True))
        return results, _zero_traffic()

    monkeypatch.setattr(live_capture, "capture_live_specs", all_not_supported)
    output = tmp_path / "match-repair.json"

    with patch(
        "scrapers.sofascore.SofaScoreScraper", return_value=_runner_player_scraper()
    ):
        rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=plan,
            workload_allocations=allocations,
            force_replace=True,
            offline_replay=False,
        )

    assert rc == 0
    assert seen == [
        [True] * (len(EVENT_PATHS) * len(ids))
        for ids in (PROBE_MATCH_IDS, SECOND_MATCH_IDS)
    ]
    result = json.loads(output.read_text(encoding="utf-8"))
    assert "excluded_endpoints" not in result


def _unallocated_plan(runtime):
    return _signed_plan(
        artifact_id="a" * 64,
        dag_id="dag_ingest_sofascore",
        run_id=runtime.engine.run_id,
        player_universe_ids=(),
        allocations=(),
        control_token="c" * 32,
    )


def _run_match_capture_under_plan(tmp_path, runtime, plan, **kwargs):
    from dags.scripts import run_sofascore_scraper as runner

    output = tmp_path / "match-plan.json"
    with patch(
        "scrapers.sofascore.SofaScoreScraper", return_value=_runner_player_scraper()
    ):
        rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=plan,
            workload_allocations=(),
            offline_replay=False,
            **kwargs,
        )
    return rc, json.loads(output.read_text(encoding="utf-8"))


def test_match_runner_names_a_partition_the_planner_dropped(tmp_path, monkeypatch):
    """C5: a signed plan with no allocation for this partition and pending
    endpoints without raw is a league the planner dropped (C4 isolation) —
    say so instead of an OfflineReplayMiss on the first spec."""
    from dags.scripts import run_sofascore_scraper as runner

    runtime, transport = _runtime(tmp_path)
    _patch_match_runner_environment(monkeypatch, runner, [EVENT_ID])

    rc, result = _run_match_capture_under_plan(
        tmp_path, runtime, _unallocated_plan(runtime)
    )

    assert rc == 1
    assert transport.calls == 0
    [error] = result["errors"]
    assert "partition was dropped by the planner" in error
    assert "prepare_sofascore_target_plan" in error
    assert "no successful raw payload" not in error


def test_match_runner_still_replays_unallocated_targets_from_raw(
    tmp_path, monkeypatch
):
    """C5 must not touch the legitimate case: pending endpoints whose raw is
    retained are local replay hits even without an allocation."""
    from dags.scripts import run_sofascore_scraper as runner

    runtime, transport = _runtime(tmp_path)
    ingest_prefetched_records(
        runtime,
        specs={(EVENT_ID, endpoint): _spec(endpoint) for endpoint in EVENT_PATHS},
        records={endpoint: _record(endpoint) for endpoint in EVENT_PATHS},
    )
    _patch_match_runner_environment(monkeypatch, runner, [EVENT_ID])

    rc, result = _run_match_capture_under_plan(
        tmp_path, runtime, _unallocated_plan(runtime)
    )

    assert rc == 0
    assert result["errors"] == []
    assert transport.calls == 0
    assert all(
        runtime.manifest_store.get(_spec(endpoint).key).is_terminal
        for endpoint in EVENT_PATHS
    )


SCOPE_FIXTURE_ROOT = FIXTURE_ROOT / "sofascore_scope_767_69577"
SCOPE_TOURNAMENT_ID = 767
SCOPE_SEASON_ID = 69577
SCOPE_MATCH_IDS = ("13198314", "13198315", "13443984")


def _load_lineup_less_scope(tmp_path, runtime, monkeypatch, runner):
    """Real raw + long manifest of tournament 767 / season 69577 (#1260).

    Production state of a lower-league scope: event/incidents answered 200 and
    wait deferred for the Bronze MERGE, lineups/shotmap (and statistics on two
    of three matches) are terminally 404. Endpoint resume hands a repeat pass
    only the deferred endpoints.
    """
    import shutil

    raw_root = tmp_path / "raw"
    for name in ("targets", "blobs"):
        shutil.copytree(
            SCOPE_FIXTURE_ROOT / name, raw_root / name, dirs_exist_ok=True
        )
    records = [
        EndpointManifest.from_dict(payload)
        for payload in json.loads(
            (SCOPE_FIXTURE_ROOT / "manifest.json").read_text(encoding="utf-8")
        )
    ]
    for record in records:
        runtime.manifest_store.upsert(record)
    _patch_match_runner_environment(monkeypatch, runner, list(SCOPE_MATCH_IDS))
    monkeypatch.setattr(
        runner,
        "_source_context",
        lambda *args: (SCOPE_TOURNAMENT_ID, SCOPE_SEASON_ID),
    )
    return records


def test_match_runner_closes_lineup_less_scope_from_replayed_raw(
    tmp_path, monkeypatch
):
    """#1260: a scope whose lineups are 404 must close from replayed raw.

    The resume plan carries only the deferred endpoints, so the terminality
    guard may not judge the match by this pass alone — the endpoints closed in
    an earlier pass are still terminal in the long manifest."""
    from dags.scripts import run_sofascore_scraper as runner

    runtime, transport = _runtime(tmp_path)
    records = _load_lineup_less_scope(tmp_path, runtime, monkeypatch, runner)
    deferred = [record for record in records if not record.is_terminal]

    rc, result = _run_match_capture_under_plan(
        tmp_path, runtime, _unallocated_plan(runtime)
    )

    assert rc == 0
    assert result["errors"] == []
    assert transport.calls == 0
    assert result["traffic"]["request_count"] == 0
    assert result["capture_status_rows"] == 3
    assert result["matches_complete"] == 3
    assert "iceberg.bronze.sofascore_events" in result["tables"]
    assert "iceberg.bronze.sofascore_incidents" in result["tables"]
    assert all(
        runtime.manifest_store.get(record.key).is_terminal for record in records
    )
    assert result["traffic"]["status_counts"] == {
        "success": len(deferred),
        "legitimate_empty": 0,
        "not_supported": 0,
        "retryable_failure": 0,
        "schema_error": 0,
    }
    assert "status_counts_stage" not in result["traffic"]


def test_match_runner_lineup_less_scope_does_not_loop(tmp_path, monkeypatch):
    """#1260: once the scope is closed the next pass has nothing to resume."""
    from dags.scripts import run_sofascore_scraper as runner

    runtime, transport = _runtime(tmp_path)
    _load_lineup_less_scope(tmp_path, runtime, monkeypatch, runner)

    rc, _ = _run_match_capture_under_plan(
        tmp_path, runtime, _unallocated_plan(runtime)
    )
    assert rc == 0

    rc, second = _run_match_capture_under_plan(
        tmp_path, runtime, _unallocated_plan(runtime)
    )

    assert rc == 0
    assert transport.calls == 0
    assert second["matches_total"] == 3
    assert second["matches_skipped_existing"] == 3
    assert second["traffic"]["request_count"] == 0
    assert second["traffic"].get("endpoints", 0) == 0


def test_match_runner_still_refuses_a_genuinely_nonterminal_endpoint(
    tmp_path, monkeypatch
):
    """#1260 must not weaken the guard: a live 429 keeps the match nonterminal
    and the refusal now names the endpoint states that caused it."""
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore import live_capture
    from scrapers.sofascore.live_capture import _zero_traffic

    match_ids = [*PROBE_MATCH_IDS, *SECOND_MATCH_IDS]
    runtime, transport = _runtime(tmp_path)
    plan, allocations = _two_allocation_plan(runtime)
    _patch_match_runner_environment(monkeypatch, runner, match_ids)

    def source_rate_limited_on_statistics(runtime, specs, **kwargs):
        results = []
        for spec in specs:
            if spec.key.endpoint == "statistics":
                manifest = EndpointManifest(
                    key=spec.key,
                    status=ManifestStatus.RETRYABLE_FAILURE,
                    run_id="run",
                    task_id="capture",
                    attempts=1,
                    row_count=0,
                    http_status=429,
                )
            else:
                manifest = _successful_manifest(spec)
            runtime.manifest_store.upsert(manifest)
            results.append(CaptureResult(manifest=manifest, network_used=True))
        return results, _zero_traffic()

    monkeypatch.setattr(
        live_capture, "capture_live_specs", source_rate_limited_on_statistics
    )
    output = tmp_path / "match-429.json"

    with patch(
        "scrapers.sofascore.SofaScoreScraper", return_value=_runner_player_scraper()
    ):
        rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=plan,
            workload_allocations=allocations,
            offline_replay=False,
        )

    result = json.loads(output.read_text(encoding="utf-8"))
    assert rc == 1
    assert transport.calls == 0
    [error] = result["errors"]
    assert error.startswith("match capture has nonterminal endpoint states")
    assert "statistics=rate_limited" in error
    assert result["traffic"]["status_counts_stage"] == "pre_finalize"

def test_player_runner_manifest_noop_is_exact_zero_traffic_before_browser(
    tmp_path,
    monkeypatch,
):
    from dags.scripts import run_sofascore_scraper as runner

    monkeypatch.setenv("SOFASCORE_PLAYER_FRESHNESS_KEY", "fixture-week")
    _patch_complete_season_player_universe(monkeypatch)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    runtime, transport = _runtime(tmp_path, sink=SuccessSink())
    specs = [
        _player_spec(endpoint, freshness_key="fixture-week")
        for endpoint in PLAYER_PATHS
    ]
    for spec in specs:
        runtime.manifest_store.upsert(
            EndpointManifest(
                key=spec.key,
                status=ManifestStatus.SUCCESS,
                run_id="earlier-run",
                task_id="player-capture",
                attempts=1,
                row_count=1,
                http_status=200,
                raw_content_hash="a" * 64,
                raw_blob_key=f"blobs/{spec.key.endpoint}.json.gz",
            )
        )
    scraper = _runner_player_scraper()
    output = tmp_path / "player-noop.json"

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=False,
        )

    assert rc == 0
    assert transport.calls == 0
    # The complete universe is an idempotent local MERGE performed before any
    # player batch; no profile/stat write or paid lease is opened on this no-op.
    assert scraper.save_to_iceberg.call_count == 1
    assert (
        scraper.save_to_iceberg.call_args.kwargs["table_name"]
        == "sofascore_player_universe"
    )
    result = json.loads(output.read_text(encoding="utf-8"))
    # #1357: Trino round-trips of the process; the count is process-wide.
    assert set(result["traffic"].pop("trino_queries")) == {"select", "merge", "other"}
    assert result["traffic"] == {
        "paid_proxy_bytes": 0,
        "paid_proxy_mb": 0.0,
        "browser_sessions": 0,
        "browser_navigations": 0,
        "request_count": 0,
        "cache_hit_rate": 1.0,
        "endpoint_completeness": 1.0,
    }


def test_match_runner_long_manifest_noop_is_exact_zero_before_browser(
    tmp_path,
    monkeypatch,
):
    from dags.scripts import run_sofascore_scraper as runner

    monkeypatch.setattr(
        runner,
        "_resolve_match_ids_from_bronze",
        lambda *args, **kwargs: [EVENT_ID],
    )
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    runtime, transport = _runtime(tmp_path, sink=SuccessSink())
    specs = [_spec(endpoint) for endpoint in EVENT_PATHS]
    for spec in specs:
        runtime.manifest_store.upsert(_successful_manifest(spec))
    output = tmp_path / "match-noop.json"
    browser = MagicMock(side_effect=AssertionError("no-op opened a scraper"))

    with patch("scrapers.sofascore.SofaScoreScraper", browser):
        rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=False,
        )

    assert rc == 0
    assert transport.calls == 0
    browser.assert_not_called()
    result = json.loads(output.read_text(encoding="utf-8"))
    # #1357: Trino round-trips of the process; the count is process-wide.
    assert set(result["traffic"].pop("trino_queries")) == {"select", "merge", "other"}
    assert result["traffic"] == {
        "paid_proxy_bytes": 0,
        "paid_proxy_mb": 0.0,
        "browser_sessions": 0,
        "browser_navigations": 0,
        "request_count": 0,
        "cache_hit_rate": 1.0,
        "endpoint_completeness": 1.0,
    }


_SCHEDULE_SCHEMA = {
    "iceberg": {
        "bronze": {
            "sofascore_schedule": {
                "start_timestamp": "double",
                "status_type": "varchar",
                "league": "varchar",
                "season": "varchar",
            }
        }
    }
}


def _mixed_time_comparisons(sql):
    """Comparisons that put a number on one side and a timestamp on the other.

    Trino rejects those outright, so a probe carrying one can never answer.
    """
    import sqlglot
    from sqlglot import exp
    from sqlglot.optimizer.annotate_types import annotate_types
    from sqlglot.optimizer.qualify import qualify

    typed = annotate_types(
        qualify(
            sqlglot.parse_one(sql.replace("?", "''"), dialect="trino"),
            schema=_SCHEDULE_SCHEMA,
            dialect="trino",
            validate_qualify_columns=False,
        ),
        schema=_SCHEDULE_SCHEMA,
        dialect="trino",
    )
    mixed = []
    for node in typed.find_all(exp.LT, exp.GT, exp.LTE, exp.GTE):
        left, right = node.left.type, node.right.type
        if not left or not right:
            continue
        sides = {left.this, right.this}
        if sides & set(exp.DataType.NUMERIC_TYPES) and sides & set(
            exp.DataType.TEMPORAL_TYPES
        ):
            mixed.append(node.sql(dialect="trino"))
    return mixed


def _scheduled_events_probe(count, stale=0, seen=None):
    """Fake Trino: ``count`` scheduled rows, ``stale`` of them overdue."""

    def connect():
        cursor = MagicMock()

        def execute(sql, params=None):
            if seen is not None:
                seen.append((sql, params))

        cursor.execute.side_effect = execute
        cursor.fetchone.return_value = (count, stale)
        connection = MagicMock()
        connection.cursor.return_value = cursor
        return connection

    return connect


def _seed_schedule_probe_catalog(
    tmp_path,
    monkeypatch,
    *,
    league: str,
    season: str,
    count: int,
    stale: int = 0,
):
    """Seed a real offline SqlCatalog bronze.sofascore_schedule and forbid Trino."""
    import time
    from datetime import datetime
    import pyarrow as pa
    pytest.importorskip("pyiceberg")
    from pyiceberg.catalog.sql import SqlCatalog
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteSpec
    from scrapers.sofascore import iceberg_writer

    monkeypatch.delenv("SOFASCORE_BRONZE_WRITER", raising=False)
    monkeypatch.setenv("SOFASCORE_WRITER_LOCK", "0")
    monkeypatch.setattr(
        runner,
        "_trino_connect",
        lambda: (_ for _ in ()).throw(AssertionError("Trino must not be called")),
    )
    warehouse = tmp_path / "probe_warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "probe_catalog.db"
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=lambda: SqlCatalog(
            "schedule_probe_test",
            uri=f"sqlite:///{db_path}",
            warehouse=warehouse.as_uri(),
        )
    )
    monkeypatch.setattr(
        iceberg_writer,
        "get_sofascore_pyiceberg_writer",
        lambda **kwargs: pywriter,
    )
    if count > 0:
        schema = pa.schema(
            [
                pa.field("league", pa.string(), nullable=True),
                pa.field("season", pa.string(), nullable=True),
                pa.field("game_id", pa.int64(), nullable=True),
                pa.field("status_type", pa.string(), nullable=True),
                pa.field("start_timestamp", pa.float64(), nullable=True),
                pa.field("_ingested_at", pa.timestamp("us"), nullable=True),
            ]
        )
        pywriter.ensure_table(
            "bronze",
            "sofascore_schedule",
            schema,
            partition_columns=("league", "season"),
        )
        now = time.time()
        ingested = datetime(2026, 8, 1, 12, 0, 0)
        rows = [
            {
                "league": league,
                "season": season,
                "game_id": 900_000 + idx,
                "status_type": "notstarted",
                "start_timestamp": (now - 12 * 3600.0) if idx < stale else (now + 86_400.0),
                "_ingested_at": ingested,
            }
            for idx in range(count)
        ]
        pywriter.commit_batch(
            rows,
            WriteSpec(
                database="bronze",
                table="sofascore_schedule",
                mode="upsert_scope",
                natural_key=("league", "season", "game_id"),
                scope_filter={"league": league, "season": season},
                source="sofascore",
            ),
        )
    return pywriter


def test_unstarted_season_captures_nothing_without_reddening_the_run(
    tmp_path,
    monkeypatch,
):
    """A league waiting for its first matchday is the calendar, not a failure."""
    from dags.scripts import run_sofascore_scraper as runner

    # The schedule IS there in Iceberg -- every match of it is still upcoming.
    _seed_schedule_probe_catalog(
        tmp_path,
        monkeypatch,
        league="ESP-La Liga",
        season="2627",
        count=18,
    )
    runtime, transport = _runtime(tmp_path, sink=SuccessSink())
    output = tmp_path / "match-unstarted.json"
    browser = MagicMock(side_effect=AssertionError("unstarted season opened a scraper"))

    with patch("scrapers.sofascore.SofaScoreScraper", browser):
        rc = runner._run_match_capture(
            leagues=["ESP-La Liga"],
            season=2026,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=False,
        )

    assert rc == 0
    assert transport.calls == 0
    browser.assert_not_called()
    result = json.loads(output.read_text(encoding="utf-8"))
    assert result["errors"] == []
    assert result["rows"] == 0
    assert result["matches_total"] == 0
    assert result["fallback_reason"] == "season_has_no_finished_matches"
    assert result["traffic"]["request_count"] == 0
    # The DQ barrier exempts this reason instead of reading a completeness
    # stamp the capture engine never earned (dag_ingest_sofascore).
    assert result["fallback"] is False
    assert "endpoint_completeness" not in result


def _empty_universe_scraper():
    scraper = _runner_player_scraper()
    scraper._resolve_player_ids_from_bronze.return_value = []
    return scraper


def test_unstarted_season_leaves_the_player_phase_quiet(tmp_path, monkeypatch):
    """#1109: no squad published yet is the calendar, like the capture phase."""
    from dags.scripts import run_sofascore_scraper as runner

    _patch_complete_season_player_universe(monkeypatch)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    _seed_schedule_probe_catalog(
        tmp_path,
        monkeypatch,
        league="ENG-Premier League",
        season="2627",
        count=18,
    )
    runtime, transport = _runtime(tmp_path)
    scraper = _empty_universe_scraper()
    output = tmp_path / "player-unstarted.json"

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2026,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=False,
        )

    assert rc == 0
    assert transport.calls == 0
    scraper.save_to_iceberg.assert_not_called()
    result = json.loads(output.read_text(encoding="utf-8"))
    assert result["errors"] == []
    assert result["fallback_reason"] == "season_has_no_finished_matches"


def test_empty_player_universe_in_a_running_season_still_fails(
    tmp_path, monkeypatch
):
    """Nothing to do mid-season means evidence was lost, not published late."""
    from dags.scripts import run_sofascore_scraper as runner

    _patch_complete_season_player_universe(monkeypatch)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    # 12 kickoffs are long past yet still claim to be upcoming.
    _seed_schedule_probe_catalog(
        tmp_path,
        monkeypatch,
        league="ENG-Premier League",
        season="2627",
        count=18,
        stale=12,
    )
    runtime, transport = _runtime(tmp_path)
    scraper = _empty_universe_scraper()
    output = tmp_path / "player-running.json"

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2026,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=False,
        )

    assert rc == 1
    assert transport.calls == 0
    result = json.loads(output.read_text(encoding="utf-8"))
    assert any("player universe is empty" in error for error in result["errors"])


def test_stale_schedule_is_not_mistaken_for_an_unstarted_season(
    tmp_path,
    monkeypatch,
):
    """Kickoffs long past that still claim 'upcoming' mean the data is wrong."""
    from dags.scripts import run_sofascore_scraper as runner

    _seed_schedule_probe_catalog(
        tmp_path,
        monkeypatch,
        league="ESP-La Liga",
        season="2627",
        count=18,
        stale=12,
    )
    runtime, transport = _runtime(tmp_path, sink=SuccessSink())
    output = tmp_path / "match-stale.json"
    browser = MagicMock(side_effect=AssertionError("stale schedule opened a scraper"))

    with patch("scrapers.sofascore.SofaScoreScraper", browser):
        rc = runner._run_match_capture(
            leagues=["ESP-La Liga"],
            season=2026,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=False,
        )

    assert rc == 1
    browser.assert_not_called()
    result = json.loads(output.read_text(encoding="utf-8"))
    assert any("no finished event ids" in error for error in result["errors"])


def test_schedule_probe_asks_for_the_whole_partition_not_finished_rows(
    tmp_path,
    monkeypatch,
):
    """The probe must not inherit the finished-only filter it exists to bypass."""
    import importlib.util
    from dags.scripts import run_sofascore_scraper as runner

    runtime, _ = _runtime(tmp_path, sink=SuccessSink())

    # 1. Default Zero-Trino PyIceberg probe scans non-finished rows of the partition.
    if importlib.util.find_spec("pyiceberg") is not None:
        _seed_schedule_probe_catalog(
            tmp_path,
            monkeypatch,
            league="ESP-La Liga",
            season="2627",
            count=12,
        )
        with patch("scrapers.sofascore.SofaScoreScraper", MagicMock()):
            rc_py = runner._run_match_capture(
                leagues=["ESP-La Liga"],
                season=2026,
                limit=None,
                output_path=str(tmp_path / "match-pyiceberg.json"),
                capture_runtime=runtime,
                workload_plan=None,
                offline_replay=False,
            )
        assert rc_py == 0

    # 2. Explicit SOFASCORE_BRONZE_WRITER=trino fallback query check.
    seen = []
    monkeypatch.setenv("SOFASCORE_BRONZE_WRITER", "trino")
    monkeypatch.setattr(
        runner,
        "_resolve_match_ids_from_bronze",
        lambda *args, **kwargs: [],
    )
    monkeypatch.setattr(
        runner, "_trino_connect", _scheduled_events_probe(306, seen=seen)
    )

    with patch("scrapers.sofascore.SofaScoreScraper", MagicMock()):
        runner._run_match_capture(
            leagues=["ESP-La Liga"],
            season=2026,
            limit=None,
            output_path=str(tmp_path / "match-sql.json"),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=False,
        )

    assert seen, "fallback probe never queried Trino"
    sql, params = seen[0]
    assert "iceberg.bronze.sofascore_schedule" in sql
    assert "status_type = 'finished'" not in sql
    assert "count_if" in sql
    assert params == ("ESP-La Liga", "2627")
    assert not _mixed_time_comparisons(sql), (
        "epoch-double is compared to a timestamp: "
        f"{_mixed_time_comparisons(sql)}"
    )


def test_unanswerable_schedule_probe_refuses_like_before(
    tmp_path,
    monkeypatch,
):
    """A storage hiccup must never be read as an unstarted season."""
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore import iceberg_writer

    monkeypatch.setattr(
        runner,
        "_resolve_match_ids_from_bronze",
        lambda *args, **kwargs: [],
    )
    monkeypatch.setattr(
        iceberg_writer,
        "get_sofascore_pyiceberg_writer",
        MagicMock(side_effect=RuntimeError("catalog unreachable")),
    )
    runtime, transport = _runtime(tmp_path, sink=SuccessSink())
    output = tmp_path / "match-probe-down.json"
    browser = MagicMock(side_effect=AssertionError("probe failure opened a scraper"))

    with patch("scrapers.sofascore.SofaScoreScraper", browser):
        rc = runner._run_match_capture(
            leagues=["ESP-La Liga"],
            season=2026,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=False,
        )

    assert rc == 1
    assert transport.calls == 0
    browser.assert_not_called()
    result = json.loads(output.read_text(encoding="utf-8"))
    assert any("no finished event ids" in error for error in result["errors"])


def test_missing_schedule_still_refuses_standalone_rediscovery(
    tmp_path,
    monkeypatch,
):
    """No schedule at all is the case the raw-manifest guard exists for."""
    from dags.scripts import run_sofascore_scraper as runner

    _seed_schedule_probe_catalog(
        tmp_path,
        monkeypatch,
        league="ESP-La Liga",
        season="2627",
        count=0,
    )
    runtime, transport = _runtime(tmp_path, sink=SuccessSink())
    output = tmp_path / "match-noschedule.json"
    browser = MagicMock(side_effect=AssertionError("missing schedule opened a scraper"))

    with patch("scrapers.sofascore.SofaScoreScraper", browser):
        rc = runner._run_match_capture(
            leagues=["ESP-La Liga"],
            season=2026,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=False,
        )

    assert rc == 1
    assert transport.calls == 0
    browser.assert_not_called()
    result = json.loads(output.read_text(encoding="utf-8"))
    assert any("no finished event ids" in error for error in result["errors"])


def test_compatibility_status_failure_keeps_long_manifest_replayable_without_network(
    tmp_path,
    monkeypatch,
):
    from dags.scripts import run_sofascore_scraper as runner

    runtime, transport = _runtime(tmp_path)
    specs = {(EVENT_ID, endpoint): _spec(endpoint) for endpoint in EVENT_PATHS}
    ingest_prefetched_records(
        runtime,
        specs=specs,
        records={endpoint: _record(endpoint) for endpoint in EVENT_PATHS},
    )
    monkeypatch.setattr(
        runner,
        "_resolve_match_ids_from_bronze",
        lambda *args, **kwargs: [EVENT_ID],
    )
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    monkeypatch.setattr(
        runner,
        "_tournament_canonical_url",
        lambda *args: "https://www.sofascore.com/tournament/premier-league/17",
    )
    from dags.utils import sofascore_dq

    passed = SimpleNamespace(
        require=lambda: None,
        partition=lambda rows, **_kwargs: (list(rows), []),
        rejected_indices={},
    )
    for validator in (
        "validate_table_rows",
        "validate_lineup_semantics",
        "validate_event_participants",
        "validate_season_alignment",
    ):
        monkeypatch.setattr(sofascore_dq, validator, lambda *args, **kwargs: passed)

    def make_scraper(*, fail_status):
        scraper = MagicMock()
        scraper.__enter__.return_value = scraper
        scraper.__exit__.return_value = False
        scraper._add_metadata.side_effect = MetadataScraper._add_metadata

        def save(**kwargs):
            if (
                fail_status
                and kwargs["table_name"] == "sofascore_match_capture_status"
            ):
                raise RuntimeError("compatibility status write failed")
            return "iceberg.bronze." + kwargs["table_name"]

        scraper.save_to_iceberg.side_effect = save
        return scraper

    first_scraper = make_scraper(fail_status=True)
    first_output = tmp_path / "status-failed.json"
    with patch("scrapers.sofascore.SofaScoreScraper", return_value=first_scraper):
        first_rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(first_output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=True,
        )

    assert first_rc == 1
    assert "compatibility status write failed" in json.loads(
        first_output.read_text(encoding="utf-8")
    )["errors"][0]
    assert all(
        not runtime.manifest_store.get(spec.key).is_terminal
        for spec in specs.values()
    )
    assert transport.calls == 0
    requests_before_retry = runtime.engine.metrics.snapshot()["request_count"]

    retry_scraper = make_scraper(fail_status=False)
    retry_output = tmp_path / "status-repaired.json"
    with patch("scrapers.sofascore.SofaScoreScraper", return_value=retry_scraper):
        retry_rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(retry_output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=True,
        )

    assert retry_rc == 0
    assert all(
        runtime.manifest_store.get(spec.key).is_terminal
        for spec in specs.values()
    )
    assert transport.calls == 0
    repaired = json.loads(retry_output.read_text(encoding="utf-8"))
    assert repaired["capture_status_rows"] == 1
    assert repaired["traffic"]["request_count"] == requests_before_retry
    assert repaired["traffic"]["paid_proxy_bytes"] == 0
    assert repaired["traffic"]["browser_sessions"] == 0


def test_endpoint_resume_keeps_only_missing_or_nonterminal_endpoints(tmp_path):
    runtime, _ = _runtime(tmp_path, sink=SuccessSink())
    specs = [_spec(endpoint) for endpoint in EVENT_PATHS]
    event = specs[0]
    lineups = specs[1]
    runtime.manifest_store.upsert(
        EndpointManifest(
            key=event.key,
            status=ManifestStatus.SUCCESS,
            run_id="old-run",
            task_id="capture",
            attempts=1,
            row_count=1,
            http_status=200,
            raw_content_hash="a" * 64,
            raw_blob_key="blobs/a.json.gz",
        )
    )
    runtime.manifest_store.upsert(
        EndpointManifest(
            key=lineups.key,
            status=ManifestStatus.RETRYABLE_FAILURE,
            run_id="old-run",
            task_id="capture",
            attempts=2,
            row_count=0,
            http_status=429,
        )
    )

    plan = endpoint_resume_plan(runtime.manifest_store, specs)
    assert plan == {
        EVENT_ID: ("lineups", "statistics", "shotmap", "incidents")
    }


def test_prefetched_fixture_is_exact_raw_then_deferred_until_bronze_finalize(tmp_path):
    runtime, transport = _runtime(tmp_path)
    spec = _spec("event")
    body = FIXTURES["event"].read_bytes()
    results = ingest_prefetched_records(
        runtime,
        specs={(EVENT_ID, "event"): spec},
        records={"event": _record("event")},
    )

    assert transport.calls == 0
    assert len(results) == 1
    result = results[0]
    assert result.manifest.status == ManifestStatus.RETRYABLE_FAILURE
    assert result.manifest.error_type == "DeferredMaterialization"
    assert result.manifest.row_count == 4  # event + two teams + venue
    assert result.raw is not None
    assert result.raw.content_hash == hashlib.sha256(body).hexdigest()
    stored, stored_record = runtime.raw_store.load_bytes(spec.raw_target)
    assert stored == body
    assert stored_record.content_hash == result.raw.content_hash

    # The long manifest is not terminal until every related Bronze MERGE has
    # succeeded and the runner explicitly finalizes the capture.
    assert runtime.manifest_store.get(spec.key).is_terminal is False
    finalize_materialized_results(runtime, results)
    committed = runtime.manifest_store.get(spec.key)
    assert committed.status == ManifestStatus.SUCCESS
    assert committed.raw_content_hash == hashlib.sha256(body).hexdigest()
    assert committed.raw_blob_key == stored_record.blob_key

    lineage = raw_lineage_map(results)
    assert lineage[spec.key] == {
        "raw_content_hash": hashlib.sha256(body).hexdigest(),
        "raw_blob_key": stored_record.blob_key,
        "request_url": spec.url,
        "http_status": 200,
        "fetched_at": stored_record.fetched_at,
    }


def test_all_fixtures_share_one_raw_first_pipeline_and_finalize_independently(tmp_path):
    runtime, transport = _runtime(tmp_path)
    specs = {(EVENT_ID, endpoint): _spec(endpoint) for endpoint in EVENT_PATHS}
    records = {endpoint: _record(endpoint) for endpoint in EVENT_PATHS}
    results = ingest_prefetched_records(runtime, specs=specs, records=records)

    assert transport.calls == 0
    assert len(results) == 5
    assert {result.manifest.key.endpoint for result in results} == set(EVENT_PATHS)
    assert all(result.manifest.status == ManifestStatus.RETRYABLE_FAILURE for result in results)
    assert all(result.raw is not None for result in results)
    finalize_materialized_results(runtime, results)
    assert endpoint_resume_plan(runtime.manifest_store, specs.values()) == {}


def test_database_failure_replays_offline_without_transport_or_second_payload(tmp_path):
    sink = FailOnceSink()
    runtime, transport = _runtime(tmp_path, sink=sink)
    spec = _spec("statistics")
    body = FIXTURES["statistics"].read_bytes()
    response = HttpPayload(
        200,
        body,
        headers={"content-type": "application/json"},
        provider_bytes=0,
    )
    first = runtime.engine.ingest_prefetched(
        spec,
        response,
        authorization=None,
    )
    assert first.manifest.status == ManifestStatus.RETRYABLE_FAILURE
    assert first.manifest.error_type == "RuntimeError"
    assert transport.calls == 0
    request_count = runtime.engine.metrics.snapshot()["request_count"]

    sink.fail = False
    replayed = replay_event_specs(runtime, [spec])
    assert len(replayed) == 1
    assert replayed[0].manifest.status == ManifestStatus.SUCCESS
    assert replayed[0].replay_hit is True
    assert replayed[0].network_used is False
    assert replayed[0].raw.content_hash == hashlib.sha256(body).hexdigest()
    assert transport.calls == 0
    assert runtime.engine.metrics.snapshot()["request_count"] == request_count
    stored, _ = runtime.raw_store.load_bytes(spec.raw_target)
    assert stored == body


@pytest.mark.parametrize("offline_replay", [False, True])
def test_empty_bronze_schedule_fails_before_any_browser_or_source_fallback(
    tmp_path,
    monkeypatch,
    offline_replay,
):
    from dags.scripts import run_sofascore_scraper as runner

    monkeypatch.setattr(
        runner,
        "_resolve_match_ids_from_bronze",
        lambda *args, **kwargs: [],
    )
    monkeypatch.setattr(
        runner,
        "_source_context",
        # Local registry identity is needed to filter the Bronze probe by native season.
        lambda *args, **kwargs: (17, 76986),
    )
    output = tmp_path / f"empty-{offline_replay}.json"
    browser = MagicMock(side_effect=AssertionError("browser must not start"))
    with patch("scrapers.sofascore.SofaScoreScraper", browser):
        rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=MagicMock(),
            workload_plan=None,
            offline_replay=offline_replay,
        )

    assert rc == 1
    browser.assert_not_called()
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert "refusing browser/source fallback" in payload["errors"][0]
    # #1357: Trino round-trips of the process; the count is process-wide.
    assert set(payload["traffic"].pop("trino_queries")) == {"select", "merge", "other"}
    assert payload["traffic"] == {
        "paid_proxy_bytes": 0,
        "paid_proxy_mb": 0.0,
        "browser_sessions": 0,
        "browser_navigations": 0,
        "request_count": 0,
    }


def _successful_manifest(spec):
    return EndpointManifest(
        key=spec.key,
        status=ManifestStatus.SUCCESS,
        run_id="run",
        task_id="capture",
        attempts=1,
        row_count=1,
        http_status=200,
        raw_content_hash="a" * 64,
        raw_blob_key=f"blobs/{spec.key.endpoint}.json.gz",
    )


def test_resumed_compatibility_projection_loads_all_five_long_states():
    from dags.scripts.run_sofascore_scraper import (
        _complete_manifest_records_for_projection,
    )

    specs = {(EVENT_ID, endpoint): _spec(endpoint) for endpoint in EVENT_PATHS}
    store = InMemoryManifestStore()
    for spec in specs.values():
        store.upsert(_successful_manifest(spec))

    # Only incidents was fetched in this run; the other four were endpoint-level
    # resume hits and must still be read from the canonical long manifest.
    current = CaptureResult(manifest=store.get(specs[(EVENT_ID, "incidents")].key))
    records = _complete_manifest_records_for_projection(
        store,
        specs,
        [current],
    )
    assert {record.key.endpoint for record in records} == set(EVENT_PATHS)
    row = project_legacy_match_status(
        records,
        league="ENG-Premier League",
        season="2526",
        endpoints=tuple(EVENT_PATHS),
    )[0]
    assert row["capture_complete"] is True
    assert all(row[f"{endpoint}_status"] == "success" for endpoint in EVENT_PATHS)


def test_resumed_projection_fails_closed_when_any_long_state_is_missing():
    from dags.scripts.run_sofascore_scraper import (
        _complete_manifest_records_for_projection,
    )

    specs = {(EVENT_ID, endpoint): _spec(endpoint) for endpoint in EVENT_PATHS}
    store = InMemoryManifestStore()
    for (target_id, endpoint), spec in specs.items():
        if endpoint != "shotmap":
            store.upsert(_successful_manifest(spec))
    current = CaptureResult(manifest=store.get(specs[(EVENT_ID, "incidents")].key))
    with pytest.raises(RuntimeError, match="shotmap.*manifest"):
        _complete_manifest_records_for_projection(store, specs, [current])


# #1364: real404 availability and exact saved-manifest replay contracts.
def _real_404(target):
    return replace(_not_supported_manifest(_event_spec(str(target), "lineups")),
                   raw_content_hash="f" * 64, raw_blob_key=f"raw/{target}")


def _availability(records, controls=()):
    return scope_endpoint_availability(
        records, source_tournament_id=17, source_season_id=76986,
        control_match_ids=controls,
    ).get("lineups", {})


@pytest.mark.unit
@pytest.mark.parametrize("n404, n200, expected", [(19, 0, False), (19, 1, True), (18, 2, False), (20, 0, True)])
def test_real404_threshold_requires_twenty_distinct_matches_and_95_percent(n404, n200, expected):
    records = [_real_404(target) for target in range(n404)]
    records += [_successful_manifest(_event_spec(str(100 + target), "lineups"))
                for target in range(n200)]
    result = _availability(records + records)
    assert result["observed_matches"] == n404 + n200
    assert result["low_availability"] is expected
    assert result["threshold_met"] is expected


@pytest.mark.unit
def test_synthetic404_repair_other_scopes_and_other_target_types_cannot_vote():
    records = [_real_404(target) for target in range(19)]
    real = _real_404(20)
    records.extend([
        _not_supported_manifest(_event_spec("21", "lineups")),
        replace(real, key=replace(real.key, freshness_key="repair-run")),
        replace(real, key=replace(real.key, source_season_id="999")),
        replace(real, key=replace(real.key, source_tournament_id="999")),
        replace(real, key=replace(real.key, target_type="player")),
        replace(real, http_status=410),
    ])
    assert _availability(records)["observed_matches"] == 19
    assert _availability(records)["low_availability"] is False


@pytest.mark.unit
def test_control_late200_resets_low_verdict_without_inventing_unknown_outcomes():
    records = [_real_404(target) for target in range(19)]
    records.append(_successful_manifest(_event_spec("100", "lineups")))
    report = _availability(records, ("18", "100", "101"))
    assert report["threshold_met"] is True
    assert report["mixed_availability"] is True
    assert report["control_reset"] is True
    assert report["low_availability"] is False
    assert report["control_http_status"] == {"18": 404, "100": 200, "101": None}


@pytest.mark.unit
def test_reusable_store_does_not_create_another_manifest_backend(tmp_path, monkeypatch):
    from scrapers.sofascore.manifest import InMemoryManifestStore
    store = InMemoryManifestStore()
    monkeypatch.delenv("SOFASCORE_PROXY_BUDGET_ARTIFACT", raising=False)
    monkeypatch.delenv("SOFASCORE_PROXY_BUDGET_LEDGER", raising=False)
    monkeypatch.setattr("scrapers.sofascore.pipeline.build_manifest_store",
                        lambda *_args: pytest.fail("reused store was replaced"))
    runtime = build_capture_runtime(run_id="run", task_id="capture",
                                    raw_store_uri=tmp_path.as_uri(),
                                    manifest_backend="trino", manifest_store=store)
    assert runtime.manifest_store is store
    assert runtime.engine.manifest_store is store


@pytest.mark.unit
def test_old_saved_scope_probe_replays_only_exact_manifest_key(tmp_path):
    runtime, transport = _runtime(tmp_path)
    spec = _event_spec("14023925", "lineups")
    legacy = replace(_not_supported_manifest(spec), http_status=None,
                     error_message="scope probe: source does not publish lineups (every sampled match answered 404)")
    runtime.manifest_store.upsert(legacy)
    [result] = replay_event_specs(runtime, [spec])
    assert result.manifest == legacy
    assert result.replay_hit is True
    assert transport.calls == 0
    assert runtime.manifest_store.get(_event_spec("14023926", "lineups").key) is None


@pytest.mark.unit
def test_control_fallback_uses_only_signed_targets_with_explicit_unknown_chronology(tmp_path):
    from dags.scripts import run_sofascore_scraper as runner
    runtime, _ = _runtime(tmp_path)
    _, allocations = _two_allocation_plan(runtime)
    specs = [_event_spec(target, endpoint) for target in (*PROBE_MATCH_IDS, *SECOND_MATCH_IDS)
             for endpoint in EVENT_PATHS]
    ids, basis = runner._control_matches(runtime, specs, allocations,
                                        ["99999999", *PROBE_MATCH_IDS, *SECOND_MATCH_IDS],
                                        chronology_known=False)
    assert ids == (*PROBE_MATCH_IDS, *SECOND_MATCH_IDS)[-3:]
    assert basis == "unknownchronology:target_order"
    assert "99999999" not in ids


@pytest.mark.unit
def test_control_uses_existing_schedule_chronology_without_another_query(tmp_path):
    from dags.scripts import run_sofascore_scraper as runner
    runtime, _ = _runtime(tmp_path)
    _, allocations = _two_allocation_plan(runtime)
    specs = [_event_spec(target, "event") for target in (*PROBE_MATCH_IDS, *SECOND_MATCH_IDS)]
    ordered = [SECOND_MATCH_IDS[0], PROBE_MATCH_IDS[2], PROBE_MATCH_IDS[1], PROBE_MATCH_IDS[0]]
    ids, basis = runner._control_matches(runtime, specs, allocations, ordered, chronology_known=True)
    assert ids == tuple(ordered[:3])
    assert basis == "bronze_schedule:start_timestamp"


@pytest.mark.unit
def test_saved_real404_skips_only_the_exact_final_endpoint(tmp_path):
    from scrapers.sofascore.pipeline import endpoint_resume_plan
    runtime, transport = _runtime(tmp_path)
    observed = _event_spec("14023925", "lineups")
    runtime.manifest_store.upsert(_real_404("14023925"))
    other_endpoint = _event_spec("14023925", "shotmap")
    other_match = _event_spec("14023926", "lineups")
    repair = replace(observed, key=replace(observed.key, freshness_key="repair-run"))
    result = runtime.engine.capture(observed)
    assert result.cache_hit is True
    assert transport.calls == 0
    pending = endpoint_resume_plan(runtime.manifest_store, [observed, other_endpoint, other_match, repair])
    assert pending == {"14023925": ("shotmap", "lineups"), "14023926": ("lineups",)}


@pytest.mark.unit
def test_control_uses_saved_event_time_and_stays_inside_signed_allocations(tmp_path):
    import json
    from dags.scripts import run_sofascore_scraper as runner
    runtime, _ = _runtime(tmp_path)
    _, allocations = _two_allocation_plan(runtime)
    targets = (*PROBE_MATCH_IDS, *SECOND_MATCH_IDS)
    times = (400, 100, 300, 200)
    specs = [_event_spec(target, "event") for target in targets]
    for spec, timestamp in zip(specs, times):
        runtime.raw_store.store_bytes(
            spec.raw_target, json.dumps({"event": {"startTimestamp": timestamp}}).encode(),
            request_url=spec.url, http_status=200,
        )
    ids, basis = runner._control_matches(runtime, specs, allocations, [], chronology_known=False)
    assert ids == (targets[3], targets[2], targets[0])
    assert basis == "saved_event:startTimestamp"


@pytest.mark.unit
@pytest.mark.parametrize('status',[ManifestStatus.SCHEMA_ERROR,ManifestStatus.RETRYABLE_FAILURE])
def test_nonterminal_2xx_cannot_vote_in_availability_threshold(status):
    records=[_real_404(target) for target in range(19)]
    records.append(replace(_successful_manifest(_event_spec('100','lineups')),status=status))
    result=_availability(records,('100',))
    assert result['observed_matches']==19
    assert result['threshold_met'] is False
    assert result['control_http_status']=={'100':None}


def test_match_runner_journals_a_refused_event_payload_and_keeps_the_scope(
    tmp_path,
    monkeypatch,
):
    """#1751: an event the source sent without ``season`` (13972308, HTTP 200)
    is a ``schema_error``; it holds its match in the rejects journal instead of
    failing the whole refresh scope, and replays from raw with zero traffic."""
    good_match = "20000201"
    bad_match = "20000202"
    runtime, transport = _runtime(tmp_path)
    specs = {
        (match_id, endpoint): _event_spec(match_id, endpoint)
        for match_id in (good_match, bad_match)
        for endpoint in EVENT_PATHS
    }
    records = {}
    for match_id in (good_match, bad_match):
        records.update(_event_records_for(match_id))
    payload = json.loads(records[f"{bad_match}:event"]["body"])
    payload["event"]["season"] = None
    records[f"{bad_match}:event"]["body"] = json.dumps(payload).encode("utf-8")
    ingest_prefetched_records(runtime, specs=specs, records=records)

    rc, result, saved, _ = _run_match_pass(
        runtime, [good_match, bad_match], tmp_path / "refused-event.json", monkeypatch
    )

    assert rc == 0, result["errors"]
    assert transport.calls == 0
    assert set(saved["sofascore_events"]["df"]["match_id"].astype(str)) == {good_match}
    assert bad_match not in set(saved["sofascore_lineups"]["df"]["match_id"].astype(str))
    journal = saved["sofascore_rejected_rows"]["df"]
    refused = journal[journal["reason_code"] == "schema_error"]
    assert refused["table_name"].tolist() == ["bronze.sofascore_events"]
    assert json.loads(refused.iloc[0]["row_json"])["match_id"] == bad_match
    assert result["matches_complete"] == 1
    assert result["rejected_endpoints"] == len(EVENT_PATHS)
    assert result["terminal_endpoints"] == len(EVENT_PATHS)
    event = runtime.manifest_store.get(specs[(bad_match, "event")].key)
    assert event.status == ManifestStatus.SCHEMA_ERROR
    for endpoint in EVENT_PATHS:
        committed = runtime.manifest_store.get(specs[(good_match, endpoint)].key)
        assert committed.is_terminal

    # The next pass replays only the held match and stays green.
    rc, again, saved, _ = _run_match_pass(
        runtime, [bad_match], tmp_path / "refused-event-again.json", monkeypatch
    )
    assert rc == 0, again["errors"]
    assert transport.calls == 0
    assert "sofascore_events" not in saved
    assert again["terminal_endpoints"] == 0


def test_signed_match_runner_hands_the_tolerance_to_capture_live_specs(
    tmp_path,
    monkeypatch,
):
    """#1751 (lesson 60): the production branch — a signed match plan with
    allocations — reaches ``capture_live_specs`` with the tolerance flag, and
    the refused event is journaled; dropping the flag fails here."""
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore import live_capture
    from scrapers.sofascore.workload_plan import (
        WorkloadBudgetPolicy,
        WorkloadClassBudget,
        match_workload_class,
        production_match_shape,
        workload_shape_digest,
    )
    from scrapers.sofascore.workload_runtime import (
        PartitionWorkload,
        build_partitioned_plan,
    )

    good_match, bad_match = "20000301", "20000302"
    runtime, transport = _runtime(tmp_path)
    specs = {
        (match_id, endpoint): _event_spec(match_id, endpoint)
        for match_id in (good_match, bad_match)
        for endpoint in EVENT_PATHS
    }
    records = {}
    for match_id in (good_match, bad_match):
        records.update(_event_records_for(match_id))
    payload = json.loads(records[f"{bad_match}:event"]["body"])
    payload["event"]["season"] = None
    records[f"{bad_match}:event"]["body"] = json.dumps(payload).encode("utf-8")
    ingest_prefetched_records(runtime, specs=specs, records=records)
    # A new runner process: durable raw/manifest state, fresh engine metrics.
    transport = NoNetworkTransport()
    runtime = CaptureRuntime(
        SofaScoreCaptureEngine(
            raw_store=runtime.raw_store,
            manifest_store=runtime.manifest_store,
            transport=transport,
            run_id="scheduled-refresh-1::targets",
            task_id="run_refresh_scope",
            sink=DeferredCaptureSink(),
            rate_limiter=UnlimitedLimiter(),
            retry_policy=RetryPolicy(max_attempts=1),
            max_workers=2,
        ),
        runtime.manifest_store,
        runtime.raw_store,
    )

    token = "signed-match-control-token-at-least-32-bytes"
    workload_class = match_workload_class()
    policy = WorkloadBudgetPolicy("c" * 64, {workload_class: WorkloadClassBudget(
        workload_class, "match", 25, 10_000_000, ("event",),
        workload_shape_digest(production_match_shape()),
    )})
    plan = build_partitioned_plan(
        policy,
        dag_id="dag_refresh_sofascore_all_mens",
        run_id="scheduled-refresh-1::targets",
        freshness_keys={"season": "final", "match": "final", "player": "final"},
        partitions=[PartitionWorkload(
            "ENG-Premier League", "2526", 17,
            pending_match_ids=(good_match, bad_match),
        )],
        control_token=token,
    )
    seen = []
    real_capture = live_capture.capture_live_specs

    def capture(capture_runtime, batch_specs, **kwargs):
        # Retained raw only: the real function serves it without a lease.
        seen.append(kwargs.get("tolerate_schema_error"))
        return real_capture(capture_runtime, batch_specs, **kwargs)

    monkeypatch.setattr(live_capture, "capture_live_specs", capture)
    monkeypatch.setattr(
        runner, "_resolve_match_ids_from_bronze",
        lambda *args, **kwargs: [good_match, bad_match],
    )
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))
    monkeypatch.setattr(
        runner, "_tournament_canonical_url",
        lambda *args: "https://www.sofascore.com/tournament/premier-league/17",
    )
    _recording_writer_lock(monkeypatch, [])
    saved = {}
    scraper = _runner_player_scraper()

    def add_metadata(frame, entity_type):
        frame = MetadataScraper._add_metadata(frame, entity_type)
        frame["_ingested_at"] = "2026-09-23T00:00:00Z"
        return frame

    scraper._add_metadata.side_effect = add_metadata

    def save(**kwargs):
        saved[kwargs["table_name"]] = kwargs
        return "iceberg.bronze." + kwargs["table_name"]

    scraper.save_to_iceberg.side_effect = save
    output = tmp_path / "signed-refused-event.json"
    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_match_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=plan,
            workload_allocations=plan.allocations,
            offline_replay=False,
        )

    result = json.loads(output.read_text(encoding="utf-8"))
    assert rc == 0, result["errors"]
    assert seen and all(flag is True for flag in seen)
    assert transport.calls == 0
    assert set(saved["sofascore_events"]["df"]["match_id"].astype(str)) == {good_match}
    journal = saved["sofascore_rejected_rows"]["df"]
    assert journal["reason_code"].tolist() == ["schema_error"]


def test_match_runner_refusing_every_match_is_red_once_then_quarantined(
    tmp_path,
    monkeypatch,
):
    """#1751 review: a schema change that refuses EVERY event of the pass is a
    contract defect — red once; the next pass is a quarantine replay, green."""
    match_ids = ["20000401", "20000402", "20000403"]
    runtime, transport = _runtime(tmp_path)
    specs = {
        (match_id, endpoint): _event_spec(match_id, endpoint)
        for match_id in match_ids
        for endpoint in EVENT_PATHS
    }
    records = {}
    for match_id in match_ids:
        records.update(_event_records_for(match_id))
        payload = json.loads(records[f"{match_id}:event"]["body"])
        payload["event"]["season"] = None
        records[f"{match_id}:event"]["body"] = json.dumps(payload).encode("utf-8")
    ingest_prefetched_records(runtime, specs=specs, records=records)
    from dags.scripts import run_sofascore_scraper as runner

    # The fixture prefetch already recorded the refusal; the first pass models
    # a fresh capture (nothing quarantined before it).
    with monkeypatch.context() as fresh:
        fresh.setattr(runner, "_held_before", lambda record: False)
        rc, result, saved, _ = _run_match_pass(
            runtime, match_ids, tmp_path / "all-refused.json", monkeypatch
        )

    assert rc == 1
    assert "all 3 matches refused: schema_error" in result["errors"][0]
    assert "sofascore_events" not in saved

    rc, again, saved, _ = _run_match_pass(
        runtime, match_ids, tmp_path / "all-refused-again.json", monkeypatch
    )
    assert rc == 0, again["errors"]
    assert transport.calls == 0
    assert "sofascore_events" not in saved


@pytest.mark.unit
def test_runner_scopes_all_partitioned_merges_except_rejected_rows():
    import ast
    import inspect
    from dags.scripts import run_sofascore_scraper as runner

    from scrapers.sofascore.iceberg_writer import PARTITION_SCOPED_TABLES

    tree = ast.parse(inspect.getsource(runner))
    tables = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        kwargs = {item.arg: item.value for item in node.keywords}
        if "natural_keys" not in kwargs or "table_name" not in kwargs:
            continue
        table_node = kwargs["table_name"]
        if isinstance(table_node, ast.Name) and table_node.id == "table_name":
            continue
        table = (getattr(runner, table_node.id) if isinstance(table_node, ast.Name)
                 else ast.literal_eval(table_node))
        if table == "sofascore_rejected_rows":
            assert "merge_partition_cols" not in kwargs
            continue
        assert ast.literal_eval(kwargs["partition_cols"]) == ["league", "season"]
        assert table in PARTITION_SCOPED_TABLES
        assert {"league", "season"} <= set(ast.literal_eval(kwargs["natural_keys"]))
        tables.append(table)
    for _counter, table, _entity, key_columns in runner._SEASON_FIELD_TABLES:
        assert table in PARTITION_SCOPED_TABLES
        assert key_columns
        tables.append(table)
    assert set(tables) == PARTITION_SCOPED_TABLES
    assert len(set(tables)) == 19
    # Legacy and long-manifest commits, plus the lost-status repair (#1957).
    assert tables.count("sofascore_match_capture_status") == 3


@pytest.mark.unit
@pytest.mark.parametrize(
    ("season_payload", "expected"),
    [
        ({"id": 76986}, True),
        ({}, False),
        ({"id": None}, False),
        ({"id": ""}, False),
        ({"id": True}, False),
    ],
)
def test_event_schema_validator_requires_season_id(season_payload, expected):
    from scrapers.sofascore.pipeline import _schema_validator

    payload = json.loads(FIXTURES["event"].read_bytes())
    payload["event"]["season"] = season_payload
    assert _schema_validator("event")(payload) is expected


def _player_records_with_redirect(player_id: str, returned_id: int) -> dict:
    records = {}
    for endpoint in PLAYER_PATHS:
        payload = json.loads(PLAYER_FIXTURES[endpoint].read_bytes())
        if endpoint == "player_profile":
            payload["player"]["id"] = returned_id
        records[f"{player_id}:{endpoint}"] = {
            "player_id": player_id,
            "endpoint": endpoint,
            "status": 200,
            "headers": {"content-type": "application/json"},
            "body": json.dumps(payload).encode("utf-8"),
        }
    return records


def test_player_runner_allows_unique_merged_redirect_and_guards_poisoning(
    tmp_path,
    monkeypatch,
):
    from dags.scripts import run_sofascore_scraper as runner

    monkeypatch.setenv("SOFASCORE_PLAYER_FRESHNESS_KEY", "fixture-week")
    _patch_complete_season_player_universe(monkeypatch)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (17, 76986))

    # Case 1: 9 valid + 1 unique HTTP 200 merged redirect -> 9/9 (100%) passes and journals 1 reject.
    player_ids = [str(40_000 + n) for n in range(10)]
    runtime_ok, transport_ok = _runtime(tmp_path / "ok")
    specs_ok = {
        (pid, ep): build_player_spec(
            source_tournament_id=17,
            source_season_id=76986,
            target_id=pid,
            endpoint=ep,
            freshness_key="fixture-week",
            paid_proxy=False,
        )
        for pid in player_ids
        for ep in PLAYER_PATHS
    }
    recs_ok = {}
    for pid in player_ids[:-1]:
        recs_ok.update(_player_records_for(pid, broken=False))
    recs_ok.update(_player_records_with_redirect(player_ids[-1], 9994009))
    ingest_prefetched_records(runtime_ok, specs=specs_ok, records=recs_ok)

    scraper_ok = _runner_player_scraper()
    scraper_ok._resolve_player_ids_from_bronze.return_value = list(player_ids)
    saved_ok = {}
    scraper_ok.save_to_iceberg.side_effect = lambda **kw: saved_ok.setdefault(
        kw["table_name"], kw
    ) and ("iceberg.bronze." + kw["table_name"])
    out_ok = tmp_path / "ok.json"
    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper_ok):
        rc_ok = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(out_ok),
            capture_runtime=runtime_ok,
            workload_plan=None,
            offline_replay=True,
        )
    res_ok = json.loads(out_ok.read_text(encoding="utf-8"))
    assert rc_ok == 0, res_ok["errors"]
    assert res_ok["merged_player_redirects"] == 1
    assert res_ok["rejected_players"] == 1
    assert len(saved_ok["sofascore_player_profile"]["df"]) == 9
    assert transport_ok.calls == 0

    # Case 2: 3 targets redirect to the same canonical ID (proxy/cache poisoning) -> fail closed!
    runtime_bad, _ = _runtime(tmp_path / "poison")
    specs_bad = {
        (pid, ep): build_player_spec(
            source_tournament_id=17,
            source_season_id=76986,
            target_id=pid,
            endpoint=ep,
            freshness_key="fixture-week",
            paid_proxy=False,
        )
        for pid in player_ids
        for ep in PLAYER_PATHS
    }
    recs_bad = {}
    for pid in player_ids[:7]:
        recs_bad.update(_player_records_for(pid, broken=False))
    for pid in player_ids[7:]:
        recs_bad.update(_player_records_with_redirect(pid, 8888888))
    ingest_prefetched_records(runtime_bad, specs=specs_bad, records=recs_bad)

    scraper_bad = _runner_player_scraper()
    scraper_bad._resolve_player_ids_from_bronze.return_value = list(player_ids)
    out_bad = tmp_path / "poison.json"
    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper_bad):
        rc_bad = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(out_bad),
            capture_runtime=runtime_bad,
            workload_plan=None,
            offline_replay=True,
        )
    res_bad = json.loads(out_bad.read_text(encoding="utf-8"))
    assert rc_bad == 1
    assert any("player_profile coverage" in err for err in res_bad["errors"])

    # Case 3: all targets redirected (0 valid remaining) -> fail closed!
    runtime_all, _ = _runtime(tmp_path / "all_redir")
    specs_all = {
        (pid, ep): build_player_spec(
            source_tournament_id=17,
            source_season_id=76986,
            target_id=pid,
            endpoint=ep,
            freshness_key="fixture-week",
            paid_proxy=False,
        )
        for pid in player_ids
        for ep in PLAYER_PATHS
    }
    recs_all = {}
    for idx, pid in enumerate(player_ids):
        recs_all.update(_player_records_with_redirect(pid, 777000 + idx))
    ingest_prefetched_records(runtime_all, specs=specs_all, records=recs_all)

    scraper_all = _runner_player_scraper()
    scraper_all._resolve_player_ids_from_bronze.return_value = list(player_ids)
    out_all = tmp_path / "all_redir.json"
    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper_all):
        rc_all = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(out_all),
            capture_runtime=runtime_all,
            workload_plan=None,
            offline_replay=True,
        )
    res_all = json.loads(out_all.read_text(encoding="utf-8"))
    assert rc_all == 1
    assert any("player_profile coverage" in err for err in res_all["errors"])
