from __future__ import annotations

import hashlib
import json
import threading
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from pyarrow import fs

from scrapers.sofascore.capture_engine import (
    EndpointSpec,
    ParsedDataset,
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
    finalize_materialized_results,
)
from scrapers.sofascore.raw_store import PayloadTarget, RawPayloadStore
from scrapers.sofascore.season_pipeline import (
    SeasonMaterializationError,
    SeasonPlanningError,
    build_cup_trees_spec,
    build_participants_spec,
    build_referee_profile_spec,
    build_rounds_spec,
    build_schedule_page_spec,
    build_season_specs,
    build_squad_spec,
    build_standings_total_spec,
    SeasonPartitionPlan,
    _SCHEDULE_IDENTITY_COLUMNS,
    _is_schedule_identity_conflict,
    materialize_season_partition,
    plan_season_fields_partition,
    plan_season_partition,
    replay_season_partition,
    replay_season_specs,
    squad_player_ids,
)


FIXTURES = Path(__file__).resolve().parents[2] / "fixtures"
TOURNAMENT_ID = 17
SEASON_ID = 76986
FRESHNESS = "season-final-v1"

FIXTURE_PATHS = {
    "schedule_last": FIXTURES / "sofascore_season_76986_schedule_last_0.json",
    "schedule_next": FIXTURES / "sofascore_season_76986_schedule_next_0.json",
    "standings_total": FIXTURES / "sofascore_season_76986_standings_total.json",
    "rounds": FIXTURES / "sofascore_season_76986_rounds.json",
    "cup_trees": FIXTURES / "sofascore_season_76986_cup_trees.json",
    "participants": FIXTURES / "sofascore_season_76986_participants.json",
    "squads": FIXTURES / "sofascore_team_42_season_76986_squad.json",
    "referee_profile": FIXTURES / "sofascore_referee_900_profile.json",
}
PLAYER_EVIDENCE_CASES = FIXTURES / "sofascore_season_76986_player_evidence_cases.json"
CUP_BRACKET_NEXT_PAGE = FIXTURES / "sofascore_season_76986_cup_schedule_next_0.json"
BRONZE_SCHEDULE_COLUMNS = sorted(
    json.loads((FIXTURES / "bronze_schemas.json").read_text(encoding="utf-8"))[
        "tables"
    ]["bronze.sofascore_schedule"]["columns"]
)


class UnlimitedLimiter:
    def acquire(self):
        return True


class NoNetworkTransport:
    def __init__(self):
        self.calls = 0

    def request(self, url, *, provider_budget):
        self.calls += 1
        raise AssertionError("offline season replay attempted source access")


class RecordingSink:
    def __init__(self):
        self.calls = []
        self._lock = threading.Lock()

    def write(self, key, datasets, raw):
        with self._lock:
            self.calls.append((key, datasets, raw))


def _raw_store(tmp_path) -> RawPayloadStore:
    return RawPayloadStore(fs.LocalFileSystem(), str(tmp_path / "raw"))


def _engine(tmp_path, *, raw_store=None, manifest_store=None, sink=None):
    transport = NoNetworkTransport()
    engine = SofaScoreCaptureEngine(
        raw_store=raw_store or _raw_store(tmp_path),
        manifest_store=manifest_store or InMemoryManifestStore(),
        transport=transport,
        run_id="season-fixture-run",
        task_id="season-replay",
        sink=sink or RecordingSink(),
        rate_limiter=UnlimitedLimiter(),
        retry_policy=RetryPolicy(max_attempts=1),
        max_workers=2,
    )
    return engine, transport


def _common() -> dict:
    return {
        "source_tournament_id": TOURNAMENT_ID,
        "source_season_id": SEASON_ID,
        "freshness_key": FRESHNESS,
        "paid_proxy": False,
    }


def _specs() -> list[EndpointSpec]:
    return [
        build_schedule_page_spec(direction="last", page=0, **_common()),
        build_schedule_page_spec(direction="next", page=0, **_common()),
        build_standings_total_spec(**_common()),
        build_rounds_spec(**_common()),
        build_cup_trees_spec(**_common()),
        build_participants_spec(**_common()),
        build_squad_spec(team_id=42, **_common()),
        build_referee_profile_spec(referee_id=900, **_common()),
    ]


def _payload(path: Path) -> object:
    return json.loads(path.read_text(encoding="utf-8"))


def _full_participants_team_count() -> int:
    """Participants rows the full-evidence fixture parses into (#1367)."""
    return len(_payload(PLAYER_EVIDENCE_CASES)["full_participants"]["teams"])


def _seed_raw(store: RawPayloadStore, spec: EndpointSpec, body: bytes) -> None:
    store.store_bytes(
        spec.raw_target,
        body,
        request_url=spec.url,
        http_status=200,
        response_headers={"content-type": "application/json"},
    )


def _seed_json(store: RawPayloadStore, spec: EndpointSpec, payload: object) -> None:
    _seed_raw(
        store,
        spec,
        json.dumps(payload, separators=(",", ":")).encode("utf-8"),
    )


def _schedule_event(event_id: int, *, referee_id: int | None = None) -> dict:
    event = json.loads(
        json.dumps(_payload(FIXTURE_PATHS["schedule_last"])["events"][0])
    )
    event["id"] = event_id
    if referee_id is not None:
        event["referee"] = {"id": referee_id, "name": f"Referee {referee_id}"}
    return event


def _schedule_payload(event_ids, *, has_next: bool) -> dict:
    return {
        "events": [_schedule_event(event_id) for event_id in event_ids],
        "hasNextPage": has_next,
    }


def _placeholder_team(team_id: int) -> dict:
    """Unresolved knockout-bracket slot in the exact shape SofaScore sends (#946)."""

    return {
        "id": team_id,
        "name": f"Winner of match {team_id}",
        "slug": f"winner-of-match-{team_id}",
        "gender": "M",
        "userCount": 0,
        "type": 0,
        "country": {},
        "disabled": True,
    }


def _seed_full_event_referee(
    store: RawPayloadStore,
    *,
    event_id: int,
    referee_id: int,
    freshness_key: str = FRESHNESS,
    referee_slug: str | None = None,
) -> None:
    target = PayloadTarget(
        source_tournament_id=str(TOURNAMENT_ID),
        source_season_id=str(SEASON_ID),
        target_type="event",
        target_id=str(event_id),
        endpoint="event",
        freshness_key=freshness_key,
    )
    referee: dict = {"id": referee_id, "name": f"Referee {referee_id}"}
    if referee_slug is not None:
        referee["slug"] = referee_slug
    payload = {
        "event": {
            "id": event_id,
            "season": {"id": SEASON_ID},
            "referee": referee,
        }
    }
    store.store_bytes(
        target,
        json.dumps(payload, separators=(",", ":")).encode("utf-8"),
        request_url=f"https://www.sofascore.com/api/v1/event/{event_id}",
        http_status=200,
        response_headers={"content-type": "application/json"},
    )


def _stamp_user_counts(event: dict, *, home: int, away: int, tournament: int) -> None:
    """Attach the popularity counters SofaScore stamps on every live event."""

    event["homeTeam"]["userCount"] = home
    event["awayTeam"]["userCount"] = away
    event.setdefault("tournament", {}).setdefault("uniqueTournament", {})[
        "userCount"
    ] = tournament


def _seed_complete_partition_roots(
    store: RawPayloadStore,
    *,
    schedule_last_payload=None,
    schedule_next_payload=None,
    participants_payload=None,
) -> None:
    evidence = _payload(PLAYER_EVIDENCE_CASES)
    if participants_payload is None:
        participants_payload = evidence["full_participants"]
    if schedule_last_payload is None:
        schedule_last_payload = _payload(FIXTURE_PATHS["schedule_last"])
    if schedule_next_payload is None:
        schedule_next_payload = _payload(FIXTURE_PATHS["schedule_next"])
    roots = [
        (
            build_schedule_page_spec(direction="last", page=0, **_common()),
            schedule_last_payload,
        ),
        (
            build_schedule_page_spec(direction="next", page=0, **_common()),
            schedule_next_payload,
        ),
        (
            build_standings_total_spec(**_common()),
            _payload(FIXTURE_PATHS["standings_total"]),
        ),
        (build_rounds_spec(**_common()), _payload(FIXTURE_PATHS["rounds"])),
        (
            build_cup_trees_spec(**_common()),
            _payload(FIXTURE_PATHS["cup_trees"]),
        ),
        (
            build_participants_spec(**_common()),
            participants_payload,
        ),
    ]
    for spec, payload in roots:
        _seed_json(store, spec, payload)
    _seed_full_event_referee(store, event_id=14000001, referee_id=900)


def _seed_stored_squads(store, team_ids, body: bytes) -> None:
    """Squads are no longer planned (#1357); seed raw stored earlier by team."""

    for team_id in team_ids:
        _seed_raw(store, build_squad_spec(team_id=team_id, **_common()), body)


def _complete_plan_with_expansion_raw(store, manifest):
    _seed_complete_partition_roots(store)
    plan = plan_season_partition(
        store,
        manifest,
        **_common(),
    )
    _seed_stored_squads(store, plan.team_ids, FIXTURE_PATHS["squads"].read_bytes())
    for spec in plan.specs:
        if spec.key.endpoint == "referee_profile":
            _seed_raw(
                store,
                spec,
                FIXTURE_PATHS["referee_profile"].read_bytes(),
            )
    return plan


@pytest.mark.unit
def test_normalized_fixture_specs_use_existing_schedule_and_standings_shapes():
    last, next_page, standings = _specs()[:3]
    last_payload = _payload(FIXTURE_PATHS["schedule_last"])
    next_payload = _payload(FIXTURE_PATHS["schedule_next"])
    standings_payload = _payload(FIXTURE_PATHS["standings_total"])

    assert last.schema_validator(last_payload) is True
    schedule = last.parsers["schedule"](last_payload)
    assert [row["game_id"] for row in schedule] == [14000001, 14000002]
    assert all(row["source_season_id"] == str(SEASON_ID) for row in schedule)
    assert all(row["source_page_direction"] == "last" for row in schedule)
    assert next_page.schema_validator(next_payload) is True
    assert next_page.empty_predicate(next_payload) is True

    assert standings.schema_validator(standings_payload) is True
    table = standings.parsers["league_table"](standings_payload)
    assert len(table) == 4
    assert {row["group"] for row in table} == {"Group A", "Group B"}
    assert {row["team_id"] for row in table} == {"17", "33", "42", "44"}


@pytest.mark.unit
def test_manifest_keys_distinguish_pages_teams_and_referees():
    pages = [
        build_schedule_page_spec(direction="last", page=0, **_common()),
        build_schedule_page_spec(direction="last", page=1, **_common()),
        build_schedule_page_spec(direction="next", page=0, **_common()),
    ]
    squads = [
        build_squad_spec(team_id=42, **_common()),
        build_squad_spec(team_id=44, **_common()),
    ]
    referees = [
        build_referee_profile_spec(referee_id=900, **_common()),
        build_referee_profile_spec(referee_id=901, **_common()),
    ]

    assert [spec.key.target_id for spec in pages] == [
        "last:0",
        "last:1",
        "next:0",
    ]
    assert [spec.key.target_id for spec in squads] == ["42", "44"]
    assert [spec.key.target_id for spec in referees] == ["900", "901"]
    assert len({spec.key for spec in [*pages, *squads, *referees]}) == 7
    assert all(spec.paid_proxy is False for spec in [*pages, *squads, *referees])


@pytest.mark.unit
def test_season_plan_has_unique_normalized_and_raw_only_specs():
    specs = build_season_specs(
        last_pages=(0, 1),
        next_pages=(0,),
        **_common(),
    )
    assert len({spec.key for spec in specs}) == len(specs)
    assert {spec.key.endpoint for spec in specs} == {
        "schedule_last",
        "schedule_next",
        "standings_total",
        "rounds",
        "cup_trees",
        "participants",
    }
    # #1367: the season fields are normalized now; no planned season endpoint
    # is raw-only any more (squads is not planned, #1357).
    assert {spec.key.endpoint for spec in specs if spec.raw_only} == set()


@pytest.mark.unit
def test_raw_only_endpoint_spec_is_parserless_but_standard_specs_are_not():
    # #1367: rounds is normalized; squads is the one remaining raw-only spec.
    normalized = build_rounds_spec(**_common())
    assert normalized.raw_only is False
    assert set(normalized.parsers) == {"rounds"}
    raw = build_squad_spec(team_id=42, **_common())
    assert raw.raw_only is True
    assert raw.parsers == {}
    with pytest.raises(ValueError, match="at least one parser"):
        EndpointSpec(
            key=raw.key,
            url=raw.url,
            schema_validator=raw.schema_validator,
            empty_predicate=raw.empty_predicate,
            parsers={},
            paid_proxy=False,
        )
    with pytest.raises(ValueError, match="must not declare parsers"):
        EndpointSpec(
            key=raw.key,
            url=raw.url,
            schema_validator=raw.schema_validator,
            empty_predicate=raw.empty_predicate,
            parsers={"fake": lambda payload: [{}]},
            paid_proxy=False,
            raw_only=True,
        )


@pytest.mark.unit
def test_fixture_offline_replay_retains_exact_raw_without_fake_tables(tmp_path):
    raw_store = _raw_store(tmp_path)
    sink = RecordingSink()
    specs = _specs()
    for spec in specs:
        body = FIXTURE_PATHS[spec.key.endpoint].read_bytes()
        _seed_raw(raw_store, spec, body)

    engine, transport = _engine(tmp_path, raw_store=raw_store, sink=sink)
    results = replay_season_specs(engine, specs)
    by_endpoint = {result.manifest.key.endpoint: result for result in results}

    assert transport.calls == 0
    assert by_endpoint["schedule_last"].manifest.row_count == 2
    assert by_endpoint["schedule_next"].manifest.status == (
        ManifestStatus.LEGITIMATE_EMPTY
    )
    assert by_endpoint["standings_total"].manifest.row_count == 4
    # #1367: rounds/cup_trees/participants/referee_profile are normalized;
    # the deferred sink receives their datasets for materialization.
    assert {key.endpoint for key, _, _ in sink.calls} == {
        "schedule_last",
        "standings_total",
        "rounds",
        "cup_trees",
        "participants",
        "referee_profile",
    }
    normalized_row_counts = {
        "rounds": 3,
        "cup_trees": 2,
        "participants": 2,
        "referee_profile": 1,
    }
    for endpoint, expected_rows in normalized_row_counts.items():
        result = by_endpoint[endpoint]
        body = FIXTURE_PATHS[endpoint].read_bytes()
        assert result.manifest.status == ManifestStatus.SUCCESS
        assert result.manifest.row_count == expected_rows
        assert result.datasets[endpoint].row_count == expected_rows
        assert result.replay_hit is True
        assert result.raw.content_hash == hashlib.sha256(body).hexdigest()
        stored, record = raw_store.load_bytes(result.raw.target)
        assert stored == body
        assert record.content_hash == result.raw.content_hash

    # squads stays raw-only (#1357): retained raw, no normalized datasets.
    squads = by_endpoint["squads"]
    body = FIXTURE_PATHS["squads"].read_bytes()
    assert squads.manifest.status == ManifestStatus.SUCCESS
    assert squads.manifest.row_count == 1  # one retained raw payload unit
    assert squads.datasets == {}
    assert squads.replay_hit is True
    assert squads.raw.content_hash == hashlib.sha256(body).hexdigest()
    stored, record = raw_store.load_bytes(squads.raw.target)
    assert stored == body
    assert record.content_hash == squads.raw.content_hash


@pytest.mark.unit
@pytest.mark.parametrize(
    ("builder", "payload"),
    [
        (
            lambda: build_schedule_page_spec(direction="last", page=0, **_common()),
            {"events": [{"id": 1, "season": {"id": SEASON_ID}}]},
        ),
        (
            lambda: build_standings_total_spec(**_common()),
            {"standings": [{"type": "total", "rows": {}}]},
        ),
        (lambda: build_rounds_spec(**_common()), {"rounds": {}}),
        (
            lambda: build_referee_profile_spec(referee_id=900, **_common()),
            {"referee": {"id": 901, "name": "Wrong referee"}},
        ),
    ],
)
def test_schema_drift_replays_to_schema_error_with_raw_lineage(
    tmp_path,
    builder,
    payload,
):
    spec = builder()
    raw_store = _raw_store(tmp_path)
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    _seed_raw(raw_store, spec, body)
    engine, transport = _engine(tmp_path, raw_store=raw_store)

    result = replay_season_specs(engine, [spec])[0]

    assert transport.calls == 0
    assert result.manifest.status == ManifestStatus.SCHEMA_ERROR
    assert result.manifest.raw_content_hash == hashlib.sha256(body).hexdigest()


@pytest.mark.unit
@pytest.mark.parametrize(
    ("builder", "payload"),
    [
        (
            lambda: build_schedule_page_spec(direction="next", page=0, **_common()),
            {"events": [], "hasNextPage": False},
        ),
        (lambda: build_rounds_spec(**_common()), {"rounds": []}),
        (
            lambda: build_referee_profile_spec(referee_id=900, **_common()),
            {"referee": None},
        ),
    ],
)
def test_structurally_valid_empty_payloads_are_terminal_and_raw_backed(
    tmp_path,
    builder,
    payload,
):
    spec = builder()
    raw_store = _raw_store(tmp_path)
    body = json.dumps(payload).encode("utf-8")
    _seed_raw(raw_store, spec, body)
    sink = RecordingSink()
    engine, transport = _engine(tmp_path, raw_store=raw_store, sink=sink)

    result = replay_season_specs(engine, [spec])[0]

    assert transport.calls == 0
    assert result.manifest.status == ManifestStatus.LEGITIMATE_EMPTY
    assert result.manifest.row_count == 0
    assert result.manifest.raw_content_hash == hashlib.sha256(body).hexdigest()
    assert sink.calls == []


@pytest.mark.unit
def test_network_free_planner_follows_every_stored_schedule_page(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    pages = [
        (
            build_schedule_page_spec(direction="last", page=0, **_common()),
            _schedule_payload([14000001, 14000002], has_next=True),
        ),
        (
            build_schedule_page_spec(direction="last", page=1, **_common()),
            _schedule_payload([14000003], has_next=False),
        ),
        (
            build_schedule_page_spec(direction="next", page=0, **_common()),
            _schedule_payload([], has_next=False),
        ),
    ]
    for spec, payload in pages:
        _seed_json(raw_store, spec, payload)

    plan = plan_season_partition(raw_store, manifest, **_common())

    schedule_targets = [
        spec.key.target_id
        for spec in plan.specs
        if spec.key.endpoint.startswith("schedule_")
    ]
    assert schedule_targets == ["last:0", "last:1", "next:0"]
    assert plan.schedule_event_ids == ("14000001", "14000002", "14000003")
    assert not {page[0].key for page in pages}.intersection(plan.missing_raw_keys)


@pytest.mark.unit
def test_large_season_retains_continuation_after_fifty_schedule_pages(tmp_path):
    """#1730: replay the observed 26947/92699 shape without source calls."""
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    common = dict(_common(), source_tournament_id=26947, source_season_id=92699)
    for page in range(50):
        payload = _schedule_payload(range(17_000_000 + page * 30, 17_000_030 + page * 30), has_next=True)
        for event in payload["events"]:
            event["season"]["id"] = 92699
            event["tournament"] = {"uniqueTournament": {"id": 26947}}
        _seed_json(raw_store, build_schedule_page_spec(direction="last", page=page, **common), payload)
    plan = plan_season_partition(raw_store, manifest, max_pages=50, **common)
    # Stored page49 promises page50. It must remain unfinished rather than
    # fail at the supported chunk boundary or silently claim completeness.
    assert plan.complete is False
    assert plan.schedule_chunk.last == (50, 75)
    assert plan.schedule_chunk.next == (0, 25)
    assert plan.schedule_frontier == (50, 0)
    assert not plan.match_phase_ready
    assert not plan.player_universe_ready


@pytest.mark.parametrize("direction", ["last", "next"])
def test_signed_schedule_window_stops_then_resumes_beyond_fifty(tmp_path, direction):
    store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    other = "next" if direction == "last" else "last"
    _seed_json(store, build_schedule_page_spec(direction=other, page=0, **_common()),
               _schedule_payload([], has_next=False))
    initial = plan_season_partition(store, manifest, **_common())
    chunk = initial.schedule_chunk
    assert getattr(chunk, direction) == (0, 50)
    for page in range(50):
        _seed_json(store, build_schedule_page_spec(direction=direction, page=page, **_common()),
                   _schedule_payload([14_000_000 + page], has_next=True))
    bounded = plan_season_partition(store, manifest, schedule_chunk=chunk, **_common())
    assert not bounded.complete and not bounded.match_phase_ready and not bounded.player_universe_ready
    assert bounded.schedule_frontier[("last", "next").index(direction)] == 50
    assert [key.target_id for key in bounded.deferred_schedule_keys] == [f"{direction}:50"]
    assert not any(key.endpoint.startswith("schedule_") for key in bounded.missing_raw_keys)
    # Restart with no in-process state. Native raw is the cursor; pending
    # manifests do not buy already retained pages again.
    resumed = plan_season_partition(store, InMemoryManifestStore(), **_common())
    assert getattr(resumed.schedule_chunk, direction) == (50, 100)
    for page in range(50, 56):
        _seed_json(store, build_schedule_page_spec(direction=direction, page=page, **_common()),
                   _schedule_payload([14_000_000 + page], has_next=page < 55))
    for spec in _specs():
        if not spec.key.endpoint.startswith("schedule_"):
            _seed_json(store, spec, _payload(FIXTURE_PATHS[spec.key.endpoint]))
    complete_raw = plan_season_partition(store, manifest, schedule_chunk=resumed.schedule_chunk, **_common())
    assert complete_raw.schedule_chain_complete
    engine, transport = _engine(tmp_path, raw_store=store)
    replayed = replay_season_specs(engine, complete_raw.specs)
    materialized = materialize_season_partition(
        complete_raw, replayed, canonical_league="ENG-Premier League", canonical_season="2526",
    )
    assert transport.calls == 0
    assert len(materialized.schedule_rows) == 56
    assert materialized.endpoint_completeness == 1.0


def test_chunk_prefix_proof_rejects_changed_or_missing_raw(tmp_path):
    store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    first = build_schedule_page_spec(direction="last", page=0, **_common())
    _seed_json(store, first, _schedule_payload([14000001], has_next=True))
    plan = plan_season_partition(store, manifest, **_common())
    _seed_json(store, first, _schedule_payload([14000002], has_next=True))
    with pytest.raises(SeasonPlanningError, match="raw-prefix proof changed"):
        plan_season_partition(store, manifest, schedule_chunk=plan.schedule_chunk, **_common())
    empty = _raw_store(tmp_path / "lost-prefix")
    with pytest.raises(SeasonPlanningError, match="lost its raw prefix"):
        plan_season_partition(empty, manifest, schedule_chunk=plan.schedule_chunk, **_common())


@pytest.mark.parametrize("empty", [False, True])
def test_nonterminal_repeated_or_empty_page_stops_without_extending_plan(tmp_path, empty):
    store = _raw_store(tmp_path)
    for page in range(2):
        _seed_json(store, build_schedule_page_spec(direction="last", page=page, **_common()),
                   _schedule_payload([] if empty else [14000001], has_next=True))
    expected = "stored schema rejected" if empty else "repeated or empty nonterminal page"
    with pytest.raises(SeasonPlanningError, match=expected):
        plan_season_partition(store, InMemoryManifestStore(), **_common())


@pytest.mark.parametrize("profile_case", [None, "json", "identity", "storage", "lineage"])
@pytest.mark.parametrize("flush_failure", [False, True])
def test_runner_commits_raw_chunk_without_publishing_partial_season(tmp_path, monkeypatch, flush_failure, profile_case):
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore.manifest import BatchingManifestStore
    from scrapers.sofascore.season_chunks import encode_season_chunk_unit
    from scrapers.sofascore.workload_plan import qualify_work_unit

    store = _raw_store(tmp_path)
    chunk = plan_season_partition(store, InMemoryManifestStore(), **_common()).schedule_chunk
    profile = build_referee_profile_spec(referee_id=791840, **_common())
    if profile_case:
        body = {"json": b'{"referee":', "lineage": b'{"referee":',
                "identity": b'{"referee":{"id":789719}}',
                "storage": b'{"referee":{"id":791840}}'}[profile_case]
        _seed_raw(store, profile, body)
    for page in range(25):
        payload = _schedule_payload([14_000_000 + page], has_next=True)
        if page == 0 and profile_case:
            payload["events"][0]["referee"] = {"id": 791840, "name": "R"}
        _seed_json(store, build_schedule_page_spec(direction="last", page=page, **_common()), payload)
    _seed_json(store, build_schedule_page_spec(direction="next", page=0, **_common()),
               _schedule_payload([], has_next=False))
    for spec in _specs():
        if not spec.key.endpoint.startswith("schedule_"):
            _seed_json(store, spec, _payload(FIXTURE_PATHS[spec.key.endpoint]))
    engine, transport = _engine(tmp_path, raw_store=store, sink=DeferredCaptureSink())
    durable = InMemoryManifestStore()
    buffered = BatchingManifestStore(durable, max_pending=200)
    if profile_case == "storage":
        original_upsert = durable.upsert
        def upsert(record):
            if record.key == profile.key:
                raise OSError("referee manifest storage unavailable")
            return original_upsert(record)
        monkeypatch.setattr(durable, "upsert", upsert)
    if profile_case == "lineage":
        original_replay = __import__("scrapers.sofascore.season_pipeline", fromlist=["replay_season_specs"]).replay_season_specs
        def replay(engine, specs):
            return [replace(result, raw=replace(result.raw, content_hash="wrong"))
                    if result.manifest.key == profile.key else result
                    for result in original_replay(engine, specs)]
        monkeypatch.setattr("scrapers.sofascore.season_pipeline.replay_season_specs", replay)
    engine.manifest_store = buffered
    runtime = CaptureRuntime(engine=engine, raw_store=store, manifest_store=buffered)
    monkeypatch.setattr(runner, "_write_results", lambda path, payload: Path(path).write_text(json.dumps(payload)))
    if flush_failure:
        monkeypatch.setattr(buffered, "flush", lambda: (_ for _ in ()).throw(RuntimeError("injected flush failure")))
    monkeypatch.setattr(runner, "_source_context", lambda *_: (TOURNAMENT_ID, SEASON_ID))
    allocation = SimpleNamespace(units=(qualify_work_unit("ENG-Premier League:2526", encode_season_chunk_unit(chunk)),))
    signed = SimpleNamespace(dag_id="dag_backfill_sofascore_all_mens", freshness_key=lambda scope: FRESHNESS if scope == "season" else "final")
    output = tmp_path / "chunk-result.json"
    with (
        patch("scrapers.sofascore.SofaScoreScraper") as publish,
        patch("scrapers.sofascore.pipeline.finalize_materialized_results") as finalize,
    ):
        rc = runner._run_season_capture_engine(
            ["ENG-Premier League"], 2025, str(output), force_replace=False,
            entity="season_capture", capture_runtime=runtime, offline_replay=True,
            workload_plan=signed, workload_allocations=(allocation,),
        )
    result = json.loads(output.read_text())
    assert transport.calls == 0
    publish.assert_not_called()
    finalize.assert_not_called()
    if flush_failure or profile_case in {"storage", "lineage"}:
        assert rc == 1 and "partial" not in result
    else:
        assert rc == 0, result.get("errors")
        if profile_case:
            assert durable.get(profile.key).status == ManifestStatus.SCHEMA_ERROR
            assert store.load_bytes(profile.raw_target)[0] == body
        assert result["partial"]["continuation"] == {"last": 25, "next": None}
        assert result["partial"]["raw_manifest_committed"] is True
        assert result["manifest_committed"] is False
        assert result["endpoint_completeness"] == 0.0
        for page in range(25):
            spec = build_schedule_page_spec(direction="last", page=page, **_common())
            record = durable.get(spec.key)
            assert record.raw_content_hash and not record.is_terminal
            assert record.error_type == "DeferredMaterialization"


@pytest.mark.unit
def test_schedule_404_is_legitimate_empty_on_seed_and_promised_pages():
    """#1351: a 404 further down the chain means the chain ended (as in
    ``schedule_refresh``); it used to be a retryable failure that reddened the
    league every day."""
    seed = build_schedule_page_spec(direction="next", page=0, **_common())
    promised = build_schedule_page_spec(direction="next", page=1, **_common())

    assert 404 in seed.legitimate_empty_http_statuses
    assert 404 in promised.legitimate_empty_http_statuses
    assert seed.not_supported_http_statuses == ()
    assert promised.not_supported_http_statuses == ()


@pytest.mark.unit
@pytest.mark.parametrize("page", [0, 1])
def test_schedule_terminal_404_closes_direction_without_json(tmp_path, page):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    if page:
        # The promised page exists in the plan only after ``hasNextPage``.
        _seed_json(
            raw_store,
            build_schedule_page_spec(direction="next", page=0, **_common()),
            _schedule_payload([14000001], has_next=True),
        )
    seed = build_schedule_page_spec(direction="next", page=page, **_common())
    raw = raw_store.store_bytes(
        seed.raw_target,
        b'{"error":"not found"}',
        request_url=seed.url,
        http_status=404,
        response_headers={"content-type": "application/json"},
    )
    manifest.upsert(
        EndpointManifest(
            key=seed.key,
            status=ManifestStatus.LEGITIMATE_EMPTY,
            run_id="season-empty-direction",
            task_id="season",
            attempts=1,
            row_count=0,
            http_status=404,
            raw_content_hash=raw.content_hash,
            raw_blob_key=raw.blob_key,
            request_url=seed.url,
        )
    )

    plan = plan_season_partition(raw_store, manifest, **_common())

    assert seed.key not in plan.pending_keys
    assert seed.key not in plan.missing_raw_keys
    assert all(
        not (
            spec.key.endpoint == "schedule_next"
            and spec.key.target_id not in {"next:0", f"next:{page}"}
        )
        for spec in plan.specs
    )


@pytest.mark.unit
def test_missing_promised_schedule_page_stays_planned_and_nonterminal(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    last_zero = build_schedule_page_spec(direction="last", page=0, **_common())
    next_zero = build_schedule_page_spec(direction="next", page=0, **_common())
    _seed_json(
        raw_store,
        last_zero,
        _schedule_payload([14000001], has_next=True),
    )
    _seed_json(raw_store, next_zero, _schedule_payload([], has_next=False))

    plan = plan_season_partition(raw_store, manifest, **_common())
    promised = next(
        spec.key
        for spec in plan.specs
        if spec.key.endpoint == "schedule_last" and spec.key.target_id == "last:1"
    )

    assert promised in plan.pending_keys
    assert promised in plan.missing_raw_keys
    assert plan.complete is False
    assert all(spec.key.target_id != "last:2" for spec in plan.specs)

    bounded = plan_season_partition(raw_store, manifest, max_pages=1, **_common())
    assert bounded.complete is False
    assert promised in bounded.pending_keys
    assert bounded.schedule_chunk.last == (1, 2)


@pytest.mark.unit
def test_promised_schedule_page_404_replays_to_legitimate_empty_and_closes(
    tmp_path,
):
    """#1351: the promised page answered 404 once and its raw is stored; every
    later attempt replayed it at 0 traffic into ``retryable_failure``. Now the
    free replay ends the chain: the page is ``legitimate_empty``, the direction
    is closed and the season is publishable."""
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    last_zero = build_schedule_page_spec(direction="last", page=0, **_common())
    last_one = build_schedule_page_spec(direction="last", page=1, **_common())
    _seed_json(raw_store, last_zero, _schedule_payload([14000001], has_next=True))
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="next", page=0, **_common()),
        _schedule_payload([], has_next=False),
    )
    raw = raw_store.store_bytes(
        last_one.raw_target,
        b'{"error":{"code":404,"message":"Not Found"}}',
        request_url=last_one.url,
        http_status=404,
        response_headers={"content-type": "application/json"},
    )
    manifest.upsert(
        EndpointManifest(
            key=last_one.key,
            status=ManifestStatus.RETRYABLE_FAILURE,
            run_id="earlier-attempt",
            task_id="season",
            attempts=1,
            row_count=0,
            http_status=404,
            raw_content_hash=raw.content_hash,
            raw_blob_key=raw.blob_key,
            request_url=last_one.url,
            error_type="TransportError",
            error_message="unexpected SofaScore HTTP status 404",
        )
    )
    engine, transport = _engine(
        tmp_path, raw_store=raw_store, manifest_store=manifest
    )

    before = plan_season_partition(raw_store, manifest, **_common())
    assert last_one.key in before.pending_keys
    replay_season_specs(engine, [last_one])
    after = plan_season_partition(raw_store, manifest, **_common())

    assert transport.calls == 0
    assert manifest.get(last_one.key).status == ManifestStatus.LEGITIMATE_EMPTY
    assert last_one.key not in after.pending_keys
    assert last_one.key not in after.missing_raw_keys
    assert all(spec.key.target_id != "last:2" for spec in after.specs)


@pytest.mark.unit
def test_planner_expands_referees_but_never_plans_squads(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="last", page=0, **_common()),
        _schedule_payload([14000001], has_next=False),
    )
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="next", page=0, **_common()),
        _schedule_payload([], has_next=False),
    )
    _seed_json(
        raw_store,
        build_participants_spec(**_common()),
        {
            "teams": [
                {"id": 44, "name": "Liverpool"},
                {"id": 42, "name": "Arsenal"},
                {"id": 42, "name": "Arsenal"},
            ]
        },
    )
    _seed_full_event_referee(
        raw_store,
        event_id=14000001,
        referee_id=900,
        freshness_key="event-final-v2",
    )

    plan = plan_season_partition(
        raw_store,
        manifest,
        event_freshness_key="event-final-v2",
        **_common(),
    )

    assert plan.team_ids == ("42", "44")
    assert plan.referee_ids == ("900",)
    # #1357: the season-scoped squad route is dead (404) -> never planned.
    assert not [spec for spec in plan.specs if spec.key.endpoint == "squads"]
    assert [
        spec.key.target_id
        for spec in plan.specs
        if spec.key.endpoint == "referee_profile"
    ] == ["900"]


@pytest.mark.unit
def test_referee_profile_accepts_the_sources_own_canonicalised_id():
    # ``/referee/786094`` answers 200 with the merged profile 774129, carrying
    # the slug the source itself embeds as 786094 in its event pages (#1081).
    canonicalised = {"referee": {"id": 774129, "slug": "benoit-millot"}}
    with_evidence = build_referee_profile_spec(
        referee_id=786094,
        expected_slugs=("benoit-millot",),
        **_common(),
    )
    without_evidence = build_referee_profile_spec(referee_id=786094, **_common())

    assert with_evidence.schema_validator(canonicalised) is True
    # No slug evidence leaves the strict id check as the only guard there is.
    assert without_evidence.schema_validator(canonicalised) is False
    # The alias never becomes the target: we still asked 786094 and file it there.
    assert with_evidence.key.target_id == "786094"
    assert with_evidence.url.endswith("/referee/786094")


@pytest.mark.unit
def test_referee_profile_still_rejects_another_referees_page():
    spec = build_referee_profile_spec(
        referee_id=786094,
        expected_slugs=("benoit-millot",),
        **_common(),
    )

    # A proxy handing us somebody else's page carries somebody else's slug.
    assert (
        spec.schema_validator({"referee": {"id": 52599, "slug": "clement-turpin"}})
        is False
    )
    # A foreign id with no slug at all proves nothing and stays rejected.
    assert spec.schema_validator({"referee": {"id": 774129}}) is False
    assert spec.schema_validator({"referee": {"id": 786094}}) is True
    assert spec.schema_validator({"referee": None}) is True
    assert spec.schema_validator({"other": 1}) is False


@pytest.mark.unit
def test_stored_canonicalised_referee_profile_does_not_abort_planning(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="last", page=0, **_common()),
        _schedule_payload([14000001], has_next=False),
    )
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="next", page=0, **_common()),
        _schedule_payload([], has_next=False),
    )
    _seed_full_event_referee(
        raw_store,
        event_id=14000001,
        referee_id=786094,
        freshness_key="event-final-v2",
        referee_slug="benoit-millot",
    )
    _seed_json(
        raw_store,
        build_referee_profile_spec(referee_id=786094, **_common()),
        {"referee": {"id": 774129, "slug": "benoit-millot", "name": "Benoît Millot"}},
    )

    # Before #1081 this raised SeasonPlanningError and took the whole DAG down.
    plan = plan_season_partition(
        raw_store,
        manifest,
        event_freshness_key="event-final-v2",
        **_common(),
    )

    spec = next(
        item for item in plan.specs if item.key.endpoint == "referee_profile"
    )
    assert plan.referee_ids == ("786094",)
    assert spec.key.target_id == "786094"
    assert spec.schema_validator(
        {"referee": {"id": 774129, "slug": "benoit-millot"}}
    ) is True
    # The stored payload now reads as usable evidence, so it replays instead of
    # asking the paid pool for a page the source will canonicalise again.
    assert spec.key not in plan.missing_raw_keys


@pytest.mark.unit
def test_empty_participants_cannot_prove_player_universe(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    evidence = _payload(PLAYER_EVIDENCE_CASES)
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="last", page=0, **_common()),
        _schedule_payload([14000001], has_next=False),
    )
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="next", page=0, **_common()),
        _schedule_payload([], has_next=False),
    )
    participants = build_participants_spec(**_common())
    _seed_json(raw_store, participants, evidence["empty_participants"])

    plan = plan_season_partition(raw_store, manifest, **_common())

    assert plan.team_ids == ("42", "44")
    assert participants.key in plan.pending_keys
    assert not [spec for spec in plan.specs if spec.key.endpoint == "squads"]
    assert plan.player_universe_evidence_gaps == (
        "participants returned no teams; squad universe is unproven",
    )
    assert plan.complete is False
    with pytest.raises(SeasonPlanningError, match="evidence is incomplete"):
        squad_player_ids(raw_store, plan)


@pytest.mark.unit
def test_partial_participants_stay_incomplete_without_planning_squads(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    evidence = _payload(PLAYER_EVIDENCE_CASES)
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="last", page=0, **_common()),
        _schedule_payload([14000001], has_next=False),
    )
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="next", page=0, **_common()),
        _schedule_payload([], has_next=False),
    )
    participants = build_participants_spec(**_common())
    _seed_json(raw_store, participants, evidence["partial_participants"])
    _seed_json(
        raw_store,
        build_squad_spec(team_id=42, **_common()),
        evidence["nonempty_squad"],
    )

    plan = plan_season_partition(raw_store, manifest, **_common())
    missing_squad = build_squad_spec(team_id=44, **_common()).key

    assert plan.team_ids == ("42", "44")
    assert participants.key in plan.pending_keys
    # #1357: a missing squad is neither pending nor a paid request any more.
    assert missing_squad not in plan.pending_keys
    assert missing_squad not in plan.missing_raw_keys
    assert plan.player_universe_evidence_gaps == (
        "participants omitted scheduled team ids: 44",
    )
    assert plan.complete is False


@pytest.mark.unit
def test_disabled_bracket_placeholders_stay_out_of_team_universe(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    evidence = _payload(PLAYER_EVIDENCE_CASES)
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="last", page=0, **_common()),
        _payload(FIXTURE_PATHS["schedule_last"]),
    )
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="next", page=0, **_common()),
        _payload(CUP_BRACKET_NEXT_PAGE),
    )
    _seed_json(
        raw_store,
        build_participants_spec(**_common()),
        evidence["full_participants"],
    )

    plan = plan_season_partition(raw_store, manifest, **_common())

    assert plan.team_ids == ("17", "33", "42", "44")
    assert not [spec for spec in plan.specs if spec.key.endpoint == "squads"]
    assert plan.placeholder_team_ids == ("999901", "999902")
    assert plan.player_universe_evidence_gaps == ()
    assert "14000101" in plan.schedule_event_ids


@pytest.mark.unit
def test_unfinished_cup_bracket_plan_completes_without_placeholder_squads(
    tmp_path,
):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    evidence = _payload(PLAYER_EVIDENCE_CASES)
    _seed_complete_partition_roots(
        raw_store,
        schedule_next_payload=_payload(CUP_BRACKET_NEXT_PAGE),
    )
    initial = plan_season_partition(raw_store, manifest, **_common())
    _seed_stored_squads(
        raw_store,
        initial.team_ids,
        json.dumps(evidence["nonempty_squad"]).encode(),
    )
    for spec in initial.specs:
        if spec.key.endpoint == "referee_profile":
            _seed_raw(raw_store, spec, FIXTURE_PATHS["referee_profile"].read_bytes())
    engine, transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
    )
    replay_season_specs(engine, initial.specs)

    committed = plan_season_partition(raw_store, manifest, **_common())

    assert committed.complete is True
    assert committed.team_ids == ("17", "33", "42", "44")
    assert committed.placeholder_team_ids == ("999901", "999902")
    assert squad_player_ids(raw_store, committed) == ("1001", "1002")

    materialized = replay_season_partition(
        engine,
        committed,
        canonical_league="ENG-Premier League",
        canonical_season="2025/26",
    )
    assert transport.calls == 0
    # Two played rows from schedule_last plus the retained placeholder final.
    assert len(materialized.schedule_rows) == 3
    assert {row["game_id"] for row in materialized.schedule_rows} == {
        14000001,
        14000002,
        14000101,
    }


@pytest.mark.unit
def test_missing_real_participant_still_blocks_plan_with_placeholders_filtered(
    tmp_path,
):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    evidence = _payload(PLAYER_EVIDENCE_CASES)
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="last", page=0, **_common()),
        _schedule_payload([14000001], has_next=False),
    )
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="next", page=0, **_common()),
        _payload(CUP_BRACKET_NEXT_PAGE),
    )
    participants = build_participants_spec(**_common())
    _seed_json(raw_store, participants, evidence["partial_participants"])

    plan = plan_season_partition(raw_store, manifest, **_common())

    assert plan.player_universe_evidence_gaps == (
        "participants omitted scheduled team ids: 44",
    )
    assert participants.key in plan.pending_keys
    assert plan.complete is False
    assert plan.team_ids == ("42", "44")


@pytest.mark.unit
def test_mixed_event_keeps_real_disabled_false_team_and_drops_placeholder(
    tmp_path,
):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    mixed_event = {
        "id": 14000201,
        "season": {"id": SEASON_ID, "name": "Premier League 25/26", "year": "25/26"},
        "status": {"type": "notstarted"},
        "startTimestamp": 1782000000,
        "homeTeam": {"id": 42, "name": "Arsenal", "gender": "M", "disabled": False},
        "awayTeam": _placeholder_team(999901),
        "referee": {"id": 900, "name": "Referee 900"},
        "roundInfo": {"round": 30},
    }
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="last", page=0, **_common()),
        {"events": [mixed_event], "hasNextPage": False},
    )
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="next", page=0, **_common()),
        _schedule_payload([], has_next=False),
    )
    _seed_json(
        raw_store,
        build_participants_spec(**_common()),
        {"teams": [{"id": 42, "name": "Arsenal", "gender": "M"}]},
    )

    plan = plan_season_partition(raw_store, manifest, **_common())

    assert plan.team_ids == ("42",)
    assert plan.placeholder_team_ids == ("999901",)
    assert plan.player_universe_evidence_gaps == ()
    # The placeholder-side skip must stay per-side: the event's embedded
    # referee is still planned even when one bracket slot is unresolved.
    assert plan.referee_ids == ("900",)


@pytest.mark.unit
def test_stored_empty_squad_is_not_planned_and_adds_no_players(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    evidence = _payload(PLAYER_EVIDENCE_CASES)
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="last", page=0, **_common()),
        _schedule_payload([14000001], has_next=False),
    )
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="next", page=0, **_common()),
        _schedule_payload([], has_next=False),
    )
    _seed_json(
        raw_store,
        build_participants_spec(**_common()),
        {
            "teams": [
                {"id": 42, "name": "Arsenal"},
                {"id": 44, "name": "Liverpool"},
            ]
        },
    )
    _seed_json(
        raw_store,
        build_squad_spec(team_id=42, **_common()),
        evidence["nonempty_squad"],
    )
    empty_squad = build_squad_spec(team_id=44, **_common())
    _seed_json(raw_store, empty_squad, evidence["empty_squad"])

    plan = plan_season_partition(raw_store, manifest, **_common())

    # #1357: squads are not planned, so an empty stored squad is no gap; the
    # stored non-empty squad of team 42 still contributes its players.
    assert empty_squad.key not in plan.pending_keys
    assert plan.player_universe_evidence_gaps == ()
    assert squad_player_ids(raw_store, plan) == ("1001", "1002")


@pytest.mark.unit
def test_source_unsupported_season_squads_do_not_fake_historical_rosters(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    _seed_complete_partition_roots(raw_store)
    preliminary = plan_season_partition(raw_store, manifest, **_common())
    # #1357: not planned any more; 404s stored by older runs must stay inert.
    squad_specs = [
        build_squad_spec(team_id=team_id, **_common())
        for team_id in preliminary.team_ids
    ]
    assert squad_specs

    for spec in squad_specs:
        raw = raw_store.store_bytes(
            spec.raw_target,
            b'{"error":"not found"}',
            request_url=spec.url,
            http_status=404,
            response_headers={"content-type": "application/json"},
        )
        manifest.upsert(
            EndpointManifest(
                key=spec.key,
                status=ManifestStatus.NOT_SUPPORTED,
                run_id="season-squad-unsupported",
                task_id="season",
                attempts=1,
                row_count=0,
                http_status=404,
                raw_content_hash=raw.content_hash,
                raw_blob_key=raw.blob_key,
                request_url=spec.url,
            )
        )

    plan = plan_season_partition(raw_store, manifest, **_common())

    assert plan.player_universe_evidence_gaps == ()
    assert squad_player_ids(raw_store, plan) == ()


@pytest.mark.unit
def test_full_team_and_squad_evidence_builds_nonempty_universe(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    evidence = _payload(PLAYER_EVIDENCE_CASES)
    _seed_complete_partition_roots(raw_store)
    initial = plan_season_partition(raw_store, manifest, **_common())
    _seed_stored_squads(
        raw_store,
        initial.team_ids,
        json.dumps(evidence["nonempty_squad"]).encode(),
    )
    for spec in initial.specs:
        if spec.key.endpoint == "referee_profile":
            _seed_raw(raw_store, spec, FIXTURE_PATHS["referee_profile"].read_bytes())
    engine, _ = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
    )
    replay_season_specs(engine, initial.specs)

    committed = plan_season_partition(raw_store, manifest, **_common())

    assert committed.complete is True
    assert committed.player_universe_evidence_gaps == ()
    assert committed.team_ids == ("17", "33", "42", "44")
    assert squad_player_ids(raw_store, committed) == ("1001", "1002")


@pytest.mark.unit
def test_raw_squads_expand_complete_profile_universe(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    plan = _complete_plan_with_expansion_raw(raw_store, manifest)

    assert squad_player_ids(raw_store, plan) == ("1001", "1002")


@pytest.mark.unit
def test_whole_partition_offline_replay_materializes_with_zero_network(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    plan = _complete_plan_with_expansion_raw(raw_store, manifest)
    engine, transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
    )

    materialized = replay_season_partition(
        engine,
        plan,
        canonical_league="ENG-Premier League",
        canonical_season="2025/26",
    )

    assert transport.calls == 0
    assert len(materialized.schedule_rows) == 2
    assert len(materialized.standings_rows) == 4
    assert [row["round_id"] for row in materialized.rounds_rows] == ["1", "2", "3"]
    assert len(materialized.cup_trees_rows) == 2
    assert len(materialized.participants_rows) == _full_participants_team_count()
    assert [row["requested_referee_id"] for row in materialized.referee_profile_rows] == [
        "900"
    ]
    assert materialized.endpoint_completeness == 1.0
    assert all(
        row["league"] == "ENG-Premier League"
        and row["season"] == "2025/26"
        and row["raw_content_hash"]
        and row["raw_blob_key"]
        for row in (
            *materialized.schedule_rows,
            *materialized.standings_rows,
        )
    )
    assert {key.endpoint for key in materialized.raw_lineage} == {
        "schedule_last",
        "schedule_next",
        "standings_total",
        "rounds",
        "cup_trees",
        "participants",
        "referee_profile",
    }

    resumed = plan_season_partition(raw_store, manifest, **_common())
    assert resumed.complete is True
    assert resumed.pending_keys == ()
    assert resumed.missing_raw_keys == ()


@pytest.mark.unit
def test_optional_standings_not_supported_does_not_break_partition_replay(
    tmp_path,
):
    raw_store = _raw_store(tmp_path)
    common = _common()
    standings = build_standings_total_spec(**common)
    manifest = InMemoryManifestStore(
        [
            EndpointManifest(
                key=standings.key,
                status=ManifestStatus.NOT_SUPPORTED,
                run_id="cup-capture",
                task_id="season",
                attempts=1,
                row_count=0,
                http_status=404,
            )
        ]
    )
    seeded = [
        (
            build_schedule_page_spec(direction="last", page=0, **common),
            _payload(FIXTURE_PATHS["schedule_last"]),
        ),
        (
            build_schedule_page_spec(direction="next", page=0, **common),
            _payload(FIXTURE_PATHS["schedule_next"]),
        ),
        (build_rounds_spec(**common), {"rounds": []}),
        (build_cup_trees_spec(**common), {"cupTrees": []}),
        (
            build_participants_spec(**common),
            _payload(PLAYER_EVIDENCE_CASES)["full_participants"],
        ),
    ]
    for spec, payload in seeded:
        _seed_json(raw_store, spec, payload)

    plan = plan_season_partition(raw_store, manifest, **common)
    for spec in plan.specs:
        if spec.key.endpoint == "squads":
            _seed_json(
                raw_store,
                spec,
                _payload(PLAYER_EVIDENCE_CASES)["nonempty_squad"],
            )
    assert standings.key not in plan.pending_keys
    assert standings.key not in plan.missing_raw_keys
    engine, transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
    )

    materialized = replay_season_partition(
        engine,
        plan,
        canonical_league="INT-Cup",
        canonical_season="2025",
    )

    assert transport.calls == 0
    assert len(materialized.schedule_rows) == 2
    assert materialized.standings_rows == ()
    # #1367: legitimately empty season fields stay empty datasets.
    assert materialized.rounds_rows == ()
    assert materialized.cup_trees_rows == ()
    assert len(materialized.participants_rows) == _full_participants_team_count()
    assert materialized.referee_profile_rows == ()
    assert materialized.endpoint_statuses[standings.key] == (
        ManifestStatus.NOT_SUPPORTED
    )
    assert materialized.endpoint_completeness == 1.0


@pytest.mark.unit
def test_deferred_normalized_results_materialize_before_atomic_merge_finalize(
    tmp_path,
):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    plan = _complete_plan_with_expansion_raw(raw_store, manifest)
    sink = DeferredCaptureSink()
    engine, transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
        sink=sink,
    )

    results = replay_season_specs(engine, plan.specs)
    by_endpoint = {result.manifest.key.endpoint: result for result in results}
    assert transport.calls == 0
    assert by_endpoint["schedule_next"].manifest.status == (
        ManifestStatus.LEGITIMATE_EMPTY
    )
    # #1367: every normalized endpoint, the four season fields included, is
    # held by the deferred sink and reaches materialization nonterminal.
    assert all(
        by_endpoint[endpoint].manifest.status == ManifestStatus.RETRYABLE_FAILURE
        and by_endpoint[endpoint].manifest.error_type == "DeferredMaterialization"
        for endpoint in (
            "schedule_last",
            "standings_total",
            "rounds",
            "cup_trees",
            "participants",
            "referee_profile",
        )
    )

    materialized = materialize_season_partition(
        plan,
        results,
        canonical_league="ENG-Premier League",
        canonical_season="2025/26",
    )
    assert len(materialized.schedule_rows) == 2
    assert len(materialized.standings_rows) == 4
    assert [row["round_id"] for row in materialized.rounds_rows] == ["1", "2", "3"]
    assert len(materialized.cup_trees_rows) == 2
    assert len(materialized.participants_rows) == _full_participants_team_count()
    assert [row["requested_referee_id"] for row in materialized.referee_profile_rows] == [
        "900"
    ]
    assert {key.endpoint for key in materialized.deferred_keys} == {
        "schedule_last",
        "standings_total",
        "rounds",
        "cup_trees",
        "participants",
        "referee_profile",
    }
    assert materialized.endpoint_completeness == 1.0

    poisoned = list(results)
    index = next(
        i
        for i, result in enumerate(poisoned)
        if result.manifest.key.endpoint == "schedule_last"
    )
    poisoned[index] = replace(
        poisoned[index],
        manifest=replace(poisoned[index].manifest, error_type="RuntimeError"),
    )
    with pytest.raises(SeasonMaterializationError, match="nonterminal"):
        materialize_season_partition(
            plan,
            poisoned,
            canonical_league="ENG-Premier League",
            canonical_season="2025/26",
        )

    runtime = CaptureRuntime(engine, manifest, raw_store)
    finalize_materialized_results(runtime, results)
    assert all(manifest.get(key).is_terminal for key in materialized.deferred_keys)


@pytest.mark.unit
@pytest.mark.parametrize("has_finished_matches", [True, False])
def test_runner_offline_season_replay_merges_then_noops_without_browser(
    tmp_path,
    monkeypatch,
    has_finished_matches,
):
    from dags.scripts import run_sofascore_scraper as runner

    monkeypatch.setattr("utils.proxy_traffic.record_traffic_run", lambda *args, **kwargs: False)
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    _complete_plan_with_expansion_raw(raw_store, manifest)
    if not has_finished_matches:
        payload = _payload(FIXTURE_PATHS["schedule_last"])
        for event in payload["events"]:
            # Past starts remain visible; absence of finals is not proof of
            # a future season or a successful match phase.
            event["status"] = {"type": "notstarted"}
        _seed_json(raw_store, build_schedule_page_spec(
            direction="last", page=0, **_common(),
        ), payload)
    engine, transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
        sink=DeferredCaptureSink(),
    )
    runtime = CaptureRuntime(engine, manifest, raw_store)
    monkeypatch.setenv("SOFASCORE_SEASON_FRESHNESS_KEY", FRESHNESS)
    monkeypatch.setattr(
        runner,
        "_source_context",
        lambda *args: (TOURNAMENT_ID, SEASON_ID),
    )
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._add_metadata.side_effect = lambda frame, entity: frame.assign(
        _entity_type=entity,
        _ingested_at="fixture",
    )
    # Exercise the real runner -> BaseScraper -> SofaScoreIcebergWriter -> SqlCatalog path.
    # No browser or Trino connection is opened.
    pytest.importorskip("pyiceberg")
    from pyiceberg.catalog.sql import SqlCatalog
    from scrapers.base.base_scraper import BaseScraper
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
    from scrapers.base.trino_manager import TrinoTableManager
    from scrapers.sofascore import SofaScoreScraper, iceberg_writer
    from scrapers.sofascore.iceberg_writer import SofaScoreIcebergWriter

    monkeypatch.delenv("SOFASCORE_BRONZE_WRITER", raising=False)
    monkeypatch.setattr(
        TrinoTableManager,
        "__init__",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("Trino must not be called")),
    )
    warehouse = tmp_path / "season_offline_warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "season_offline_catalog.db"
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=lambda: SqlCatalog(
            "season_offline_replay_test",
            uri=f"sqlite:///{db_path}",
            warehouse=warehouse.as_uri(),
        )
    )
    monkeypatch.setattr(
        iceberg_writer,
        "get_sofascore_pyiceberg_writer",
        lambda **kwargs: pywriter,
    )
    writer = SofaScoreIcebergWriter(pyiceberg_writer=pywriter)
    scraper._iceberg_writer = writer
    scraper._stats = {"tables_written": []}
    scraper.SOURCE_NAME = "sofascore"
    scraper.save_to_iceberg.side_effect = lambda **kwargs: (
        SofaScoreScraper.save_to_iceberg(scraper, **kwargs)
    )
    scraper._build_partition_delete_filter.side_effect = (
        BaseScraper._build_partition_delete_filter
    )
    output = tmp_path / "season-offline.json"

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_legacy(
            leagues=["SS-17"],
            season=2025,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=True,
        )

    assert rc == 0
    assert transport.calls == 0
    season_tables = [
        "sofascore_schedule",
        "sofascore_league_table",
        "sofascore_rounds",
        "sofascore_cup_trees",
        "sofascore_participants",
    ]
    save_calls = scraper.save_to_iceberg.call_args_list
    assert [call.kwargs["table_name"] for call in save_calls] == season_tables
    natural_keys_by_table = {
        call.kwargs["table_name"]: call.kwargs["natural_keys"]
        for call in save_calls if "natural_keys" in call.kwargs
    }
    rounds_save = next(call for call in save_calls
                       if call.kwargs["table_name"] == "sofascore_rounds")
    assert rounds_save.kwargs["replace_partitions"] == ["league", "season"]
    assert rounds_save.kwargs["min_replace_ratio"] == 0.9
    assert "sofascore_rounds" not in natural_keys_by_table
    assert natural_keys_by_table["sofascore_cup_trees"] == [
        "league", "season", "cup_tree_id", "node_id",
    ]
    assert natural_keys_by_table["sofascore_participants"] == [
        "league", "season", "team_id",
    ]
    assert "sofascore_referee_profile" not in natural_keys_by_table
    for tbl_name in season_tables:
        tbl = pywriter.load_table("bronze", tbl_name)
        snap = tbl.current_snapshot()
        assert snap is not None
        expected_op = "replace-scope" if tbl_name == "sofascore_rounds" else "upsert-scope"
        assert snap.summary.additional_properties["dpf.operation"] == expected_op
        assert snap.summary.additional_properties.get("total-position-deletes", "0") == "0"
        assert set(tbl.inspect.files()["content"].to_pylist()) == {0}
    rounds_arrow = pywriter.scan_table(
        "bronze", "sofascore_rounds", row_filter={"league": "SS-17", "season": "2526"}
    )
    assert sorted(rounds_arrow["round_id"].to_pylist()) == ["1", "2", "3"]
    sched_arrow = pywriter.scan_table(
        "bronze", "sofascore_schedule", row_filter={"league": "SS-17", "season": "2526"}
    )
    assert sched_arrow.num_rows == 2
    committed_plan = plan_season_partition(
        raw_store,
        manifest,
        source_tournament_id=TOURNAMENT_ID,
        source_season_id=SEASON_ID,
        freshness_key=FRESHNESS,
        event_freshness_key="final",
        paid_proxy=True,
    )
    assert all(manifest.get(spec.key).is_terminal for spec in committed_plan.specs)
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert payload["schedule_rows"] == 2
    assert payload["league_table_rows"] == 4
    assert payload["rounds_rows"] == 3
    assert payload["cup_trees_rows"] == 2
    assert payload["participants_rows"] == _full_participants_team_count()
    assert payload["referee_profile_rows"] == 0
    assert [
        receipt["table"] for receipt in payload["publication_receipts"]
    ] == season_tables
    assert [receipt["rows"] for receipt in payload["publication_receipts"]] == [
        2, 4, 3, 2, _full_participants_team_count(),
    ]
    assert payload["traffic"]["request_count"] == 0
    assert payload["traffic"]["replay_hit_rate"] == 1.0
    inventory = payload["schedule_inventory"]
    assert inventory == {
        "verified": True, "tournament_id": TOURNAMENT_ID,
        "source_season_id": SEASON_ID, "canonical_season": "2526",
        "finished_matches": 2 if has_finished_matches else 0,
        "schedule_events": 2,
    }
    manifests_before_noop = {spec.key: manifest.get(spec.key)
                             for spec in committed_plan.specs}

    replay_engine, replay_transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
        sink=DeferredCaptureSink(),
    )
    no_op_runtime = CaptureRuntime(replay_engine, manifest, raw_store)
    no_op_output = tmp_path / "season-noop.json"
    browser = MagicMock(side_effect=AssertionError("no-op opened a scraper"))
    with patch("scrapers.sofascore.SofaScoreScraper", browser):
        rc = runner._run_legacy(
            leagues=["SS-17"],
            season=2025,
            output_path=str(no_op_output),
            capture_runtime=no_op_runtime,
            workload_plan=None,
            offline_replay=False,
        )

    assert rc == 0
    assert replay_transport.calls == 0
    browser.assert_not_called()
    no_op = json.loads(no_op_output.read_text(encoding="utf-8"))
    assert no_op["schedule_inventory"] == inventory
    assert {spec.key: manifest.get(spec.key) for spec in committed_plan.specs} == manifests_before_noop
    # #1357: Trino round-trips of the process; the count is process-wide.
    assert set(no_op["traffic"].pop("trino_queries")) == {"select", "merge", "other"}
    assert no_op["traffic"] == {
        "paid_proxy_bytes": 0,
        "paid_proxy_mb": 0.0,
        "browser_sessions": 0,
        "browser_navigations": 0,
        "request_count": 0,
        "cache_hit_rate": 1.0,
        "endpoint_completeness": 1.0,
        "player_universe_gaps": 0,
    }


@pytest.mark.unit
def test_runner_signed_season_with_player_universe_gap_publishes_at_zero_traffic(
    tmp_path,
    monkeypatch,
):
    """#1351 (Astra r1, урок 60): the production shape — a SIGNED plan, real
    planner/replay/materialize/finalize, every raw already stored — for a
    season whose participants omit real scheduled clubs (291:84027). It used
    to fail at 0 traffic every attempt; now it publishes both tables, the
    manifest commits, and the gap travels in the report."""
    from dags.scripts import run_sofascore_scraper as runner

    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    evidence = _payload(PLAYER_EVIDENCE_CASES)
    _seed_complete_partition_roots(
        raw_store, participants_payload=evidence["partial_participants"]
    )
    initial = plan_season_partition(raw_store, manifest, **_common())
    _seed_stored_squads(
        raw_store,
        initial.team_ids,
        json.dumps(evidence["nonempty_squad"]).encode(),
    )
    for spec in initial.specs:
        if spec.key.endpoint == "referee_profile":
            _seed_raw(raw_store, spec, FIXTURE_PATHS["referee_profile"].read_bytes())
    engine, transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
        sink=DeferredCaptureSink(),
    )
    runtime = CaptureRuntime(engine, manifest, raw_store)
    monkeypatch.setattr(
        runner, "_source_context", lambda *args: (TOURNAMENT_ID, SEASON_ID)
    )
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._add_metadata.side_effect = lambda frame, entity: frame.assign(
        _entity_type=entity,
        _ingested_at="fixture",
    )
    scraper.save_to_iceberg.side_effect = lambda **kwargs: (
        "iceberg.bronze." + kwargs["table_name"]
    )
    output = tmp_path / "season-signed-gap.json"

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_legacy(
            leagues=["ENG-Premier League"],
            season=2025,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=_signed_plan_without_players(),
            offline_replay=False,
        )

    payload = json.loads(output.read_text(encoding="utf-8"))
    assert rc == 0, payload["errors"]
    assert payload["errors"] == []
    assert transport.calls == 0
    assert [
        call.kwargs["table_name"] for call in scraper.save_to_iceberg.call_args_list
    ] == [
        "sofascore_schedule",
        "sofascore_league_table",
        "sofascore_rounds",
        "sofascore_cup_trees",
        "sofascore_participants",
    ]
    assert payload["schedule_rows"] == 2
    assert payload["league_table_rows"] == 4
    assert payload["rounds_rows"] == 3
    assert payload["cup_trees_rows"] == 2
    assert payload["participants_rows"] == len(
        evidence["partial_participants"]["teams"]
    )
    assert payload["referee_profile_rows"] == 0
    assert payload["player_universe_gaps"] == [
        "participants omitted scheduled team ids: 17,33,44"
    ]
    assert payload["traffic"]["player_universe_gaps"] == 1
    committed = plan_season_partition(raw_store, manifest, **_common())
    assert committed.match_phase_ready is True
    assert committed.player_universe_ready is False


@pytest.mark.unit
def test_runner_main_with_a_real_signed_season_plan_publishes_despite_universe_gap(
    tmp_path,
    monkeypatch,
):
    """#1351 (Astra r2, урок 60): the production entrypoint end to end — a REAL
    HMAC-signed season plan written to disk, loaded and verified by
    ``_load_runtime_workload_plan`` inside ``main()`` under the history DAG's
    context, then the real planner/replay/materialize/finalize. The season's
    participants omit real scheduled clubs (291:84027); it publishes at zero
    traffic and reports the gap."""
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore.workload_plan import (
        SeasonWorkload,
        WorkloadBudgetPolicy,
        WorkloadClassBudget,
        production_season_shape,
        season_workload_class,
        workload_shape_digest,
    )
    from scrapers.sofascore.workload_runtime import (
        PartitionWorkload,
        build_partitioned_plan,
        write_plan,
    )

    token = "season-gap-control-token-with-at-least-32-bytes"
    shape = production_season_shape(
        season_format="split_year",
        team_count_band="16_20",
        max_pages_per_direction=50,
    )
    season_class = season_workload_class(shape)
    policy = WorkloadBudgetPolicy("a" * 64, {
        season_class: WorkloadClassBudget(
            season_class, "season", 1, 3_000, ("schedule_last",),
            workload_shape_digest(shape),
        ),
    })
    plan_path = write_plan(
        tmp_path / "season-plan.json",
        build_partitioned_plan(
            policy,
            dag_id="dag_backfill_sofascore_all_mens",
            run_id="scope-run-1::season",
            freshness_keys={
                "season": FRESHNESS, "match": "final", "player": "fixture-week",
            },
            partitions=[
                PartitionWorkload(
                    "ENG-Premier League",
                    "2526",
                    17,
                    season_workload=SeasonWorkload(17, 76986, shape, pending=False),
                )
            ],
            control_token=token,
        ),
    )
    monkeypatch.setenv("SOFASCORE_PROXY_CONTROL_TOKEN", token)
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "dag_backfill_sofascore_all_mens")
    monkeypatch.setenv("SOFASCORE_RUN_ID", "scope-run-1")

    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    evidence = _payload(PLAYER_EVIDENCE_CASES)
    _seed_complete_partition_roots(
        raw_store, participants_payload=evidence["partial_participants"]
    )
    initial = plan_season_partition(raw_store, manifest, **_common())
    _seed_stored_squads(
        raw_store,
        initial.team_ids,
        json.dumps(evidence["nonempty_squad"]).encode(),
    )
    for spec in initial.specs:
        if spec.key.endpoint == "referee_profile":
            _seed_raw(raw_store, spec, FIXTURE_PATHS["referee_profile"].read_bytes())
    engine, transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
        sink=DeferredCaptureSink(),
    )
    runtime = CaptureRuntime(engine, manifest, raw_store)
    monkeypatch.setattr(
        runner, "_source_context", lambda *args: (TOURNAMENT_ID, SEASON_ID)
    )
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._add_metadata.side_effect = lambda frame, entity: frame.assign(
        _entity_type=entity,
        _ingested_at="fixture",
    )
    scraper.save_to_iceberg.side_effect = lambda **kwargs: (
        "iceberg.bronze." + kwargs["table_name"]
    )
    output = tmp_path / "season.json"

    with (
        patch(
            "scrapers.sofascore.pipeline.build_capture_runtime",
            return_value=runtime,
        ),
        patch(
            "scrapers.sofascore.SofaScoreScraper", return_value=scraper, create=True
        ),
    ):
        rc = runner.main([
            "--entity", "all",
            "--league", "ENG-Premier League",
            "--season", "2526",
            "--allow-inactive-season",
            "--manifest-backend", "trino",
            "--workload-plan", str(plan_path),
            "--output", str(output),
        ])

    payload = json.loads(output.read_text(encoding="utf-8"))
    assert rc == 0, payload["errors"]
    assert payload["errors"] == []
    assert payload["freshness_key"] == FRESHNESS
    assert transport.calls == 0
    assert [
        call.kwargs["table_name"] for call in scraper.save_to_iceberg.call_args_list
    ] == [
        "sofascore_schedule",
        "sofascore_league_table",
        "sofascore_rounds",
        "sofascore_cup_trees",
        "sofascore_participants",
    ]
    assert payload["schedule_rows"] == 2
    assert payload["league_table_rows"] == 4
    assert payload["rounds_rows"] == 3
    assert payload["cup_trees_rows"] == 2
    assert payload["participants_rows"] == len(
        evidence["partial_participants"]["teams"]
    )
    assert payload["referee_profile_rows"] == 0
    assert payload["player_universe_gaps"] == [
        "participants omitted scheduled team ids: 17,33,44"
    ]
    assert payload["traffic"]["player_universe_gaps"] == 1


@pytest.mark.unit
def test_runner_season_merges_bronze_inside_the_writer_lock(tmp_path, monkeypatch):
    """D5: both season MERGEs run under one writer-lock span; the manifest is
    finalized only after the lock is released."""
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore import writer_lock

    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    _complete_plan_with_expansion_raw(raw_store, manifest)
    engine, transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
        sink=DeferredCaptureSink(),
    )
    runtime = CaptureRuntime(engine, manifest, raw_store)
    monkeypatch.setenv("SOFASCORE_SEASON_FRESHNESS_KEY", FRESHNESS)
    monkeypatch.setattr(
        runner,
        "_source_context",
        lambda *args: (TOURNAMENT_ID, SEASON_ID),
    )
    events = []
    terminal_at_lock_exit = []

    @contextmanager
    def fake_lock(environ=None, **_kwargs):
        events.append("lock:enter")
        try:
            yield True
        finally:
            terminal_at_lock_exit.append(
                all(record.is_terminal for record in manifest._records.values())
            )
            events.append("lock:exit")

    monkeypatch.setattr(writer_lock, "bronze_writer_lock", fake_lock)
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._add_metadata.side_effect = lambda frame, entity: frame.assign(
        _entity_type=entity,
        _ingested_at="fixture",
    )

    def save(**kwargs):
        events.append("save:" + kwargs["table_name"])
        return "iceberg.bronze." + kwargs["table_name"]

    scraper.save_to_iceberg.side_effect = save

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_legacy(
            leagues=["ENG-Premier League"],
            season=2025,
            output_path=str(tmp_path / "season-lock.json"),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=True,
        )

    assert rc == 0
    assert transport.calls == 0
    assert events == [
        "lock:enter",
        "save:sofascore_schedule",
        "save:sofascore_league_table",
        "save:sofascore_rounds",
        "save:sofascore_cup_trees",
        "save:sofascore_participants",
        "lock:exit",
    ]
    assert terminal_at_lock_exit == [False]


@pytest.mark.unit
def test_runner_skips_publication_for_empty_normalized_season_datasets(
    tmp_path,
    monkeypatch,
):
    """#1367: a legitimately empty season field is a terminal answer — its
    table is not written, its row counter stays zero and no receipt is
    recorded, while the non-empty datasets of the same partition publish."""
    from dags.scripts import run_sofascore_scraper as runner

    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    evidence = _payload(PLAYER_EVIDENCE_CASES)
    for spec, payload in (
        (
            build_schedule_page_spec(direction="last", page=0, **_common()),
            _payload(FIXTURE_PATHS["schedule_last"]),
        ),
        (
            build_schedule_page_spec(direction="next", page=0, **_common()),
            _payload(FIXTURE_PATHS["schedule_next"]),
        ),
        (
            build_standings_total_spec(**_common()),
            _payload(FIXTURE_PATHS["standings_total"]),
        ),
        (build_rounds_spec(**_common()), {"rounds": []}),
        (build_cup_trees_spec(**_common()), {"cupTrees": []}),
        (build_participants_spec(**_common()), evidence["full_participants"]),
    ):
        _seed_json(raw_store, spec, payload)
    engine, transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
        sink=DeferredCaptureSink(),
    )
    runtime = CaptureRuntime(engine, manifest, raw_store)
    monkeypatch.setenv("SOFASCORE_SEASON_FRESHNESS_KEY", FRESHNESS)
    monkeypatch.setattr(
        runner, "_source_context", lambda *args: (TOURNAMENT_ID, SEASON_ID)
    )
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._add_metadata.side_effect = lambda frame, entity: frame
    scraper.save_to_iceberg.side_effect = lambda **kwargs: (
        "iceberg.bronze." + kwargs["table_name"]
    )
    output = tmp_path / "season-empty-fields.json"

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_legacy(
            leagues=["ENG-Premier League"],
            season=2025,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=True,
        )

    report = json.loads(output.read_text(encoding="utf-8"))
    assert rc == 0, report["errors"]
    assert transport.calls == 0
    published = [
        call.kwargs["table_name"] for call in scraper.save_to_iceberg.call_args_list
    ]
    assert published == [
        "sofascore_schedule",
        "sofascore_league_table",
        "sofascore_participants",
    ]
    assert report["schedule_rows"] == 2
    assert report["league_table_rows"] == 4
    assert report["rounds_rows"] == 0
    assert report["cup_trees_rows"] == 0
    assert report["participants_rows"] == _full_participants_team_count()
    assert report["referee_profile_rows"] == 0
    assert [receipt["table"] for receipt in report["publication_receipts"]] == (
        published
    )


def _live_season_run(tmp_path, monkeypatch, committed):
    """Drive the season runner through one live capture whose committed
    replan is ``committed``; returns (rc, live kwargs, results payload)."""
    from dags.scripts import run_sofascore_scraper as runner

    key = SimpleNamespace(stable_id=lambda: "season-key")
    spec = SimpleNamespace(key=key)

    def plan(*, complete, missing, pending):
        return SimpleNamespace(
            complete=complete,
            # These stubs carry no referee endpoint, so every readiness view
            # is the same as `complete` (mirror the real plan).
            match_phase_ready=complete,
            player_universe_ready=complete,
            specs=(spec,),
            missing_raw_keys=(key,) if missing else (),
            pending_keys=(key,) if pending else (),
            schedule_event_ids=(),
            team_ids=(),
            referee_ids=(),
        )

    initial = plan(complete=False, missing=True, pending=True)
    expanded = plan(complete=False, missing=False, pending=True)
    engine = SimpleNamespace(
        budget=object(),
        run_id="run-1",
        metrics=SimpleNamespace(
            snapshot=lambda: {
                "paid_proxy_bytes": 321,
                "paid_proxy_mb": 321 / 1_048_576,
                "browser_sessions": 1,
                "navigations": 1,
                "request_count": 1,
                "endpoint_completeness": 0.0,
            }
        ),
    )
    runtime = CaptureRuntime(engine, object(), object())
    output = tmp_path / "season-live.json"
    captured = {}

    def fake_live(runtime_arg, planner, **kwargs):
        captured.update(kwargs)
        return (
            [],
            expanded,
            {
                "provider_total_bytes": 321,
                "provider_budget_bytes": 1000,
                "provider_budget_exceeded": False,
                "browser_navigations": 1,
                "proxy_exit_hash": None,
            },
        )

    materialized = SimpleNamespace(
        endpoint_completeness=1.0,
        match_phase_ready=True,
        schedule_rows=(),
        standings_rows=(),
        rounds_rows=(),
        cup_trees_rows=(),
        participants_rows=(),
        referee_profile_rows=(),
    )
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    monkeypatch.setenv("SOFASCORE_SEASON_FRESHNESS_KEY", FRESHNESS)
    monkeypatch.setattr(
        runner, "_source_context", lambda *args: (TOURNAMENT_ID, SEASON_ID)
    )

    with (
        patch(
            "scrapers.sofascore.season_pipeline.plan_season_partition",
            side_effect=[initial, committed],
        ),
        patch(
            "scrapers.sofascore.season_pipeline.replay_season_specs",
            return_value=[],
        ),
        patch(
            "scrapers.sofascore.season_pipeline.materialize_season_partition",
            return_value=materialized,
        ),
        patch("scrapers.sofascore.pipeline.finalize_materialized_results"),
        patch(
            "scrapers.sofascore.live_capture.capture_live_dynamic_specs",
            side_effect=fake_live,
        ),
        patch(
            "dags.scripts.run_sofascore_scraper._tournament_canonical_url",
            return_value=(
                "https://www.sofascore.com/tournament/premier-league/17"
            ),
        ),
        patch(
            "scrapers.sofascore.SofaScoreScraper",
            return_value=scraper,
            create=True,
        ),
    ):
        rc = runner._run_legacy(
            leagues=["ENG-Premier League"],
            season=2025,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=False,
        )
    payload = json.loads(output.read_text(encoding="utf-8")) if output.exists() else {}
    return rc, captured, payload


@pytest.mark.unit
def test_runner_live_season_uses_proven_slug_url_and_committed_completeness(
    tmp_path,
    monkeypatch,
):
    key = SimpleNamespace(stable_id=lambda: "season-key")
    committed = SimpleNamespace(
        complete=True,
        match_phase_ready=True,
        player_universe_evidence_gaps=(),
        specs=(SimpleNamespace(key=key),),
        missing_raw_keys=(),
        pending_keys=(),
    )

    rc, captured, payload = _live_season_run(tmp_path, monkeypatch, committed)

    assert rc == 0
    assert captured["canonical_url"] == (
        "https://www.sofascore.com/tournament/premier-league/17"
    )
    assert payload["endpoint_completeness"] == 1.0
    assert payload["traffic"]["endpoint_completeness"] == 1.0


@pytest.mark.unit
def test_runner_live_season_publishes_with_player_universe_gaps_and_reports_them(
    tmp_path,
    monkeypatch,
):
    """#1351: gaps no longer fail the season phase; they travel in the phase
    report (``player_universe_gaps``) for the cycle result and the watchdog."""
    key = SimpleNamespace(stable_id=lambda: "season-key")
    gap = "participants omitted scheduled team ids: 44"
    committed = SimpleNamespace(
        complete=True,
        match_phase_ready=True,
        player_universe_ready=False,
        player_universe_evidence_gaps=(gap,),
        specs=(SimpleNamespace(key=key),),
        missing_raw_keys=(),
        pending_keys=(),
    )

    rc, _captured, payload = _live_season_run(tmp_path, monkeypatch, committed)

    assert rc == 0
    assert payload["errors"] == []
    assert payload["player_universe_gaps"] == [gap]
    assert payload["traffic"]["player_universe_gaps"] == 1


@pytest.mark.unit
def test_runner_live_season_tolerates_a_pending_referee_profile_after_commit(
    tmp_path, monkeypatch, caplog
):
    """C6: the committed replan may still carry a pending referee profile
    (discovered from event pages, stuck on 410/403 or a canonicalised id) —
    that is not the season manifest failing to commit, so the runner reports
    it and exits green instead of failing the league every day."""
    committed = _plan_with_missing(pending=("referee_profile",))
    committed = replace(committed, specs=(build_referee_profile_spec(
        source_tournament_id="17", source_season_id="76986", referee_id=1,
        freshness_key="day-2026-08-20", paid_proxy=False,
    ),))
    assert committed.complete is False

    with caplog.at_level("WARNING"):
        rc, _captured, payload = _live_season_run(tmp_path, monkeypatch, committed)

    assert rc == 0
    assert payload["endpoint_completeness"] == 0.0
    assert payload["full_complete"] is False
    assert payload["match_phase_ready"] is True
    assert payload["pending_endpoints"] == 1
    assert "referee" in caplog.text
    assert committed.pending_keys[0].stable_id() in caplog.text


@pytest.mark.unit
def test_season_committed_closure_reports_terminal_and_clears_deferred_referees():
    from dags.scripts import run_sofascore_scraper as runner
    from dags.utils.sofascore_dq import _aggregate_scope_counters

    ref_spec = build_referee_profile_spec(
        source_tournament_id="185", source_season_id="98659", referee_id=789835,
        freshness_key="final", paid_proxy=False,
    )
    sched_spec = SimpleNamespace(key=SimpleNamespace(endpoint="schedule_page", stable_id=lambda: "sched"))
    # Pre-finalize replay still carried DeferredMaterialization, while post-finalize
    # committed plan has zero pending keys.
    pre_finalize_manifest = SimpleNamespace(
        key=ref_spec.key,
        status=ManifestStatus.RETRYABLE_FAILURE,
        is_terminal=False,
        error_type="DeferredMaterialization",
        error_message="endpoint referee_profile awaits atomic Bronze MERGE",
    )
    committed = SimpleNamespace(
        specs=(sched_spec, ref_spec),
        pending_keys=(),
    )
    store = {ref_spec.key: SimpleNamespace(status=ManifestStatus.SUCCESS, is_terminal=True)}

    closure, optional_errors = runner._season_committed_closure(
        committed, [SimpleNamespace(manifest=pre_finalize_manifest)], store
    )

    assert closure == {
        "planned_endpoints": 2,
        "terminal_endpoints": 2,
        "rejected_endpoints": 0,
        "endpoint_completeness": 1.0,
    }
    assert optional_errors == []
    counters, _rej, violations = _aggregate_scope_counters(
        [{"phase": "season", "status": "success", "errors": [], **closure}],
        require_complete=True,
    )
    assert violations == []
    assert counters["terminal_endpoints"] == 2


@pytest.mark.unit
def test_season_committed_closure_accounts_schema_rejected_referee_for_dq():
    from dags.scripts import run_sofascore_scraper as runner
    from dags.utils.sofascore_dq import _aggregate_scope_counters

    ref_spec = build_referee_profile_spec(
        source_tournament_id="218", source_season_id="97214", referee_id=791840,
        freshness_key="final", paid_proxy=False,
    )
    sched_spec = SimpleNamespace(key=SimpleNamespace(endpoint="schedule_page", stable_id=lambda: "sched"))
    rejected_record = SimpleNamespace(
        key=ref_spec.key,
        status=ManifestStatus.SCHEMA_ERROR,
        is_terminal=False,
        error_type="SchemaValidationError",
        error_message="schema validator rejected endpoint 'referee_profile'",
    )
    committed = SimpleNamespace(
        specs=(sched_spec, ref_spec),
        pending_keys=(ref_spec.key,),
    )
    store = {ref_spec.key: rejected_record}

    closure, optional_errors = runner._season_committed_closure(committed, [], store)

    assert closure == {
        "planned_endpoints": 2,
        "terminal_endpoints": 1,
        "rejected_endpoints": 1,
        "endpoint_completeness": 0.5,
    }
    assert len(optional_errors) == 1
    assert optional_errors[0]["status"] == "schema_error"
    assert optional_errors[0]["error_type"] == "SchemaValidationError"
    counters, _rej, violations = _aggregate_scope_counters(
        [{"phase": "season", "status": "success", "errors": [], **closure}],
        require_complete=True,
    )
    assert violations == []
    assert counters["terminal_endpoints"] == 1
    assert counters["rejected_endpoints"] == 1


@pytest.mark.unit
def test_season_committed_closure_keeps_retryable_referee_unaccounted_for_dq():
    from dags.scripts import run_sofascore_scraper as runner
    from dags.utils.sofascore_dq import _aggregate_scope_counters

    ref_spec = build_referee_profile_spec(
        source_tournament_id="218", source_season_id="97214", referee_id=791841,
        freshness_key="final", paid_proxy=False,
    )
    sched_spec = SimpleNamespace(key=SimpleNamespace(endpoint="schedule_page", stable_id=lambda: "sched"))
    retryable_record = SimpleNamespace(
        key=ref_spec.key,
        status=ManifestStatus.RETRYABLE_FAILURE,
        is_terminal=False,
        error_type="TransportError",
        error_message="502 bad gateway",
    )
    committed = SimpleNamespace(
        specs=(sched_spec, ref_spec),
        pending_keys=(ref_spec.key,),
    )
    store = {ref_spec.key: retryable_record}

    closure, optional_errors = runner._season_committed_closure(committed, [], store)

    assert closure == {
        "planned_endpoints": 2,
        "terminal_endpoints": 1,
        "rejected_endpoints": 0,
        "endpoint_completeness": 0.5,
    }
    assert len(optional_errors) == 1
    assert optional_errors[0]["status"] == "retryable_failure"
    _counters, _rej, violations = _aggregate_scope_counters(
        [{"phase": "season", "status": "success", "errors": [], **closure}],
        require_complete=True,
    )
    assert any(v.get("name") == "scope_endpoint_accounting" for v in violations)


@pytest.mark.unit
def test_season_committed_closure_hardens_missing_nonref_and_duplicate_pending():
    from dags.scripts import run_sofascore_scraper as runner

    ref_spec = build_referee_profile_spec(
        source_tournament_id="218", source_season_id="97214", referee_id=791842,
        freshness_key="final", paid_proxy=False,
    )
    sched_spec = build_schedule_page_spec(
        direction="last", page=0, source_tournament_id="218", source_season_id="97214",
        freshness_key="final", paid_proxy=False,
    )
    schema_ref = SimpleNamespace(
        key=ref_spec.key,
        status=ManifestStatus.SCHEMA_ERROR,
        is_terminal=False,
        error_type="RawPayloadSchemaError",
        error_message="truncated json",
    )
    # 1. Real manifest_store returning None stays fail-closed (no fallback to replayed).
    closure_missing, errs_missing = runner._season_committed_closure(
        SimpleNamespace(specs=(sched_spec, ref_spec), pending_keys=(ref_spec.key,)),
        [SimpleNamespace(manifest=schema_ref)],
        {},
    )
    assert closure_missing["rejected_endpoints"] == 0
    assert errs_missing == []

    # 2. Duplicate pending_keys are deduplicated cleanly; RawPayloadSchemaError counts once.
    closure_dedup, errs_dedup = runner._season_committed_closure(
        SimpleNamespace(
            specs=(sched_spec, ref_spec),
            pending_keys=(ref_spec.key, ref_spec.key),
        ),
        [],
        {ref_spec.key: schema_ref},
    )
    assert closure_dedup == {
        "planned_endpoints": 2,
        "terminal_endpoints": 1,
        "rejected_endpoints": 1,
        "endpoint_completeness": 0.5,
    }
    assert len(errs_dedup) == 1

    # 3. Non-allowlisted SCHEMA_ERROR and non-referee SCHEMA_ERROR are never counted as rejected.
    bad_ref = SimpleNamespace(
        key=ref_spec.key,
        status=ManifestStatus.SCHEMA_ERROR,
        is_terminal=False,
        error_type="RuntimeError",
        error_message="unexpected",
    )
    bad_sched = SimpleNamespace(
        key=sched_spec.key,
        status=ManifestStatus.SCHEMA_ERROR,
        is_terminal=False,
        error_type="SchemaValidationError",
        error_message="schedule schema mismatch",
    )
    closure_strict, errs_strict = runner._season_committed_closure(
        SimpleNamespace(
            specs=(sched_spec, ref_spec),
            pending_keys=(sched_spec.key, ref_spec.key),
        ),
        [],
        {sched_spec.key: bad_sched, ref_spec.key: bad_ref},
    )
    assert closure_strict == {
        "planned_endpoints": 2,
        "terminal_endpoints": 0,
        "rejected_endpoints": 0,
        "endpoint_completeness": 0.0,
    }
    assert len(errs_strict) == 1
    assert errs_strict[0]["error_type"] == "RuntimeError"


@pytest.mark.unit
def test_season_retry_defers_newly_discovered_referee_on_completed_allocation_409(
    tmp_path, monkeypatch
):
    """When Attempt 1 already completed the season allocation and Attempt 1's
    match phase discovered a new optional referee_profile before failing
    transiently, Attempt 2 receives HTTP 409 'allocation ... is already complete'.
    Season capture defers that optional referee, preserves closure over already-
    committed endpoints, and lets match capture resume."""
    from dags.scripts import run_sofascore_scraper as runner
    from dags.utils.sofascore_dq import _aggregate_scope_counters
    from scrapers.sofascore.lease_client import SofascoreLeaseRejected
    from scrapers.sofascore.workload_plan import qualify_work_unit
    from scrapers.sofascore.workload_runtime import partition_key

    sched_spec = build_schedule_page_spec(
        direction="last", page=0, source_tournament_id="44", source_season_id="37168",
        freshness_key="final", paid_proxy=True,
    )
    schema_ref_spec = build_referee_profile_spec(
        source_tournament_id="44", source_season_id="37168", referee_id=791840,
        freshness_key="final", paid_proxy=True,
    )
    new_ref_spec = build_referee_profile_spec(
        source_tournament_id="44", source_season_id="37168", referee_id=799999,
        freshness_key="final", paid_proxy=True,
    )
    manifest = InMemoryManifestStore()
    manifest.upsert(
        EndpointManifest(
            key=schema_ref_spec.key,
            status=ManifestStatus.SCHEMA_ERROR,
            run_id="r1",
            task_id="t1",
            attempts=1,
            row_count=0,
            error_type="SchemaValidationError",
            error_message="referee schema mismatch",
            raw_content_hash="abc123",
            raw_blob_key="raw/ref/791840.json.gz",
        )
    )
    plan = SimpleNamespace(
        specs=(sched_spec, schema_ref_spec, new_ref_spec),
        pending_keys=(schema_ref_spec.key, new_ref_spec.key),
        missing_raw_keys=(new_ref_spec.key,),
        schedule_event_ids=("1001", "1002"),
        finished_event_ids=("1001", "1002"),
        team_ids=("10", "20"),
        referee_ids=("791840", "799999"),
        complete=False,
        match_phase_ready=True,
        schedule_chain_complete=True,
        player_universe_evidence_gaps=(),
    )
    runtime = SimpleNamespace(
        raw_store=object(),
        manifest_store=manifest,
        engine=SimpleNamespace(
            budget=object(),
            metrics=SimpleNamespace(snapshot=lambda: {"paid_proxy_bytes": 0}),
        ),
    )
    alloc_id = "alloc-64009886e0cc2d72cc2a457344125556"
    unit = qualify_work_unit(partition_key("SS-44", "2122"), "44:37168")
    allocation = SimpleNamespace(allocation_id=alloc_id, scope="season", units=(unit,))
    workload_plan = SimpleNamespace(
        dag_id="dag_backfill_sofascore_all_mens",
        freshness_key=lambda scope: "final",
    )

    monkeypatch.setattr(runner, "_source_context", lambda *args: (44, 37168))
    monkeypatch.setattr(
        runner,
        "_tournament_canonical_url",
        lambda *args: "https://www.sofascore.com/tournament/test/44",
    )
    monkeypatch.setattr(
        "scrapers.sofascore.writer_lock.season_capture_lock",
        lambda *args, **kwargs: contextmanager(lambda: (yield))(),
    )
    monkeypatch.setattr(
        "scrapers.sofascore.season_pipeline.plan_season_partition",
        lambda *args, **kwargs: plan,
    )
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture.capture_live_dynamic_specs",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            SofascoreLeaseRejected(
                f"proxy lease API rejected POST /v1/leases (HTTP 409): allocation '{alloc_id}' is already complete",
                status_code=409,
            )
        ),
    )
    monkeypatch.setattr(
        "utils.proxy_traffic.record_traffic_run",
        lambda *args, **kwargs: False,
    )

    output = tmp_path / "season-retry.json"
    rc = runner._run_season_capture_engine(
        leagues=["SS-44"],
        season=2122,
        output_path=str(output),
        force_replace=False,
        entity="all",
        capture_runtime=runtime,
        workload_plan=workload_plan,
        workload_allocations=[allocation],
        offline_replay=False,
    )

    assert rc == 0
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert payload["errors"] == []
    assert payload["manifest_committed"] is True
    assert payload["match_phase_ready"] is True
    assert payload["full_complete"] is False
    assert payload["planned_endpoints"] == 2
    assert payload["terminal_endpoints"] == 1
    assert payload["rejected_endpoints"] == 1
    assert payload["schedule_inventory"]["finished_matches"] == 2
    assert payload["traffic"]["paid_proxy_bytes"] == 0
    statuses = {item["status"] for item in payload["optional_endpoint_errors"]}
    assert statuses == {"schema_error", "deferred_allocation_complete"}
    counters, _rej, violations = _aggregate_scope_counters(
        [{"phase": "season", "status": "success", **payload}],
        require_complete=True,
    )
    assert violations == []
    assert counters["terminal_endpoints"] == 1
    assert counters["rejected_endpoints"] == 1


@pytest.mark.unit
@pytest.mark.parametrize(
    "case",
    ["concurrent_409", "wrong_alloc_id", "missing_required", "season_fields"],
)
def test_season_retry_409_fails_closed_for_non_matching_cases(
    tmp_path, monkeypatch, case
):
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore.lease_client import SofascoreLeaseRejected
    from scrapers.sofascore.workload_plan import qualify_work_unit
    from scrapers.sofascore.workload_runtime import partition_key

    sched_spec = build_schedule_page_spec(
        direction="last", page=0, source_tournament_id="44", source_season_id="37168",
        freshness_key="final", paid_proxy=True,
    )
    new_ref_spec = build_referee_profile_spec(
        source_tournament_id="44", source_season_id="37168", referee_id=799999,
        freshness_key="final", paid_proxy=True,
    )
    alloc_id = "alloc-64009886e0cc2d72cc2a457344125556"
    msg = f"proxy lease API rejected POST /v1/leases (HTTP 409): allocation '{alloc_id}' is already complete"
    if case == "concurrent_409":
        msg = f"proxy lease API rejected POST /v1/leases (HTTP 409): allocation '{alloc_id}' already has an active attempt"
    elif case == "wrong_alloc_id":
        msg = "proxy lease API rejected POST /v1/leases (HTTP 409): allocation 'alloc-other' is already complete"

    missing = (sched_spec.key,) if case == "missing_required" else (new_ref_spec.key,)
    plan = SimpleNamespace(
        specs=(sched_spec, new_ref_spec),
        pending_keys=missing,
        missing_raw_keys=missing,
        schedule_event_ids=("1001",),
        finished_event_ids=("1001",),
        team_ids=("10",),
        referee_ids=("799999",),
        complete=False,
        match_phase_ready=(case != "missing_required"),
        schedule_chain_complete=True,
        player_universe_evidence_gaps=(),
    )
    runtime = SimpleNamespace(
        raw_store=object(),
        manifest_store=InMemoryManifestStore(),
        engine=SimpleNamespace(
            budget=object(),
            metrics=SimpleNamespace(snapshot=lambda: {"paid_proxy_bytes": 0}),
        ),
    )
    unit = qualify_work_unit(partition_key("SS-44", "2122"), "44:37168")
    allocation = SimpleNamespace(allocation_id=alloc_id, scope="season", units=(unit,))
    workload_plan = SimpleNamespace(
        dag_id="dag_backfill_sofascore_all_mens",
        freshness_key=lambda scope: "final",
    )

    monkeypatch.setattr(runner, "_source_context", lambda *args: (44, 37168))
    monkeypatch.setattr(
        runner,
        "_tournament_canonical_url",
        lambda *args: "https://www.sofascore.com/tournament/test/44",
    )
    monkeypatch.setattr(
        "scrapers.sofascore.writer_lock.season_capture_lock",
        lambda *args, **kwargs: contextmanager(lambda: (yield))(),
    )
    monkeypatch.setattr(
        "scrapers.sofascore.season_pipeline.plan_season_partition",
        lambda *args, **kwargs: plan,
    )
    monkeypatch.setattr(
        "scrapers.sofascore.season_pipeline.plan_season_fields_partition",
        lambda *args, **kwargs: plan,
    )
    monkeypatch.setattr(
        "scrapers.sofascore.live_capture.capture_live_dynamic_specs",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            SofascoreLeaseRejected(msg, status_code=409)
        ),
    )
    monkeypatch.setattr(
        "utils.proxy_traffic.record_traffic_run",
        lambda *args, **kwargs: False,
    )

    output = tmp_path / f"season-{case}.json"
    rc = runner._run_season_capture_engine(
        leagues=["SS-44"],
        season=2122,
        output_path=str(output),
        force_replace=False,
        entity="all",
        capture_runtime=runtime,
        workload_plan=workload_plan,
        workload_allocations=[allocation],
        offline_replay=False,
        season_fields=(case == "season_fields"),
    )

    assert rc == 1
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert any("HTTP 409" in err for err in payload["errors"]), payload["errors"]


@pytest.mark.unit
def test_season_retry_empty_allocations_defers_new_referee_profiles_and_passes_dq(
    tmp_path, monkeypatch
):
    """When season-plan.json had allocations=[] (season complete on attempt 1) and
    attempt 1 matches discovered new optional referee_profiles before failing,
    attempt 2 must defer those optional referee_profiles instead of crashing on
    missing workload_class / budget=None."""
    from dags.scripts import run_sofascore_scraper as runner
    from dags.utils.sofascore_dq import _aggregate_scope_counters

    sched_spec = build_schedule_page_spec(
        direction="last", page=0, source_tournament_id="215", source_season_id="37158",
        freshness_key="final", paid_proxy=True,
    )
    bad_ref_spec = build_referee_profile_spec(
        source_tournament_id="215", source_season_id="37158", referee_id=700001,
        freshness_key="final", paid_proxy=True,
    )
    new_ref_spec = build_referee_profile_spec(
        source_tournament_id="215", source_season_id="37158", referee_id=799999,
        freshness_key="final", paid_proxy=True,
    )
    manifest = InMemoryManifestStore()
    manifest.upsert(
        EndpointManifest(
            key=bad_ref_spec.key,
            status=ManifestStatus.SCHEMA_ERROR,
            run_id="r1",
            task_id="t1",
            attempts=1,
            row_count=0,
            error_type="SchemaValidationError",
            error_message="bad referee",
            raw_content_hash="abc123",
            raw_blob_key="raw/ref/700001.json.gz",
        )
    )
    plan = SimpleNamespace(
        specs=(sched_spec, bad_ref_spec, new_ref_spec),
        pending_keys=(bad_ref_spec.key, new_ref_spec.key),
        missing_raw_keys=(new_ref_spec.key,),
        schedule_event_ids=("1001", "1002"),
        finished_event_ids=("1001", "1002"),
        team_ids=("10", "20"),
        referee_ids=("700001", "799999"),
        complete=False,
        match_phase_ready=True,
        schedule_chain_complete=True,
        player_universe_evidence_gaps=(),
    )
    runtime = SimpleNamespace(
        raw_store=object(),
        manifest_store=manifest,
        engine=SimpleNamespace(
            budget=None,
            metrics=SimpleNamespace(snapshot=lambda: {"paid_proxy_bytes": 0}),
        ),
    )
    workload_plan = SimpleNamespace(
        dag_id="dag_backfill_sofascore_all_mens",
        freshness_key=lambda scope: "final",
    )

    monkeypatch.setattr(runner, "_source_context", lambda *args: (215, 37158))
    monkeypatch.setattr(
        "scrapers.sofascore.writer_lock.season_capture_lock",
        lambda *args, **kwargs: contextmanager(lambda: (yield))(),
    )
    monkeypatch.setattr(
        "scrapers.sofascore.season_pipeline.plan_season_partition",
        lambda *args, **kwargs: plan,
    )
    monkeypatch.setattr(
        "utils.proxy_traffic.record_traffic_run",
        lambda *args, **kwargs: False,
    )

    output = tmp_path / "season-empty-alloc.json"
    rc = runner._run_season_capture_engine(
        leagues=["SS-215"],
        season=2122,
        output_path=str(output),
        force_replace=False,
        entity="all",
        capture_runtime=runtime,
        workload_plan=workload_plan,
        workload_allocations=[],
        offline_replay=False,
    )

    assert rc == 0
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert payload["errors"] == []
    assert payload["manifest_committed"] is True
    assert payload["match_phase_ready"] is True
    assert payload["full_complete"] is False
    assert payload["planned_endpoints"] == 2
    assert payload["terminal_endpoints"] == 1
    assert payload["rejected_endpoints"] == 1
    assert payload["schedule_inventory"]["finished_matches"] == 2
    assert payload["traffic"]["paid_proxy_bytes"] == 0
    statuses = {item["status"] for item in payload["optional_endpoint_errors"]}
    assert statuses == {"schema_error", "deferred_no_season_allocation"}
    counters, _rej, violations = _aggregate_scope_counters(
        [{"phase": "season", "status": "success", **payload}],
        require_complete=True,
    )
    assert violations == []
    assert counters["terminal_endpoints"] == 1
    assert counters["rejected_endpoints"] == 1


@pytest.mark.unit
@pytest.mark.parametrize(
    "case",
    [
        "missing_required",
        "season_fields",
        "force_replace",
        "no_workload_plan",
        "schedule_chain_incomplete",
        "match_phase_not_ready",
    ],
)
def test_season_retry_empty_allocations_fails_closed_for_non_matching_cases(
    tmp_path, monkeypatch, case
):
    from dags.scripts import run_sofascore_scraper as runner

    sched_spec = build_schedule_page_spec(
        direction="last", page=0, source_tournament_id="215", source_season_id="37158",
        freshness_key="final", paid_proxy=True,
    )
    new_ref_spec = build_referee_profile_spec(
        source_tournament_id="215", source_season_id="37158", referee_id=799999,
        freshness_key="final", paid_proxy=True,
    )
    missing = (sched_spec.key,) if case == "missing_required" else (new_ref_spec.key,)
    plan = SimpleNamespace(
        specs=(sched_spec, new_ref_spec),
        pending_keys=missing,
        missing_raw_keys=missing,
        schedule_event_ids=("1001",),
        finished_event_ids=("1001",),
        team_ids=("10",),
        referee_ids=("799999",),
        complete=False,
        match_phase_ready=(case not in {"missing_required", "match_phase_not_ready"}),
        schedule_chain_complete=(case != "schedule_chain_incomplete"),
        player_universe_evidence_gaps=(),
    )
    runtime = SimpleNamespace(
        raw_store=object(),
        manifest_store=InMemoryManifestStore(),
        engine=SimpleNamespace(
            run_id="r1",
            budget=None,
            metrics=SimpleNamespace(snapshot=lambda: {"paid_proxy_bytes": 0}),
        ),
    )
    workload_plan = None if case == "no_workload_plan" else SimpleNamespace(
        dag_id="dag_backfill_sofascore_all_mens",
        freshness_key=lambda scope: "final",
    )

    monkeypatch.setattr(runner, "_source_context", lambda *args: (215, 37158))
    monkeypatch.setattr(
        runner,
        "_paid_capture_blocker",
        lambda _rt: "static workload policy requires one explicit workload_class",
    )
    monkeypatch.setattr(
        "scrapers.sofascore.writer_lock.season_capture_lock",
        lambda *args, **kwargs: contextmanager(lambda: (yield))(),
    )
    monkeypatch.setattr(
        "scrapers.sofascore.season_pipeline.plan_season_partition",
        lambda *args, **kwargs: plan,
    )
    monkeypatch.setattr(
        "scrapers.sofascore.season_pipeline.plan_season_fields_partition",
        lambda *args, **kwargs: plan,
    )
    monkeypatch.setattr(
        "utils.proxy_traffic.record_traffic_run",
        lambda *args, **kwargs: False,
    )

    output = tmp_path / f"season-empty-alloc-{case}.json"
    rc = runner._run_season_capture_engine(
        leagues=["SS-215"],
        season=2122,
        output_path=str(output),
        force_replace=(case == "force_replace"),
        entity="all",
        capture_runtime=runtime,
        workload_plan=workload_plan,
        workload_allocations=[],
        offline_replay=False,
        season_fields=(case == "season_fields"),
    )

    assert rc == 1
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert any(
        "production paid tournament capture disabled" in err for err in payload["errors"]
    ), payload["errors"]


@pytest.mark.unit
def test_runner_live_player_reports_committed_not_deferred_completeness(
    tmp_path,
    monkeypatch,
):
    import pandas as pd

    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore.pipeline import PLAYER_PATHS

    engine = SimpleNamespace(
        budget=object(),
        run_id="run-1",
        metrics=SimpleNamespace(
            snapshot=lambda: {
                "paid_proxy_bytes": 200,
                "paid_proxy_mb": 200 / 1_048_576,
                "browser_sessions": 1,
                "navigations": 1,
                "request_count": 2,
                # Both raw replays were DeferredMaterialization before the
                # mocked final manifest commit.
                "endpoint_completeness": 0.0,
            }
        ),
    )
    runtime = CaptureRuntime(engine, object(), object())
    pending = {"10": set(PLAYER_PATHS)}
    # The production shape of a league on a matchday: its referee profiles are
    # still missing (so the plan is NOT `complete`), but that says nothing about
    # who played, so the player universe IS ready. Pinning it this way makes the
    # test fail the moment the runner goes back to gating on `complete` — the
    # condition that kept the player branch dead from 2026-07-24.
    season_plan = SimpleNamespace(complete=False, player_universe_ready=True)
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._resolve_player_ids_from_bronze.return_value = []
    scraper._add_metadata.side_effect = lambda frame, _entity: frame
    scraper.save_to_iceberg.side_effect = lambda **kwargs: (
        "iceberg.bronze." + kwargs["table_name"]
    )
    output = tmp_path / "player-live.json"

    def materialize(_scraper, _results, *, league, season, rejected=None):
        return {
            "player_profile": pd.DataFrame(
                [
                    {
                        "player_id": "10",
                        "source_season_id": str(SEASON_ID),
                        "league": league,
                        "season": season,
                    }
                ]
            ),
            "player_season_stats": pd.DataFrame(),
        }

    monkeypatch.setattr(
        runner, "_source_context", lambda *args: (TOURNAMENT_ID, SEASON_ID)
    )
    with (
        patch(
            "scrapers.sofascore.season_pipeline.plan_season_partition",
            return_value=season_plan,
        ),
        patch(
            "scrapers.sofascore.season_pipeline.squad_player_ids",
            return_value=("10",),
        ),
        patch(
            "scrapers.sofascore.pipeline.endpoint_resume_plan",
            side_effect=[pending, {}],
        ),
        patch(
            "scrapers.sofascore.live_capture.capture_live_specs",
            return_value=(
                [],
                {
                    "provider_total_bytes": 200,
                    "provider_budget_bytes": 1000,
                    "provider_budget_exceeded": False,
                    "proxy_exit_hash": None,
                },
            ),
        ),
        patch(
            "scrapers.sofascore.pipeline.replay_player_specs",
            return_value=[SimpleNamespace(manifest=SimpleNamespace(status="success"))],
        ),
            patch(
                "scrapers.sofascore.pipeline.materialize_player_datasets",
                side_effect=materialize,
            ),
            patch("scrapers.sofascore.pipeline.finalize_materialized_results"),
            patch("scrapers.sofascore.pipeline.promote_repaired_results"),
            patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper),
        ):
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
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert payload["endpoint_completeness"] == 1.0
    assert payload["traffic"]["endpoint_completeness"] == 1.0


def _signed_plan_without_players():
    """The signature a league gets while it waits for its first matchday."""
    return SimpleNamespace(
        player_universe_ids=(),
        freshness_key=lambda scope: {
            "season": FRESHNESS,
            "match": "final",
            "player": "fixture-week",
        }[scope],
    )


def _schedule_probe(count, stale=0):
    """Offline SqlCatalog specification: ``stale`` overdue rows out of ``count``."""
    return (min(count, 20), min(stale, 20))


def _player_capture_with_an_empty_signature(tmp_path, monkeypatch, probe, output_name):
    import time
    from datetime import datetime
    import pyarrow as pa
    pytest.importorskip("pyiceberg")
    from pyiceberg.catalog.sql import SqlCatalog
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter, WriteSpec
    from scrapers.sofascore import iceberg_writer

    count, stale = probe
    monkeypatch.delenv("SOFASCORE_BRONZE_WRITER", raising=False)
    monkeypatch.setenv("SOFASCORE_WRITER_LOCK", "0")
    warehouse = tmp_path / f"warehouse_{output_name}"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / f"catalog_{output_name}.db"
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=lambda: SqlCatalog(
            "empty_sig_probe",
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
                "league": "ENG-Premier League",
                "season": "2526",
                "game_id": 800_000 + idx,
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
                scope_filter={"league": "ENG-Premier League", "season": "2526"},
                source="sofascore",
            ),
        )

    engine = SimpleNamespace(
        run_id="scheduled-1::players",
        metrics=SimpleNamespace(snapshot=lambda: {"paid_proxy_bytes": 0}),
    )
    runtime = SimpleNamespace(
        engine=engine,
        raw_store=MagicMock(),
        manifest_store=MagicMock(),
    )
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._resolve_player_ids_from_bronze.return_value = []
    output = tmp_path / output_name
    monkeypatch.setattr(
        runner,
        "_source_context",
        lambda *args: (TOURNAMENT_ID, SEASON_ID),
    )
    monkeypatch.setattr(
        runner,
        "_tournament_canonical_url",
        lambda *args: "https://www.sofascore.com/tournament/premier-league/17",
    )
    monkeypatch.setattr(
        runner,
        "_trino_connect",
        lambda: (_ for _ in ()).throw(AssertionError("Trino must not be called")),
    )

    with (
        patch(
            "scrapers.sofascore.season_pipeline.plan_season_partition",
            # Production shape on a matchday: referee profiles still pending
            # (not `complete`), but that is not evidence about who played, so
            # the universe IS ready. Reverting the gate to `complete` must fail
            # this SIGNED-plan path too, not only the unsigned one (lesson №60).
            return_value=SimpleNamespace(complete=False, player_universe_ready=True),
        ),
        patch(
            "scrapers.sofascore.season_pipeline.squad_player_ids",
            return_value=(),
        ),
        patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper),
    ):
        rc = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=_signed_plan_without_players(),
            workload_allocations=(),
            offline_replay=False,
        )

    return rc, json.loads(output.read_text(encoding="utf-8")), scraper


@pytest.mark.unit
def test_empty_signature_for_an_unstarted_season_captures_nothing_quietly(
    tmp_path,
    monkeypatch,
):
    """#1109 has to survive the signed plan, which is all production ever uses.

    The planner signs a waiting league with an empty universe on purpose, so
    an empty signature must reach the schedule probe instead of being read as
    a broken one.
    """
    rc, payload, scraper = _player_capture_with_an_empty_signature(
        tmp_path,
        monkeypatch,
        probe=_schedule_probe(380),
        output_name="player-signed-unstarted.json",
    )

    assert rc == 0
    assert payload["errors"] == []
    assert payload["fallback_reason"] == "season_has_no_finished_matches"
    assert payload["traffic"]["request_count"] == 0
    scraper.save_to_iceberg.assert_not_called()


@pytest.mark.unit
def test_empty_signature_in_a_running_season_still_fails_closed(
    tmp_path,
    monkeypatch,
):
    """Nobody to capture while matches are overdue means evidence was lost."""
    rc, payload, scraper = _player_capture_with_an_empty_signature(
        tmp_path,
        monkeypatch,
        probe=_schedule_probe(380, stale=12),
        output_name="player-signed-running.json",
    )

    assert rc == 1
    assert any("player universe is empty" in error for error in payload["errors"])
    scraper.save_to_iceberg.assert_not_called()


@pytest.mark.unit
def test_runner_refuses_new_local_player_outside_signed_post_match_plan(
    tmp_path,
    monkeypatch,
):
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.sofascore.workload_plan import qualify_work_unit
    from scrapers.sofascore.workload_runtime import partition_key

    engine = SimpleNamespace(
        run_id="scheduled-1::players",
        metrics=SimpleNamespace(snapshot=lambda: {"paid_proxy_bytes": 0}),
    )
    runtime = SimpleNamespace(
        engine=engine,
        raw_store=MagicMock(),
        manifest_store=MagicMock(),
    )
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._resolve_player_ids_from_bronze.return_value = []
    signed = SimpleNamespace(
        player_universe_ids=(
            qualify_work_unit(
                partition_key("ENG-Premier League", "2526"),
                "10",
            ),
        ),
        freshness_key=lambda scope: {
            "season": FRESHNESS,
            "match": "final",
            "player": "fixture-week",
        }[scope],
    )
    output = tmp_path / "player-universe-race.json"
    monkeypatch.setattr(
        runner,
        "_source_context",
        lambda *args: (TOURNAMENT_ID, SEASON_ID),
    )
    monkeypatch.setattr(
        runner,
        "_tournament_canonical_url",
        lambda *args: "https://www.sofascore.com/tournament/premier-league/17",
    )

    with (
        patch(
            "scrapers.sofascore.season_pipeline.plan_season_partition",
            # Production shape on a matchday: referee profiles still pending
            # (not `complete`), but that is not evidence about who played, so
            # the universe IS ready. Reverting the gate to `complete` must fail
            # this SIGNED-plan path too, not only the unsigned one (lesson №60).
            return_value=SimpleNamespace(complete=False, player_universe_ready=True),
        ),
        patch(
            "scrapers.sofascore.season_pipeline.squad_player_ids",
            return_value=("10", "11"),
        ),
        patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper),
    ):
        rc = runner._run_player_capture(
            leagues=["ENG-Premier League"],
            season=2025,
            limit=None,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=signed,
            workload_allocations=(),
            offline_replay=False,
        )

    assert rc == 1
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert "outside the signed player plan" in payload["errors"][0]
    scraper.save_to_iceberg.assert_not_called()


def _replayed_complete_partition(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    plan = _complete_plan_with_expansion_raw(raw_store, manifest)
    engine, transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
    )
    results = replay_season_specs(engine, plan.specs)
    assert transport.calls == 0
    return plan, results


@pytest.mark.unit
def test_partition_materializer_distinguishes_teams_by_source_id(tmp_path):
    plan, results = _replayed_complete_partition(tmp_path)
    index = next(
        i for i, result in enumerate(results)
        if result.manifest.key.endpoint == "standings_total"
    )
    result = results[index]
    rows = list(result.datasets["league_table"].rows)
    first = dict(rows[0])
    rows.append({**first, "team_id": str(int(first["team_id"]) + 1)})
    results[index] = replace(
        result,
        manifest=replace(result.manifest, row_count=len(rows)),
        datasets={"league_table": ParsedDataset("league_table", rows)},
    )

    materialized = materialize_season_partition(
        plan,
        results,
        canonical_league="ENG-Premier League",
        canonical_season="2025/26",
    )
    assert rows[0]["team"] == rows[-1]["team"]
    assert {row["team_id"] for row in materialized.standings_rows} == {
        row["team_id"] for row in rows
    }


@pytest.mark.unit
@pytest.mark.parametrize("team_id", ["", "  "])
def test_partition_materializer_rejects_empty_team_id_without_name_fallback(tmp_path, team_id):
    plan, results = _replayed_complete_partition(tmp_path)
    index = next(
        i for i, result in enumerate(results)
        if result.manifest.key.endpoint == "standings_total"
    )
    result = results[index]
    rows = list(result.datasets["league_table"].rows)
    rows[0]["team_id"] = team_id
    results[index] = replace(
        result,
        manifest=replace(result.manifest, row_count=len(rows)),
        datasets={"league_table": ParsedDataset("league_table", rows)},
    )

    with pytest.raises(SeasonMaterializationError, match="standings natural key has no team"):
        materialize_season_partition(
            plan,
            results,
            canonical_league="ENG-Premier League",
            canonical_season="2025/26",
        )


@pytest.mark.unit
def test_partition_materializer_rejects_duplicate_schedule_natural_key(tmp_path):
    plan, results = _replayed_complete_partition(tmp_path)
    index = next(
        i
        for i, result in enumerate(results)
        if result.manifest.key.endpoint == "schedule_last"
    )
    result = results[index]
    rows = list(result.datasets["schedule"].rows)
    rows.append(dict(rows[0]))
    results[index] = replace(
        result,
        manifest=replace(result.manifest, row_count=len(rows)),
        datasets={"schedule": ParsedDataset("schedule", rows)},
    )

    with pytest.raises(SeasonMaterializationError, match="duplicate schedule"):
        materialize_season_partition(
            plan,
            results,
            canonical_league="ENG-Premier League",
            canonical_season="2025/26",
        )


def _replayed_partition_with_cross_page_repeat(
    tmp_path,
    *,
    mutate=False,
    mutate_identity=False,
    unknown_column=False,
    user_count_tick=False,
    rename=False,
    placeholder_home=False,
):
    """Partition whose live-feed pages repeat event 14000001 on BOTH pages.

    A live paginated feed (e.g. the World Cup knockout stage) can shift a
    settled match between page windows, so the same event legally appears on
    two different pages with an identical payload (#951). ``mutate`` moves the
    repeat's KICK-OFF — the source rescheduling a match between two page
    fetches of one run, which is legal and must collapse. ``mutate_identity``
    swaps the home team, i.e. two different matches merged under one id — a
    data conflict that must stay a hard error. ``user_count_tick`` moves only
    the popularity counters between the two fetches, which is what the source
    really does (#1071). ``rename`` reproduces the 2026-08-23 NED repeat: the
    away team's display name and the tournament's live flag changed between
    the two pages. ``placeholder_home`` seeds the first page with an
    unresolved bracket slot as the home team that the later page resolves
    into the real team.
    """
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    event = _schedule_event(14000001)
    schedule_last_payload = None
    if user_count_tick or rename or placeholder_home:
        schedule_last_payload = _payload(FIXTURE_PATHS["schedule_last"])
    if rename:
        for seeded in schedule_last_payload["events"]:
            seeded["awayTeam"]["shortName"] = "PEC Zwolle"
            seeded["tournament"] = {"isLive": True}
        event["awayTeam"]["shortName"] = "Zwolle"
        event["tournament"] = {"isLive": False}
    if placeholder_home == "named":
        # #1351: a stub recognised only by its name, without ``disabled``.
        schedule_last_payload["events"][0]["homeTeam"] = {
            "id": 999903, "name": "W101", "slug": "w101", "gender": "M",
        }
    elif placeholder_home:
        schedule_last_payload["events"][0]["homeTeam"] = _placeholder_team(999901)
    if mutate:
        # Reproduce the 2026-08-20 production repeat exactly: the source moved
        # the fixture, so all three of these disagreed between the two pages.
        event["startTimestamp"] = int(event.get("startTimestamp") or 0) + 3600
        event["roundInfo"] = {"round": 23}
        event["detailId"] = 1
    if unknown_column:
        event["someBrandNewField"] = "changed"
    if mutate_identity:
        # Swap the sides: both teams stay in the participants roster, so this
        # trips the duplicate guard and not an earlier squad/evidence check.
        event["homeTeam"], event["awayTeam"] = (
            dict(event["awayTeam"]),
            dict(event["homeTeam"]),
        )
    if user_count_tick:
        for seeded in schedule_last_payload["events"]:
            _stamp_user_counts(seeded, home=59171, away=8138, tournament=32989)
        _stamp_user_counts(event, home=59115, away=8142, tournament=32953)
    _seed_complete_partition_roots(
        raw_store,
        schedule_last_payload=schedule_last_payload,
        schedule_next_payload={"events": [event], "hasNextPage": False},
    )
    plan = plan_season_partition(raw_store, manifest, **_common())
    for spec in plan.specs:
        if spec.key.endpoint == "squads":
            _seed_raw(raw_store, spec, FIXTURE_PATHS["squads"].read_bytes())
        elif spec.key.endpoint == "referee_profile":
            _seed_raw(
                raw_store,
                spec,
                FIXTURE_PATHS["referee_profile"].read_bytes(),
            )
    engine, transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
    )
    results = replay_season_specs(engine, plan.specs)
    assert transport.calls == 0
    return plan, results


@pytest.mark.unit
def test_partition_materializer_collapses_cross_page_schedule_repeat(tmp_path):
    """#951: an identical-payload repeat from ANOTHER page collapses to one
    row (page provenance and raw lineage are the only differences); the
    first-seen page wins."""
    plan, results = _replayed_partition_with_cross_page_repeat(tmp_path)
    materialization = materialize_season_partition(
        plan,
        results,
        canonical_league="ENG-Premier League",
        canonical_season="2025/26",
    )
    repeats = [
        row
        for row in materialization.schedule_rows
        if str(row["game_id"]) == "14000001"
    ]
    assert len(repeats) == 1
    assert repeats[0]["source_page_direction"] == "last"


@pytest.mark.unit
def test_partition_materializer_collapses_cross_page_repeat_with_ticking_user_counts(
    tmp_path,
):
    """#1071: the source's follower counters move between two page fetches of
    one run. That is not a data conflict — the match itself is identical — and
    it must not drop the whole season. One policy for every non-identity
    column: the fresher observation wins, counters included."""
    plan, results = _replayed_partition_with_cross_page_repeat(
        tmp_path,
        user_count_tick=True,
    )
    materialization = materialize_season_partition(
        plan,
        results,
        canonical_league="ENG-Premier League",
        canonical_season="2025/26",
    )
    repeats = [
        row
        for row in materialization.schedule_rows
        if str(row["game_id"]) == "14000001"
    ]
    assert len(repeats) == 1
    assert repeats[0]["source_page_direction"] == "next"
    assert repeats[0]["home_team_user_count"] == 59115
    assert repeats[0]["tournament_unique_tournament_user_count"] == 32953


@pytest.mark.unit
def test_partition_materializer_collapses_cross_page_repeat_after_rename(tmp_path):
    """Live incident 2026-08-23: NED dropped the day because the away team's
    display name ("PEC Zwolle" -> "Zwolle") and the tournament's live flag
    changed between the two page fetches of one run. Neither says WHICH match
    this is, so the repeat collapses and the newer observation wins."""
    plan, results = _replayed_partition_with_cross_page_repeat(
        tmp_path,
        rename=True,
    )
    materialization = materialize_season_partition(
        plan,
        results,
        canonical_league="ENG-Premier League",
        canonical_season="2025/26",
    )
    repeats = [
        row
        for row in materialization.schedule_rows
        if str(row["game_id"]) == "14000001"
    ]
    assert len(repeats) == 1
    assert repeats[0]["source_page_direction"] == "next"
    assert repeats[0]["away_team_short_name"] == "Zwolle"
    assert repeats[0]["tournament_is_live"] is False


@pytest.mark.unit
def test_partition_materializer_collapses_placeholder_resolved_on_later_page(
    tmp_path,
):
    """A cup bracket slot ("Winner of match N", ``disabled: true``, #946)
    resolving into the real team on a later page is the source filling in a
    slot, not a different match: the repeat collapses to the real team."""
    plan, results = _replayed_partition_with_cross_page_repeat(
        tmp_path,
        placeholder_home=True,
    )
    materialization = materialize_season_partition(
        plan,
        results,
        canonical_league="ENG-Premier League",
        canonical_season="2025/26",
    )
    repeats = [
        row
        for row in materialization.schedule_rows
        if str(row["game_id"]) == "14000001"
    ]
    assert len(repeats) == 1
    assert repeats[0]["source_page_direction"] == "next"
    assert str(repeats[0]["home_team_id"]) == "42"
    assert repeats[0].get("home_team_disabled") is not True


@pytest.mark.unit
def test_partition_materializer_collapses_named_placeholder_resolved_later(
    tmp_path,
):
    """#1351 (Astra r1): the cross-page dedup must use the same stub predicate
    as the team universe — a ``W101`` slot without ``disabled`` resolving into
    the real team is not a different match."""
    plan, results = _replayed_partition_with_cross_page_repeat(
        tmp_path,
        placeholder_home="named",
    )
    materialization = materialize_season_partition(
        plan,
        results,
        canonical_league="ENG-Premier League",
        canonical_season="2025/26",
    )
    repeats = [
        row
        for row in materialization.schedule_rows
        if str(row["game_id"]) == "14000001"
    ]
    assert len(repeats) == 1
    assert str(repeats[0]["home_team_id"]) == "42"


def _plan_with_missing(*endpoints, pending=None):
    """Bare plan whose missing/pending raw keys are the named endpoints, keyed
    exactly as production emits them."""

    def _key(endpoint):
        builder, target = {
            "referee_profile": (build_referee_profile_spec, {"referee_id": 1}),
            "squads": (build_squad_spec, {"team_id": 1}),
        }[endpoint]
        return builder(
            source_tournament_id="17",
            source_season_id="76986",
            freshness_key="day-2026-08-20",
            paid_proxy=False,
            **target,
        ).key

    keys = tuple(_key(endpoint) for endpoint in endpoints)
    pending_keys = (
        keys if pending is None else tuple(_key(endpoint) for endpoint in pending)
    )
    return SeasonPartitionPlan(
        source_tournament_id="17",
        source_season_id="76986",
        freshness_key="day-2026-08-20",
        event_freshness_key="final",
        specs=(),
        pending_keys=pending_keys,
        missing_raw_keys=keys,
        schedule_event_ids=(),
        team_ids=(),
        referee_ids=(),
    )


@pytest.mark.unit
def test_referee_profile_does_not_block_the_player_universe():
    """C2: the player branch has been dead since 2026-07-24 because a referee
    profile counted as evidence about who PLAYED.

    Referees are discovered partly from event pages captured AFTER the season
    phase, so demanding their profiles before the player phase of the same run
    is impossible by construction — any league that played a round is
    guaranteed 'incomplete' that day. A referee profile is an attribute of the
    match, not of the squad, so it must not gate players. Everything else still
    does.
    """
    plan = _plan_with_missing("referee_profile")
    assert plan.missing_raw_keys  # still captured, just not blocking
    assert plan.complete is False
    assert plan.player_universe_ready is True


@pytest.mark.unit
def test_referee_profile_does_not_block_the_match_phase():
    """C6: the same profile is no evidence for the match phase either — a
    stuck raw-only endpoint (410/403, canonicalised id #1081) must not drop a
    league's matches from the targets plan or fail its season runner."""
    plan = _plan_with_missing("referee_profile")
    assert plan.complete is False
    assert plan.match_phase_ready is True


@pytest.mark.unit
def test_a_missing_squad_still_blocks_the_player_universe():
    """The relaxation is referee-only: a missing squad is real evidence about
    who played and must keep the player phase closed."""
    plan = _plan_with_missing("referee_profile", "squads")
    assert plan.match_phase_ready is False
    assert plan.player_universe_ready is False


@pytest.mark.unit
def test_player_universe_stays_closed_while_evidence_gaps_remain():
    """`player_universe_evidence_gaps` is a different signal from raw keys and
    must keep blocking the PLAYER phase regardless of which endpoints are
    pending — and only that phase (#1351, решение 8)."""
    plan = replace(
        _plan_with_missing("referee_profile"),
        player_universe_evidence_gaps=("participants omitted team 42",),
    )
    assert plan.match_phase_ready is True
    assert plan.player_universe_ready is False


@pytest.mark.unit
def test_partition_materializer_collapses_rescheduled_cross_page_repeat(tmp_path):
    """Live incident 2026-08-20: a match moved between two page fetches of one
    run dropped the WHOLE day for every league.

    ``duplicate schedule natural key: ('FRA-Ligue 1','2627','16311125')
    (conflicting columns: ['detail_id','round_info_round','start_timestamp'])``
    — the same match, same teams, a new kick-off. Rescheduling is a legal
    source event, so the repeat must collapse and the NEWER observation must
    win; only a disagreement about WHICH match this is stays a hard error.
    """
    plan, results = _replayed_partition_with_cross_page_repeat(
        tmp_path,
        mutate=True,
    )
    materialization = materialize_season_partition(
        plan,
        results,
        canonical_league="ENG-Premier League",
        canonical_season="2025/26",
    )
    repeats = [
        row
        for row in materialization.schedule_rows
        if str(row["game_id"]) == "14000001"
    ]
    assert len(repeats) == 1
    # The rescheduled (next-page) observation is the newer one and wins.
    assert repeats[0]["source_page_direction"] == "next"


@pytest.mark.unit
@pytest.mark.parametrize(
    "column",
    sorted(set(BRONZE_SCHEDULE_COLUMNS) | _SCHEDULE_IDENTITY_COLUMNS),
)
def test_only_identity_columns_conflict_across_pages(column):
    """Every bronze schedule column: only the seven identity columns make a
    cross-page disagreement a conflict; everything else is state the source
    may legally move between two fetches."""
    expected = column in _SCHEDULE_IDENTITY_COLUMNS
    assert _is_schedule_identity_conflict(column, {column: 1}, {column: 2}) is expected


@pytest.mark.unit
def test_partition_materializer_collapses_an_unclassified_column_change(tmp_path):
    """A column nobody has classified disagreeing across two copies of one
    match is state, not identity: the fresher observation wins instead of the
    season failing until someone extends an allowlist (2026-08-20, 2026-08-23).
    """
    plan, results = _replayed_partition_with_cross_page_repeat(
        tmp_path,
        unknown_column=True,
    )
    materialization = materialize_season_partition(
        plan,
        results,
        canonical_league="ENG-Premier League",
        canonical_season="2025/26",
    )
    repeats = [
        row
        for row in materialization.schedule_rows
        if str(row["game_id"]) == "14000001"
    ]
    assert len(repeats) == 1
    assert repeats[0]["source_page_direction"] == "next"
    assert repeats[0]["some_brand_new_field"] == "changed"


@pytest.mark.unit
def test_partition_materializer_rejects_cross_page_identity_conflict(tmp_path):
    """A cross-page repeat whose IDENTITY disagrees (a different home team
    under the same game_id) is cross-contamination, not pagination noise — it
    must remain a hard error."""
    plan, results = _replayed_partition_with_cross_page_repeat(
        tmp_path,
        mutate_identity=True,
    )
    with pytest.raises(SeasonMaterializationError, match="duplicate schedule"):
        materialize_season_partition(
            plan,
            results,
            canonical_league="ENG-Premier League",
            canonical_season="2025/26",
        )


@pytest.mark.unit
def test_partition_materializer_conflict_names_the_disagreeing_columns(tmp_path):
    """A conflict must say WHICH columns disagree: without that the next
    occurrence costs a raw-store forensic dig before anyone can tell a
    live-feed race from a parser defect (#1071)."""
    plan, results = _replayed_partition_with_cross_page_repeat(
        tmp_path,
        mutate_identity=True,
    )
    with pytest.raises(SeasonMaterializationError) as excinfo:
        materialize_season_partition(
            plan,
            results,
            canonical_league="ENG-Premier League",
            canonical_season="2025/26",
        )
    message = str(excinfo.value)
    assert "conflicting columns" in message
    assert "home_team_id" in message
    assert "user_count" not in message


@pytest.mark.unit
@pytest.mark.parametrize("field", ["source_season_id", "season_id"])
def test_partition_materializer_rejects_normalized_season_mismatch(
    tmp_path,
    field,
):
    plan, results = _replayed_complete_partition(tmp_path)
    index = next(
        i
        for i, result in enumerate(results)
        if result.manifest.key.endpoint == "schedule_last"
    )
    result = results[index]
    rows = [dict(row) for row in result.datasets["schedule"].rows]
    rows[0][field] = 99999
    results[index] = replace(
        result,
        datasets={"schedule": ParsedDataset("schedule", rows)},
    )

    with pytest.raises(SeasonMaterializationError, match="season.*mismatch"):
        materialize_season_partition(
            plan,
            results,
            canonical_league="ENG-Premier League",
            canonical_season="2025/26",
        )


def _two_blocks_payload(first_id, second_id, *, name="Lebanese Second Division 25/26"):
    def row(team_id, pts):
        return {"team": {"id": team_id, "name": f"Club {team_id}"},
                "matches": 3, "wins": pts // 3, "draws": pts % 3,
                "losses": 3 - pts // 3 - pts % 3, "scoresFor": 5,
                "scoresAgainst": 2, "points": pts}
    return {"standings": [
        {"type": "total", "id": first_id, "name": name,
         "rows": [row(187262, 9), row(2, 4)]},
        {"type": "total", "id": second_id, "name": name,
         "rows": [row(187262, 7), row(3, 1)]},
    ]}


@pytest.mark.unit
def test_standings_same_block_name_different_id_is_not_a_schema_error():
    """#1351: 10 history scopes looped on ``duplicate standings row`` because
    two blocks shared a name; the block id is the real identity."""
    standings = build_standings_total_spec(**_common())
    table = standings.parsers["league_table"](_two_blocks_payload(1001, 1002))

    assert len(table) == 4
    assert len({(row["group"], row["team_id"]) for row in table}) == 4
    assert "group_id" not in table[0]


@pytest.mark.unit
def test_standings_true_duplicate_inside_one_block_still_fails():
    from scrapers.sofascore.capture_engine import SchemaValidationError

    standings = build_standings_total_spec(**_common())
    with pytest.raises(SchemaValidationError, match="duplicate standings row"):
        standings.parsers["league_table"](_two_blocks_payload(1001, 1001))


@pytest.mark.unit
@pytest.mark.parametrize(
    "team",
    [
        {"id": 999903, "name": "W101", "slug": "w101"},
        {"id": 999904, "name": "l7", "slug": "l7"},
        {"id": 999905, "name": "TBD", "slug": "tbd"},
        {"id": 999906, "name": "tba", "slug": "tba"},
        {"id": 999907, "name": "Winner QF1", "slug": "winner-of-match-12"},
        {"id": 999908, "name": "Loser SF2", "slug": "Loser-of-match-14"},
    ],
)
def test_named_bracket_stubs_are_placeholders_without_disabled_flag(team):
    """#1351: bracket stubs named W101/L101/TBD (or slugged winner-of-/loser-of-)
    arrive without ``disabled: true`` and failed the season as
    ``participants omitted scheduled team ids``."""
    from scrapers.sofascore.season_pipeline import _is_placeholder_team

    assert _is_placeholder_team(team) is True


@pytest.mark.unit
@pytest.mark.parametrize(
    "team",
    [
        {"id": 42, "name": "Arsenal", "slug": "arsenal"},
        {"id": 43, "name": "W1000", "slug": "w1000"},
        {"id": 44, "name": "Wolves", "slug": "wolverhampton"},
        {"id": 45, "name": "TBD United", "slug": "tbd-united"},
        {"id": 46, "name": "Arsenal", "slug": "arsenal", "disabled": False},
    ],
)
def test_real_teams_are_not_named_placeholders(team):
    from scrapers.sofascore.season_pipeline import _is_placeholder_team

    assert _is_placeholder_team(team) is False


@pytest.mark.unit
def test_named_placeholder_stays_out_of_team_universe(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    event = {
        "id": 14000301,
        "season": {"id": SEASON_ID, "name": "Premier League 25/26", "year": "25/26"},
        "status": {"type": "notstarted"},
        "startTimestamp": 1782000000,
        "homeTeam": {"id": 42, "name": "Arsenal", "gender": "M"},
        "awayTeam": {"id": 999903, "name": "W101", "slug": "w101", "gender": "M"},
        "roundInfo": {"round": 30},
    }
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="last", page=0, **_common()),
        {"events": [event], "hasNextPage": False},
    )
    _seed_json(
        raw_store,
        build_schedule_page_spec(direction="next", page=0, **_common()),
        _schedule_payload([], has_next=False),
    )
    _seed_json(
        raw_store,
        build_participants_spec(**_common()),
        {"teams": [{"id": 42, "name": "Arsenal", "gender": "M"}]},
    )

    plan = plan_season_partition(raw_store, manifest, **_common())

    assert plan.team_ids == ("42",)
    assert plan.placeholder_team_ids == ("999903",)
    assert plan.player_universe_evidence_gaps == ()


@pytest.mark.unit
def test_player_universe_gap_does_not_block_the_season_or_match_phase(tmp_path):
    """#1351 (решение 8): the player-universe gate lives only in the player
    phase. A season whose participants omit a real scheduled club (291:84027,
    25 attempts) used to fail ``materialize_season_partition`` at 0 traffic;
    now it publishes, the gaps are kept on the plan, and only the player
    phase refuses."""
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    evidence = _payload(PLAYER_EVIDENCE_CASES)
    _seed_complete_partition_roots(
        raw_store, participants_payload=evidence["partial_participants"]
    )
    initial = plan_season_partition(raw_store, manifest, **_common())
    _seed_stored_squads(
        raw_store,
        initial.team_ids,
        json.dumps(evidence["nonempty_squad"]).encode(),
    )
    for spec in initial.specs:
        if spec.key.endpoint == "referee_profile":
            _seed_raw(raw_store, spec, FIXTURE_PATHS["referee_profile"].read_bytes())
    engine, transport = _engine(
        tmp_path, raw_store=raw_store, manifest_store=manifest
    )
    replay_season_specs(engine, initial.specs)

    committed = plan_season_partition(raw_store, manifest, **_common())

    assert committed.player_universe_evidence_gaps == (
        "participants omitted scheduled team ids: 17,33,44",
    )
    assert committed.pending_keys == ()
    assert committed.complete is True
    assert committed.match_phase_ready is True
    assert committed.player_universe_ready is False
    materialized = replay_season_partition(
        engine,
        committed,
        canonical_league="ENG-Premier League",
        canonical_season="2025/26",
    )
    assert materialized.schedule_rows
    assert transport.calls == 0
    with pytest.raises(SeasonPlanningError, match="evidence is incomplete"):
        squad_player_ids(raw_store, committed)


@pytest.mark.unit
@pytest.mark.parametrize("profile_body", [
    b'{"referee":{"id":789719,"slug":"sofiia-prychyna"}}',
    b'{"referee":',
])
def test_rejected_optional_referee_keeps_raw_and_allows_real_season_commit(
    tmp_path, monkeypatch, profile_body,
):
    """The retained 791840 cross-talk must not poison independent schedule rows."""
    from dags.scripts import run_sofascore_scraper as runner

    raw = _raw_store(tmp_path)
    manifests = InMemoryManifestStore()
    _seed_complete_partition_roots(
        raw,
        schedule_last_payload=_schedule_payload([16412939], has_next=False),
        schedule_next_payload=_schedule_payload([], has_next=False),
    )
    _seed_full_event_referee(
        raw, event_id=16412939, referee_id=791840,
        referee_slug="sofia-prychyna", freshness_key="final",
    )
    profile = build_referee_profile_spec(
        referee_id=791840, expected_slugs=("sofia-prychyna",), **_common(),
    )
    _seed_raw(raw, profile, profile_body)
    plan = plan_season_partition(raw, manifests, event_freshness_key="final", **_common())
    assert profile.key in plan.pending_keys
    assert profile.key not in plan.missing_raw_keys
    engine, transport = _engine(tmp_path, raw_store=raw, manifest_store=manifests,
                                sink=DeferredCaptureSink())
    runtime = CaptureRuntime(engine, manifests, raw)
    monkeypatch.setenv("SOFASCORE_SEASON_FRESHNESS_KEY", FRESHNESS)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (TOURNAMENT_ID, SEASON_ID))
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._add_metadata.side_effect = lambda frame, entity: frame
    scraper.save_to_iceberg.side_effect = lambda **kw: "iceberg.bronze." + kw["table_name"]
    output = tmp_path / "rejected-referee.json"
    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_legacy(
            leagues=["ENG-Premier League"], season=2025, output_path=str(output),
            capture_runtime=runtime, workload_plan=None, offline_replay=True,
        )
    report = json.loads(output.read_text())
    assert rc == 0, report["errors"]
    assert transport.calls == 0
    assert report["manifest_committed"] is True
    assert report["match_phase_ready"] is True
    assert report["full_complete"] is False
    assert report["planned_endpoints"] == 7
    assert report["terminal_endpoints"] == 6
    assert report["rejected_endpoints"] == 1
    assert report["pending_endpoints"] == 1
    assert 0 < report["endpoint_completeness"] < 1
    assert report["traffic"]["endpoint_completeness"] == report["endpoint_completeness"]
    assert report["optional_endpoint_errors"][0]["status"] == "schema_error"
    from dags.utils.sofascore_dq import _aggregate_scope_counters

    dq_counters, _dq_rej, dq_violations = _aggregate_scope_counters(
        [{"phase": "season", "status": "success", **report}],
        require_complete=True,
    )
    assert dq_violations == []
    assert dq_counters["planned_endpoints"] == 7
    assert dq_counters["terminal_endpoints"] == 6
    assert dq_counters["rejected_endpoints"] == 1
    assert report["schedule_inventory"]["finished_matches"] == 1
    assert report["rounds_rows"] == 3
    assert report["cup_trees_rows"] == 2
    assert report["participants_rows"] == _full_participants_team_count()
    assert report["referee_profile_rows"] == 0
    published = [
        call.kwargs["table_name"] for call in scraper.save_to_iceberg.call_args_list
    ]
    # The rejected optional profile publishes raw-free normalized tables but
    # never its own.
    assert published == [
        "sofascore_schedule",
        "sofascore_league_table",
        "sofascore_rounds",
        "sofascore_cup_trees",
        "sofascore_participants",
    ]
    assert [receipt["table"] for receipt in report["publication_receipts"]] == published
    rejected = manifests.get(profile.key)
    assert rejected.status == ManifestStatus.SCHEMA_ERROR
    assert rejected.raw_content_hash
    assert raw.load_bytes(profile.raw_target)[0] == profile_body
    # A second planning/replay sees the same local rejection, without paid retry.
    retained = plan_season_partition(raw, manifests, event_freshness_key="final", **_common())
    assert retained.match_phase_ready
    assert retained.pending_keys == (profile.key,)
    assert retained.missing_raw_keys == ()


@pytest.mark.unit
def test_clean_season_commit_with_referee_emits_full_closure_and_no_deferred_errors(
    tmp_path, monkeypatch,
):
    """Clean season commit with a valid referee profile must emit terminal_endpoints ==
    planned_endpoints and empty optional_endpoint_errors (no stale DeferredMaterialization)."""
    from dags.scripts import run_sofascore_scraper as runner
    from dags.utils.sofascore_dq import _aggregate_scope_counters

    raw = _raw_store(tmp_path)
    manifests = InMemoryManifestStore()
    _seed_complete_partition_roots(
        raw,
        schedule_last_payload=_schedule_payload([16412939], has_next=False),
        schedule_next_payload=_schedule_payload([], has_next=False),
    )
    _seed_full_event_referee(
        raw, event_id=16412939, referee_id=791840,
        referee_slug="sofia-prychyna", freshness_key="final",
    )
    profile = build_referee_profile_spec(
        referee_id=791840, expected_slugs=("sofia-prychyna",), **_common(),
    )
    _seed_raw(
        raw,
        profile,
        b'{"referee":{"id":791840,"name":"Sofia Prychyna","slug":"sofia-prychyna"}}',
    )
    engine, transport = _engine(
        tmp_path, raw_store=raw, manifest_store=manifests, sink=DeferredCaptureSink(),
    )
    runtime = CaptureRuntime(engine, manifests, raw)
    monkeypatch.setenv("SOFASCORE_SEASON_FRESHNESS_KEY", FRESHNESS)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (TOURNAMENT_ID, SEASON_ID))
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._add_metadata.side_effect = lambda frame, entity: frame
    scraper.save_to_iceberg.side_effect = lambda **kw: "iceberg.bronze." + kw["table_name"]
    output = tmp_path / "clean-referee.json"
    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_legacy(
            leagues=["ENG-Premier League"], season=2025, output_path=str(output),
            capture_runtime=runtime, workload_plan=None, offline_replay=True,
        )
    report = json.loads(output.read_text())
    assert rc == 0, report["errors"]
    assert transport.calls == 0
    assert report["manifest_committed"] is True
    assert report["full_complete"] is True
    assert report["planned_endpoints"] == 7
    assert report["terminal_endpoints"] == 7
    assert report["rejected_endpoints"] == 0
    assert report["pending_endpoints"] == 0
    assert report["endpoint_completeness"] == 1.0
    assert report["optional_endpoint_errors"] == []
    dq_counters, _dq_rej, dq_violations = _aggregate_scope_counters(
        [{"phase": "season", "status": "success", **report}],
        require_complete=True,
    )
    assert dq_violations == []
    assert dq_counters["planned_endpoints"] == 7
    assert dq_counters["terminal_endpoints"] == 7
    assert dq_counters["rejected_endpoints"] == 0


@pytest.mark.unit
def test_rejected_required_schedule_still_aborts_season_planning(tmp_path):
    raw = _raw_store(tmp_path)
    spec = build_schedule_page_spec(direction="last", page=0, **_common())
    _seed_json(raw, spec, {"events": "wrong"})
    with pytest.raises(SeasonPlanningError, match="stored schema rejected"):
        plan_season_partition(raw, InMemoryManifestStore(), **_common())


@pytest.mark.unit
@pytest.mark.parametrize("failure", ["storage", "terminal", "lineage"])
def test_optional_referee_does_not_hide_storage_or_manifest_corruption(tmp_path, monkeypatch, failure):
    from scrapers.sofascore.raw_store import RawStoreError

    raw = _raw_store(tmp_path)
    manifests = InMemoryManifestStore()
    _seed_complete_partition_roots(raw)
    _seed_full_event_referee(raw, event_id=14000001, referee_id=791840,
                            referee_slug="sofia-prychyna", freshness_key="final")
    profile = build_referee_profile_spec(
        referee_id=791840, expected_slugs=("sofia-prychyna",), **_common(),
    )
    _seed_json(raw, profile, {"referee": {"id": 789719, "slug": "sofiia-prychyna"}})
    engine, _ = _engine(tmp_path, raw_store=raw, manifest_store=manifests)
    rejected = engine.capture(profile, offline=True, force_replay=True)
    assert rejected.manifest.status == ManifestStatus.SCHEMA_ERROR
    if failure == "terminal":
        manifests.upsert(replace(rejected.manifest, status=ManifestStatus.SUCCESS, row_count=1))
        with pytest.raises(SeasonPlanningError, match="terminal manifest points at rejected schema"):
            plan_season_partition(raw, manifests, event_freshness_key="final", **_common())
    elif failure == "storage":
        original_load = raw.load_bytes

        def load(target):
            if target == profile.raw_target:
                raise RawStoreError("corrupt referee blob")
            return original_load(target)

        monkeypatch.setattr(raw, "load_bytes", load)
        with pytest.raises(SeasonPlanningError, match="cannot read stored raw"):
            plan_season_partition(raw, manifests, event_freshness_key="final", **_common())
    else:
        plan = replace(_plan_with_missing(pending=("referee_profile",)),
                       specs=(profile,))
        forged = replace(rejected, raw=replace(rejected.raw, content_hash="wrong"))
        with pytest.raises(SeasonMaterializationError, match="invalid raw lineage"):
            materialize_season_partition(plan, [forged], canonical_league="SS-17",
                                         canonical_season="2526")


@pytest.mark.unit
def test_optional_referee_manifest_write_failure_stops_real_season_commit(tmp_path, monkeypatch):
    """The engine's SCHEMA_ERROR envelope can carry an infrastructure failure."""
    from dags.scripts import run_sofascore_scraper as runner

    raw = _raw_store(tmp_path)
    manifests = InMemoryManifestStore()
    _seed_complete_partition_roots(
        raw, schedule_last_payload=_schedule_payload([16412939], has_next=False),
        schedule_next_payload=_schedule_payload([], has_next=False),
    )
    _seed_full_event_referee(raw, event_id=16412939, referee_id=791840,
                            referee_slug="sofia-prychyna", freshness_key="final")
    profile = build_referee_profile_spec(referee_id=791840, **_common())
    _seed_json(raw, profile, {"referee": {"id": 791840, "slug": "sofia-prychyna"}})
    upsert = manifests.upsert

    def fail_success(record):
        if record.key == profile.key and record.status == ManifestStatus.SUCCESS:
            raise OSError("referee manifest storage unavailable")
        upsert(record)

    monkeypatch.setattr(manifests, "upsert", fail_success)
    engine, _ = _engine(tmp_path, raw_store=raw, manifest_store=manifests,
                        sink=DeferredCaptureSink())
    runtime = CaptureRuntime(engine, manifests, raw)
    monkeypatch.setenv("SOFASCORE_SEASON_FRESHNESS_KEY", FRESHNESS)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (TOURNAMENT_ID, SEASON_ID))
    output = tmp_path / "manifest-write-failure.json"
    scraper = MagicMock()
    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_legacy(
            leagues=["ENG-Premier League"], season=2025, output_path=str(output),
            capture_runtime=runtime, workload_plan=None, offline_replay=True,
        )
    report = json.loads(output.read_text())
    assert rc == 1
    assert "manifest_committed" not in report
    assert any("referee manifest storage unavailable" in error for error in report["errors"])
    record = manifests.get(profile.key)
    assert record.status == ManifestStatus.RETRYABLE_FAILURE
    assert record.error_type == "DeferredMaterialization"
    assert len(report["publication_receipts"]) == 6


@pytest.mark.unit
def test_season_fields_plan_is_exactly_the_four_field_specs(tmp_path):
    plan = plan_season_fields_partition(
        _raw_store(tmp_path), InMemoryManifestStore(), **_common()
    )

    assert [spec.key.endpoint for spec in plan.specs] == [
        "standings_total",
        "rounds",
        "cup_trees",
        "participants",
    ]
    assert all(
        spec.key.target_type == "season" and spec.key.freshness_key == FRESHNESS
        for spec in plan.specs
    )
    # A fresh admission-day key deliberately leaves every endpoint pending:
    # that is the re-purchase the phase exists for.
    assert plan.schedule_chain_complete
    assert not plan.complete
    assert {key.endpoint for key in plan.pending_keys} == {
        "standings_total",
        "rounds",
        "cup_trees",
        "participants",
    }
    assert {key.endpoint for key in plan.missing_raw_keys} == {
        "standings_total",
        "rounds",
        "cup_trees",
        "participants",
    }
    assert plan.team_ids == () and plan.referee_ids == ()


@pytest.mark.unit
def test_season_fields_plan_is_a_zero_byte_noop_once_terminal(tmp_path):
    raw_store = _raw_store(tmp_path)
    manifests = InMemoryManifestStore()
    specs = [
        build_standings_total_spec(**_common()),
        build_rounds_spec(**_common()),
        build_cup_trees_spec(**_common()),
        build_participants_spec(**_common()),
    ]
    for spec in specs:
        _seed_raw(raw_store, spec, FIXTURE_PATHS[spec.key.endpoint].read_bytes())
    engine, transport = _engine(
        tmp_path, raw_store=raw_store, manifest_store=manifests
    )
    results = replay_season_specs(engine, specs)
    assert transport.calls == 0
    for result in results:
        manifests.upsert(result.manifest)

    plan = plan_season_fields_partition(raw_store, manifests, **_common())

    assert plan.complete
    assert plan.pending_keys == ()
    assert plan.missing_raw_keys == ()
    # The four retained payloads replay without any schedule evidence.
    assert plan.schedule_chain_complete


@pytest.mark.unit
def test_season_fields_plan_rejects_a_blank_freshness_key(tmp_path):
    with pytest.raises(ValueError, match="freshness_key"):
        plan_season_fields_partition(
            _raw_store(tmp_path),
            InMemoryManifestStore(),
            **{**_common(), "freshness_key": "  "},
        )


@pytest.mark.unit
def test_runner_season_fields_publishes_four_datasets_without_schedule(tmp_path, monkeypatch):
    """#1368: the fields entity replays and publishes ONLY the four season
    endpoints — no schedule pages, no referee profiles, no schedule
    inventory that a consumer could misread as season evidence."""
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.base.base_scraper import BaseScraper
    from scrapers.sofascore import SofaScoreScraper

    monkeypatch.setattr(
        "utils.proxy_traffic.record_traffic_run", lambda *args, **kwargs: False
    )
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    # Retained raw for exactly the four field endpoints, no manifests yet:
    # the run must publish from local replay without any source access.
    for builder in (
        build_standings_total_spec,
        build_rounds_spec,
        build_cup_trees_spec,
        build_participants_spec,
    ):
        spec = builder(**_common())
        _seed_raw(raw_store, spec, FIXTURE_PATHS[spec.key.endpoint].read_bytes())
    engine, transport = _engine(
        tmp_path,
        raw_store=raw_store,
        manifest_store=manifest,
        sink=DeferredCaptureSink(),
    )
    runtime = CaptureRuntime(engine, manifest, raw_store)
    monkeypatch.setenv("SOFASCORE_SEASON_FIELDS_FRESHNESS_KEY", FRESHNESS)
    monkeypatch.setattr(
        runner, "_source_context", lambda *args: (TOURNAMENT_ID, SEASON_ID)
    )
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._add_metadata.side_effect = lambda frame, entity: frame.assign(
        _entity_type=entity,
        _ingested_at="fixture",
    )
    pytest.importorskip("pyiceberg")
    from pyiceberg.catalog.sql import SqlCatalog
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
    from scrapers.base.trino_manager import TrinoTableManager
    from scrapers.sofascore import iceberg_writer
    from scrapers.sofascore.iceberg_writer import SofaScoreIcebergWriter

    monkeypatch.delenv("SOFASCORE_BRONZE_WRITER", raising=False)
    monkeypatch.setattr(
        TrinoTableManager,
        "__init__",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("Trino must not be called")),
    )
    warehouse = tmp_path / "season_fields_warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    db_path = tmp_path / "season_fields_catalog.db"
    catalog_fn = lambda: SqlCatalog(
        "season_fields_test",
        uri=f"sqlite:///{db_path}",
        warehouse=warehouse.as_uri(),
    )
    pywriter = PyIcebergBronzeWriter(catalog_factory=catalog_fn)
    monkeypatch.setattr(
        iceberg_writer,
        "get_sofascore_pyiceberg_writer",
        lambda **kwargs: pywriter,
    )
    scraper._iceberg_writer = SofaScoreIcebergWriter(pyiceberg_writer=pywriter)
    scraper._stats = {"tables_written": []}
    scraper.SOURCE_NAME = "sofascore"
    scraper.save_to_iceberg.side_effect = lambda **kwargs: (
        SofaScoreScraper.save_to_iceberg(scraper, **kwargs)
    )
    output = tmp_path / "season-fields.json"

    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_legacy(
            leagues=["SS-17"],
            season=2025,
            output_path=str(output),
            capture_runtime=runtime,
            workload_plan=None,
            offline_replay=True,
            entity="season_fields",
        )

    assert rc == 0
    assert transport.calls == 0
    payload = json.loads(output.read_text(encoding="utf-8"))
    assert payload["entity"] == "season_fields"
    assert payload["freshness_key"] == FRESHNESS
    assert payload["planned_endpoints"] == 4
    assert payload["pending_endpoints"] == 0
    assert payload["schedule_rows"] == 0
    assert payload["league_table_rows"] == 4
    assert payload["rounds_rows"] == 3
    assert payload["cup_trees_rows"] == 2
    # The base participants fixture carries two teams; the fields phase
    # publishes exactly what the endpoint returned.
    assert payload["participants_rows"] == 2
    assert payload["referee_profile_rows"] == 0
    assert "schedule_inventory" not in payload
    assert [
        receipt["table"] for receipt in payload["publication_receipts"]
    ] == [
        "sofascore_league_table",
        "sofascore_rounds",
        "sofascore_cup_trees",
        "sofascore_participants",
    ]
    assert not catalog_fn().table_exists("bronze.sofascore_schedule")
    assert pywriter.scan_table("bronze", "sofascore_league_table").num_rows == 4
    assert pywriter.scan_table("bronze", "sofascore_rounds").num_rows == 3
    assert pywriter.scan_table("bronze", "sofascore_cup_trees").num_rows == 2
    assert pywriter.scan_table("bronze", "sofascore_participants").num_rows == 2
    committed = plan_season_fields_partition(
        raw_store, manifest, **_common()
    )
    assert committed.complete


def _offline_season_run(tmp_path, monkeypatch, *, raw_store, manifest, pywriter, output):
    """Real runner -> SofaScoreScraper.save_to_iceberg -> PyIceberg SqlCatalog."""
    from dags.scripts import run_sofascore_scraper as runner
    from scrapers.base.base_scraper import BaseScraper
    from scrapers.sofascore import SofaScoreScraper
    from scrapers.sofascore.iceberg_writer import SofaScoreIcebergWriter

    engine, transport = _engine(
        tmp_path, raw_store=raw_store, manifest_store=manifest, sink=DeferredCaptureSink(),
    )
    scraper = MagicMock()
    scraper.__enter__.return_value = scraper
    scraper.__exit__.return_value = False
    scraper._add_metadata.side_effect = lambda frame, entity: frame.assign(
        _entity_type=entity, _ingested_at="fixture",
    )
    scraper._iceberg_writer = SofaScoreIcebergWriter(pyiceberg_writer=pywriter)
    scraper._stats = {"tables_written": []}
    scraper.SOURCE_NAME = "sofascore"
    scraper.save_to_iceberg.side_effect = lambda **kwargs: (
        SofaScoreScraper.save_to_iceberg(scraper, **kwargs)
    )
    scraper._build_partition_delete_filter.side_effect = (
        BaseScraper._build_partition_delete_filter
    )
    with patch("scrapers.sofascore.SofaScoreScraper", return_value=scraper):
        rc = runner._run_legacy(
            leagues=["SS-17"], season=2025, output_path=str(output),
            capture_runtime=CaptureRuntime(engine, manifest, raw_store),
            workload_plan=None, offline_replay=True,
        )
    assert transport.calls == 0
    return rc, json.loads(output.read_text(encoding="utf-8"))


@pytest.mark.unit
def test_rounds_replace_guard_skips_only_rounds_and_season_still_commits(tmp_path, monkeypatch):
    """S3: the source answers the saved 3-round page for a partition that
    already holds 10 rounds. The guard keeps the 10 rows, the season commit
    (schedule, other fields, manifest) continues, and the refusal is recorded
    so the match phase of the scope is no longer blocked forever."""
    pytest.importorskip("pyiceberg")
    from pyiceberg.catalog.sql import SqlCatalog
    from dags.scripts import run_sofascore_scraper as runner
    from dags.scripts.run_sofascore_scope_cycle import _phase_report
    from scrapers.base.pyiceberg_writer import PyIcebergBronzeWriter
    from scrapers.base.trino_manager import TrinoTableManager
    from scrapers.sofascore import iceberg_writer

    monkeypatch.setattr("utils.proxy_traffic.record_traffic_run", lambda *args, **kwargs: False)
    monkeypatch.setenv("SOFASCORE_SEASON_FRESHNESS_KEY", FRESHNESS)
    monkeypatch.delenv("SOFASCORE_BRONZE_WRITER", raising=False)
    monkeypatch.setattr(runner, "_source_context", lambda *args: (TOURNAMENT_ID, SEASON_ID))
    monkeypatch.setattr(
        TrinoTableManager, "__init__",
        lambda *a, **kw: (_ for _ in ()).throw(AssertionError("Trino must not be called")),
    )
    warehouse = tmp_path / "guard_warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    pywriter = PyIcebergBronzeWriter(
        catalog_factory=lambda: SqlCatalog(
            "rounds_guard_test", uri=f"sqlite:///{tmp_path / 'guard_catalog.db'}",
            warehouse=warehouse.as_uri(),
        )
    )
    monkeypatch.setattr(iceberg_writer, "get_sofascore_pyiceberg_writer", lambda **kwargs: pywriter)

    # Earlier capture: the same season page shape with ten rounds.
    earlier_store = RawPayloadStore(fs.LocalFileSystem(), str(tmp_path / "raw-earlier"))
    earlier_manifest = InMemoryManifestStore()
    _complete_plan_with_expansion_raw(earlier_store, earlier_manifest)
    ten_rounds = _payload(FIXTURE_PATHS["rounds"])
    ten_rounds["rounds"] = [{"round": n, "name": f"Round {n}"} for n in range(1, 11)]
    _seed_json(earlier_store, build_rounds_spec(**_common()), ten_rounds)
    rc, earlier = _offline_season_run(
        tmp_path, monkeypatch, raw_store=earlier_store, manifest=earlier_manifest,
        pywriter=pywriter, output=tmp_path / "season-earlier.json",
    )
    assert rc == 0 and earlier["rounds_rows"] == 10

    # Now the saved real page with three rounds: 3 < 90% of 10.
    raw_store = _raw_store(tmp_path)
    manifest = InMemoryManifestStore()
    _complete_plan_with_expansion_raw(raw_store, manifest)
    rc, report = _offline_season_run(
        tmp_path, monkeypatch, raw_store=raw_store, manifest=manifest,
        pywriter=pywriter, output=tmp_path / "season-guarded.json",
    )

    assert rc == 0
    rounds = pywriter.scan_table(
        "bronze", "sofascore_rounds", row_filter={"league": "SS-17", "season": "2526"}
    )
    assert sorted(rounds["round_id"].to_pylist(), key=int) == [str(n) for n in range(1, 11)]
    [reject] = report["season_field_guard_rejects"]
    assert reject["table"] == "sofascore_rounds" and reject["rows"] == 3
    assert reject["reason"].startswith("SOFASCORE_REPLACE_GUARD: ")
    assert report["rounds_rows"] == 0
    assert [r["table"] for r in report["publication_receipts"]] == [
        "sofascore_schedule", "sofascore_league_table",
        "sofascore_cup_trees", "sofascore_participants",
    ]
    assert report["errors"] == []
    assert report["manifest_committed"] is True and report["match_phase_ready"] is True
    committed = plan_season_partition(
        raw_store, manifest, source_tournament_id=TOURNAMENT_ID, source_season_id=SEASON_ID,
        freshness_key=FRESHNESS, event_freshness_key="final", paid_proxy=True,
    )
    assert committed.match_phase_ready
    # The scope-cycle phase report keeps the refusal for owner review.
    assert _phase_report(tmp_path / "season-guarded.json")["season_field_guard_rejects"] == [reject]