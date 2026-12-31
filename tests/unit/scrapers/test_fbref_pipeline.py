from __future__ import annotations

import hashlib
import gzip
import gc
import json
import logging
import re
import time
import uuid
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import get_args, get_type_hints

import pytest

from scrapers.fbref.camoufox_fetch import GEOIP_BYTE_RESERVATION_BYTES
from scrapers.base.trino_manager import TrinoError
from scrapers.fbref.bronze import (
    GenericPagePersistItem,
    PAGE_MANIFEST_TABLE,
    TABLE_CELLS_TABLE,
    TABLE_INVENTORY_TABLE,
)
from scrapers.fbref.control import (
    ControlStoreConfigError,
    LeaseLost,
    MigrationError,
    StateConflict,
)
from scrapers.fbref.control.models import (
    BudgetReservation,
    CohortTarget,
    FrontierTarget,
    ObservationLease,
    TargetLease,
    ThrottleSlot,
)
from scrapers.fbref.control.store import BudgetExceeded
from scrapers.fbref.fetcher import (
    FETCHER_VERSION,
    PERSISTENT_SESSION_MAX_AGE_SECONDS,
    FetchError,
    FetchResponse,
    PersistentMeteredSessionReceipt,
)
from scrapers.fbref.match_parser import (
    DatasetParseResult,
    DatasetStatus,
    MatchParseResult,
)
from scrapers.fbref.bronze import GenericPersistenceError
from scrapers.fbref.page_document import PAGE_DOCUMENT_VERSION, PageDocument
from scrapers.fbref import pipeline as pipeline_module
from scrapers.fbref.pipeline import (
    ContentGuardFailure,
    FBrefPipeline,
    FETCH_LEASE_SECONDS,
    _FrontierSeedCandidate,
    FetchWaveError,
    LiveRunResult,
    ParseWaveError,
    PipelineError,
    PipelineSettings,
    RunValidationError,
    SENTINEL_COMPETITIONS,
    WaveResult,
    _is_mass_redirect,
    _is_squad_non_roster_url,
    _is_run_mass_redirect,
    _season_with_registry_redirect,
    affordable_clearance_reservation,
    backfill_season_cohort_capacity,
    frontier_target,
    live_wave_target_capacity,
    page_target_from_link,
    wave_target_capacity,
    _bounded_int,
    _LiveFetchSession,
    _session_failure,
    CLEARANCE_EXHAUSTED_RETRY_DELAY_SECONDS,
    MAX_CLEARANCE_EXHAUSTED_TARGETS,
    MAX_CONSECUTIVE_CLEARANCE_REFRESHES,
    MAX_CONSECUTIVE_GEOIP_FAILURES,
    MAX_GEOIP_FAILURES_PER_RUN,
)
from scrapers.fbref.discovery import (
    CalendarType,
    CompetitionFormat,
    CompetitionGender,
    CompetitionRef,
    DISCOVERY_PARSER_VERSION,
    DiscoveredPageLink,
    MatchRef,
    ParticipantType,
    SeasonRef,
)
from scrapers.fbref.raw_store import (
    PageTarget,
    RawPageStore,
    competition_index_target,
    match_page_target,
    season_page_target,
)
from scrapers.fbref.settings import (
    DEFAULT_DOMAIN_INTERVAL_SECONDS,
    DEFAULT_REQUEST_RESERVATION_BYTES,
    MIN_DOMAIN_INTERVAL_SECONDS,
)
from scrapers.fbref.typed_bronze import (
    MATCH_AVAILABILITY_TABLE,
    MATCH_DATASET_TABLES,
    TYPED_BRONZE_PARSER_VERSION,
    TypedMatchPersistItem,
    TypedSourceContext,
    typed_result_requires_persistence,
)


NOW = datetime(2026, 7, 11, 12, 0, tzinfo=timezone.utc)


def test_nine_mib_page_reservation_is_shared_by_every_run_profile():
    profiles = (
        PipelineSettings(run_type="current"),
        PipelineSettings(run_type="backfill"),
        PipelineSettings(run_type="replay"),
        PipelineSettings.acceptance(scope="current"),
        PipelineSettings.acceptance(scope="history"),
        PipelineSettings.acceptance_replay(),
    )

    assert DEFAULT_REQUEST_RESERVATION_BYTES == 9 * 1024 * 1024
    assert {profile.request_reservation_bytes for profile in profiles} == {
        DEFAULT_REQUEST_RESERVATION_BYTES
    }


def test_persistent_tail_reservation_failure_closes_empty_control_session():
    events = []

    class Fetcher:
        def begin_metered_session(self, session_id):
            events.append(("begin", session_id))
            return 0

        def finalize_metered_session(self):
            events.append("provider_finalized")
            return {"session_id": "session-1"}

    class Control:
        def reserve_clearance_session_tail(self, *_args, **_kwargs):
            raise RuntimeError("tail reserve unavailable")

        def close_clearance_session(self, session_id, *, status):
            events.append(("control_closed", session_id, status))

        def settle_clearance_session_tail(self, *_args, **_kwargs):
            raise AssertionError("a missing tail must not be settled")

    live = _LiveFetchSession(
        fetcher=Fetcher(), persistent_enabled=True
    )
    live.attach_control_session("session-1")

    with pytest.raises(RuntimeError, match="tail reserve unavailable"):
        live.begin_persistent(Control(), run_id="run-1", tail_bytes=10)
    live.finalize(Control(), status="failed")

    assert live.state == "control_closed"
    assert events == [
        ("begin", "session-1"),
        "provider_finalized",
        ("control_closed", "session-1", "failed"),
    ]


def test_terminal_persistent_tail_still_releases_closed_fetcher_stack():
    events = []

    class Fetcher:
        def finalize_metered_session(self):
            events.append("provider_finalized")
            return {"session_id": "session-1"}

    class Control:
        def settle_clearance_session_tail(self, _session_id, _receipt):
            events.append("tail_settled")
            return {"terminal": True}

        def close_clearance_session(self, _session_id, *, status):
            events.append(("control_closed", status))

    live = _LiveFetchSession(
        fetcher=Fetcher(), persistent_enabled=True
    )
    live.attach_control_session("session-1")
    live.state = "active"
    live.tail_reserved = True
    live.stack.callback(events.append, "stack_released")

    with pytest.raises(FetchWaveError, match="tail exceeded"):
        live.close(Control(), status="closed")

    assert live.fetcher is None
    assert live.session_id is None
    assert events == [
        "provider_finalized",
        "tail_settled",
        ("control_closed", "failed"),
        "stack_released",
    ]


def test_persistent_rollover_waits_for_retryable_tail_and_control_close():
    events = []

    class Fetcher:
        def begin_metered_session(self, session_id):
            events.append(("meter_begin", session_id))
            return 0

        def finalize_metered_session(self):
            events.append("provider_finalized")
            return {"session_id": "session-1"}

    class Control:
        settle_attempts = 0

        def reserve_clearance_session_tail(self, _run_id, session_id, **_kwargs):
            events.append(("tail_reserved", session_id))

        def settle_clearance_session_tail(self, session_id, _receipt):
            self.settle_attempts += 1
            events.append(("tail_settle", session_id, self.settle_attempts))
            if self.settle_attempts == 1:
                raise RuntimeError("temporary tail store failure")
            return {"terminal": False}

        def close_clearance_session(self, session_id, *, status):
            events.append(("control_closed", session_id, status))

    control = Control()
    live = _LiveFetchSession(fetcher=Fetcher(), persistent_enabled=True)
    live.attach_control_session("session-1")
    live.begin_persistent(control, run_id="run-1", tail_bytes=10)

    with pytest.raises(FetchWaveError, match="finalizer failed"):
        live.finalize(control, status="failed")
    with pytest.raises(PipelineError, match="not finalized"):
        live.attach_control_session("session-2")

    live.finalize(control, status="failed")
    live.attach_control_session("session-2")
    live.begin_persistent(control, run_id="run-1", tail_bytes=10)

    assert live.state == "active"
    assert events.index(("control_closed", "session-1", "failed")) < (
        events.index(("meter_begin", "session-2"))
    )


@pytest.mark.parametrize(
    ("request_limit", "byte_limit", "expected"),
    [
        (100, 50 * 1024 * 1024, 5),
        (200, 100 * 1024 * 1024, 9),
    ],
)
def test_wave_capacity_matches_live_canary_and_production_admission(
    request_limit, byte_limit, expected
):
    settings = PipelineSettings(
        run_type="backfill",
        request_limit=request_limit,
        byte_limit=byte_limit,
        shard_size=25,
    )

    assert wave_target_capacity(settings) == expected


@pytest.mark.parametrize(
    ("request_limit", "byte_limit", "expected"),
    [
        (100, 50 * 1024 * 1024, 7),
        (200, 100 * 1024 * 1024, 14),
    ],
)
def test_backfill_season_cohort_retains_conservative_aggregate_contract(
    request_limit, byte_limit, expected
):
    settings = PipelineSettings(
        run_type="backfill",
        request_limit=request_limit,
        byte_limit=byte_limit,
        shard_size=25,
    )

    assert backfill_season_cohort_capacity(settings) == expected


@pytest.mark.parametrize(
    ("request_limit", "byte_limit", "expected"),
    [
        (100, 50 * 1024 * 1024, 25),
        (200, 100 * 1024 * 1024, 25),
    ],
)
def test_live_wave_capacity_uses_sequential_byte_reservations(
    request_limit, byte_limit, expected
):
    settings = PipelineSettings(
        run_type="current",
        request_limit=request_limit,
        byte_limit=byte_limit,
        shard_size=25,
    )

    assert live_wave_target_capacity(settings) == expected
    assert live_wave_target_capacity(
        settings, request_remaining=19, byte_remaining=byte_limit
    ) == 0
    assert live_wave_target_capacity(
        settings, request_remaining=100, byte_remaining=6 * 1024 * 1024
    ) == 0


def test_persistent_capacity_funds_one_extra_zero_request_tail_reservation():
    common = dict(
        run_type="current",
        request_limit=100,
        byte_limit=1000,
        shard_size=25,
        request_reservation_bytes=100,
        bootstrap_request_reservation=1,
        bootstrap_byte_reservation=10,
    )
    legacy = PipelineSettings(**common, persistent_http_session=False)
    persistent = PipelineSettings(**common, persistent_http_session=True)

    assert wave_target_capacity(legacy) == 9
    assert wave_target_capacity(persistent) == 8
    assert live_wave_target_capacity(
        legacy, request_remaining=100, byte_remaining=110
    ) == 25
    assert live_wave_target_capacity(
        persistent, request_remaining=100, byte_remaining=110
    ) == 0
    assert affordable_clearance_reservation(
        legacy, request_remaining=3, byte_remaining=110
    ) == (1, 10)
    assert affordable_clearance_reservation(
        persistent, request_remaining=3, byte_remaining=110
    ) is None
    assert affordable_clearance_reservation(
        persistent, request_remaining=3, byte_remaining=210
    ) == (1, 10)


def test_acceptance_settings_are_fixed_live_and_zero_network_profiles():
    current = PipelineSettings.acceptance(scope="current")
    history = PipelineSettings.acceptance(scope="history")
    replay = PipelineSettings.acceptance_replay()

    assert (current.run_type, current.request_limit, current.byte_limit) == (
        "current",
        100,
        50 * 1024 * 1024,
    )
    assert current.shard_size == history.shard_size == 25
    assert history.run_type == "backfill"
    assert (replay.run_type, replay.request_limit, replay.byte_limit) == (
        "replay",
        0,
        0,
    )
    with pytest.raises(ValueError, match="current or history"):
        PipelineSettings.acceptance(scope="all")
    with pytest.raises(ValueError, match="exactly 25"):
        PipelineSettings.acceptance_replay(shard_size=24)


def _complete_sentinel_coverage():
    return {
        name: {
            "published": True,
            "competition_id": str(index),
            "gender": "male",
            "eligibility": "eligible",
        }
        for index, name in enumerate(SENTINEL_COMPETITIONS, start=1)
    }


class FakeWriter:
    def __init__(self):
        self.pages = []
        self.batch_sizes = []
        self.batch_error = None

    def persist_page(self, page, **kwargs):
        self.pages.append((page, kwargs))
        return {"cells": 0, "tables": len(page.tables), "manifest": 1}

    def persist_pages(self, items):
        materialized = tuple(items)
        self.batch_sizes.append(len(materialized))
        if self.batch_error is not None:
            raise self.batch_error
        return [
            self.persist_page(
                item.page,
                canonical_url=item.canonical_url,
                run_id=item.run_id,
                staging_identity=item.staging_identity,
            )
            for item in materialized
        ]


class ContractWriter(FakeWriter):
    """Exercise the real writer's fail-closed handling of page.errors."""

    def persist_page(self, page, **kwargs):
        if page.errors:
            raise RuntimeError(f"generic contract failed: {page.errors}")
        return super().persist_page(page, **kwargs)


class FakeTypedWriter:
    def __init__(self, *, fail=False, events=None):
        self.fail = fail
        self.calls = []
        self.events = events
        self.batch_sizes = []
        self.batch_error = None

    def persist_schedule(self, parsed, **kwargs):
        self.calls.append(("schedule", parsed, kwargs))
        if self.events is not None:
            self.events.append("typed_write:schedule")
        if self.fail:
            raise RuntimeError("typed persistence failed")
        return {"schedule": parsed.row_count}

    def persist_season_stats(self, parsed, **kwargs):
        self.calls.append(("season", parsed, kwargs))
        return {
            name: dataset.row_count
            for name, dataset in parsed.items()
            if typed_result_requires_persistence(dataset)
        }

    def persist_table_snapshot(self, parsed, **kwargs):
        self.calls.append((parsed.dataset, parsed, kwargs))
        return {parsed.dataset: parsed.row_count} if typed_result_requires_persistence(parsed) else {}

    def persist_match(self, parsed, **kwargs):
        self.calls.append(("match", parsed, kwargs))
        if self.events is not None:
            self.events.append(f"typed_write:match:{kwargs['match_id']}")
        return {
            name: dataset.row_count
            for name, dataset in parsed.datasets.items()
            if dataset.status.value == "available"
        }

    def persist_matches(self, items):
        materialized = tuple(items)
        self.batch_sizes.append(len(materialized))
        if self.batch_error is not None:
            raise self.batch_error
        counts = [
            self.persist_match(
                item.parsed,
                match_id=item.match_id,
                context=item.context,
                run_id=item.run_id,
                target_identity=item.target_identity,
            )
            for item in materialized
        ]
        if self.events is not None:
            self.events.append("typed_batch:availability")
        return counts


class FakeTypedAdapter:
    def __init__(self, writer):
        self.writer = writer


class FakeReplayControl:
    def __init__(self, run_id, source_run_id, mode, targets):
        self.run_id = str(run_id)
        self.source_run_id = str(source_run_id)
        self.mode = str(mode)
        self.targets = [dict(target) for target in targets]
        self.guards = []
        self.manifests = []
        self.completed = []

    @contextmanager
    def guard_latest_content(
        self, target_id, content_hash, logical_refresh_id
    ):
        self.guards.append(
            (str(target_id), str(content_hash), str(logical_refresh_id))
        )
        yield True

    def observation_lease(self, logical_refresh_id):
        target = next(
            item
            for item in self.targets
            if item["logical_refresh_id"] == str(logical_refresh_id)
        )
        return ObservationLease(
            logical_refresh_id=str(logical_refresh_id),
            target_id=target["target_id"],
            content_hash=target["content_hash"],
            parser_version=target["parser_version"],
            typed_parser_version=target["typed_parser_version"],
            stateful_parser_version=target["stateful_parser_version"],
            claim_token=str(uuid.uuid4()),
            lease_expires_at=NOW + timedelta(hours=1),
        )

    def record_dataset_manifest(self, **kwargs):
        self.manifests.append(dict(kwargs))

    def complete_observation_processing(self, lease, **kwargs):
        self.completed.append((lease, dict(kwargs)))


class FakeControl:
    def record_match_report_observations(self, **kwargs):
        self.report_observations.append(kwargs)

    def settle_unscheduled_incomplete_match(self, *_args, **_kwargs):
        return None

    def match_detail_coverage(self, *_args, **_kwargs):
        return {
            "match_events": {"populated_match_count": 1, "exhausted_match_count": 0},
            "lineups": {"populated_match_count": 1, "exhausted_match_count": 0},
        }

    def __init__(self, raw_store=None):
        self.raw_store = raw_store
        self.events = []
        self.batch_guards = []
        self.frontier = {}
        self.fetches = []
        self.registry = {}
        self.seasons = []
        self.season_aliases = {}
        self.season_alias_calls = []
        self.manifests = []
        self.observations = {}
        self.provenance = []
        self.report_observations = []
        self.frontier_batches = []
        self.completed = []
        self.failed = []
        self.snapshots = []
        self.reservations = []
        self.settlements = []
        self.session_metrics = []
        self.heartbeats = []
        self.claim_calls = []
        self.observation_claim_calls = []
        self.replay_control_runs = []
        self.recovery_run_types = []
        self.reparse_limits = []
        self.eligible_competition_calls = 0
        self.run = {
            "run_type": "current",
            "status": "succeeded",
            "request_limit": 25,
            "byte_limit": 25 * 1024 * 1024,
            "requests_used": 0,
            "bytes_used": 0,
            "requests_reserved": 0,
            "bytes_reserved": 0,
        }

    def get_run(self, run_id):
        return dict(self.run)

    def create_due_run_cohort(self, run_id, *, page_kinds, limit):
        self.events.append("cohort")
        return [
            CohortTarget(
                target_id="fbref:competition_index:all",
                logical_refresh_id=str(uuid.UUID(int=2)),
                ordinal=0,
            )
        ][:limit]

    def claim_targets(
        self,
        run_id,
        worker_id,
        *,
        limit,
        lease_seconds,
        page_kinds=None,
        refresh_policies=None,
    ):
        self.events.append("claim")
        self.claim_calls.append({
            "limit": limit,
            "lease_seconds": lease_seconds,
            "page_kinds": page_kinds,
            "refresh_policies": refresh_policies,
        })
        return [
            TargetLease(
                attempt_id=str(uuid.UUID(int=3)),
                run_id=run_id,
                target_id="fbref:competition_index:all",
                logical_refresh_id=str(uuid.UUID(int=2)),
                canonical_url="https://fbref.com/en/comps/",
                page_kind="competition_index",
                source_ids={"competition_index": "all"},
                claim_token=str(uuid.UUID(int=4)),
                lease_epoch=1,
                attempt_number=1,
                leased_by=worker_id,
                lease_expires_at=NOW + timedelta(minutes=10),
            )
        ][:limit]

    def reserve_budget(self, *args, **kwargs):
        self.events.append("reserve")
        self.reservations.append((args, kwargs))
        return BudgetReservation(
            reservation_id=str(uuid.UUID(int=5)),
            run_id=args[0],
            logical_refresh_id=args[1],
            requests_reserved=kwargs["requests"],
            bytes_reserved=kwargs["bytes_"],
            status="reserved",
        )

    def bind_reservation(self, lease, reservation_id):
        self.events.append("bind")

    def heartbeat(self, lease, *, lease_seconds):
        self.events.append(f"heartbeat:{lease.target_id}")
        self.heartbeats.append((lease, lease_seconds))
        return NOW + timedelta(seconds=lease_seconds)

    def reserve_domain_slot(self, *args, **kwargs):
        self.events.append("throttle")
        return ThrottleSlot(
            domain="fbref.com",
            slot_token=str(uuid.UUID(int=6)),
            lease_epoch=1,
            scheduled_at=NOW,
        )

    def open_clearance_session(self, **kwargs):
        self.events.append("session_open")
        return str(uuid.UUID(int=7))

    def get_frontier_target(self, target_id):
        return self.frontier.get(target_id)

    def record_frontier_provenance(self, edge):
        record = {
            "parent_target_id": edge.parent_target_id,
            "child_target_id": edge.child_target_id,
            "relation": edge.relation,
            "carried_competition_id": edge.carried_competition_id,
            "carried_season_id": edge.carried_season_id,
            "parent_content_hash": edge.parent_content_hash,
            "parser_version": edge.parser_version,
            "logical_refresh_id": edge.logical_refresh_id,
            "metadata": dict(edge.metadata),
        }
        if record not in self.provenance:
            self.provenance.append(record)
        return f"edge-{len(self.provenance)}"

    def list_frontier_provenance(
        self, *, parent_target_id=None, child_target_id=None, limit=100
    ):
        rows = [
            row for row in self.provenance
            if (parent_target_id is None
                or row["parent_target_id"] == parent_target_id)
            and (child_target_id is None
                 or row["child_target_id"] == child_target_id)
        ]
        return rows[:limit]

    def reconcile_frontier_scope(self, *, source="fbref"):
        assert source == "fbref"
        self.events.append("scope_reconcile")
        return {"quarantined": 0, "reactivated": 0}

    @contextmanager
    def guard_latest_content(
        self, target_id, content_hash, logical_refresh_id
    ):
        self.events.append(f"content_guard:{target_id}")
        frontier = self.frontier.get(target_id) or {}
        try:
            if not frontier or frontier.get("state", "fetched") == "leased":
                yield None
            else:
                yield (
                    frontier.get("last_content_hash") == content_hash
                    and frontier.get(
                        "last_logical_refresh_id", logical_refresh_id
                    )
                    == logical_refresh_id
                )
        finally:
            self.events.append(f"content_guard_exit:{target_id}")

    @contextmanager
    def guard_latest_contents(self, guards):
        self.batch_guards.append([str(target) for target, _h, _r in guards])
        with ExitStack() as stack:
            yield {
                str(target_id): stack.enter_context(
                    self.guard_latest_content(
                        target_id, content_hash, logical_refresh_id
                    )
                )
                for target_id, content_hash, logical_refresh_id in sorted(
                    guards, key=lambda guard: str(guard[0])
                )
            }

    def settle_budget(self, reservation_id, **kwargs):
        self.events.append("settle")
        self.settlements.append((reservation_id, kwargs))
        self.run["requests_used"] += kwargs["requests_used"]
        self.run["bytes_used"] += kwargs["bytes_used"]

    def record_session_metrics(self, session_id, **kwargs):
        self.events.append("metrics")
        self.session_metrics.append((session_id, kwargs))

    def complete_fetch(self, lease, **kwargs):
        assert self.raw_store is None or self.raw_store.has_fetch(
            lease.logical_refresh_id
        )
        self.events.append("complete")
        self.completed.append((lease, kwargs))

    def fail_fetch(self, lease, **kwargs):
        self.events.append("fail")
        self.failed.append((lease, kwargs))

    def retry_session_fetch(self, lease, **kwargs):
        self.events.append("session_retry")
        self.failed.append((lease, {**kwargs, "session_retry": True}))

    def requeue_unfetched_targets(self, leases):
        items = list(leases)
        self.events.extend(f"requeue:{lease.target_id}" for lease in items)
        return len(items)

    @contextmanager
    def guard_publication_lock(self, run_id, *, source="fbref"):
        assert source == "fbref"
        yield {"owner_run_id": run_id, "active": True}

    @contextmanager
    def replay_control_transaction(
        self, *, replay_run_id, source_run_id, mode, targets
    ):
        replay = FakeReplayControl(
            replay_run_id, source_run_id, mode, targets
        )
        self.replay_control_runs.append(replay)
        yield replay

    def close_clearance_session(self, session_id, **kwargs):
        self.events.append("session_close")

    def list_run_fetches(
        self,
        run_id,
        *,
        page_kinds,
        limit,
        only_unparsed=False,
        parser_version=None,
        typed_parser_version=None,
        stateful_parser_version=None,
        include_quarantined=True,
        owned_shells_only=False,
    ):
        rows = [
            item for item in self.fetches if item["page_kind"] in page_kinds
        ]
        if not include_quarantined:
            rows = [
                item for item in rows
                if self.frontier.get(
                    str(item["target_id"]), {}
                ).get("state") != "quarantined"
            ]
        if only_unparsed and typed_parser_version is not None:
            rows = [
                item for item in rows
                if self.observations.get((
                    str(item["logical_refresh_id"]),
                    str(parser_version),
                    str(typed_parser_version),
                    str(stateful_parser_version),
                ), {}).get("status") != "succeeded"
                and not (
                    self.observations.get((
                        str(item["logical_refresh_id"]), str(parser_version),
                        str(typed_parser_version), str(stateful_parser_version),
                    ), {}).get("error_class") == "IncompleteMatchPageError"
                    # Recovery mirrors the store: only an owned shell is skipped.
                    and (not owned_shells_only or self.frontier.get(
                        str(item["target_id"]), {}
                    ).get("state") in {"queued", "retry", "leased"})
                )
            ]
        return rows[:limit]

    def list_replay_fetches(
        self,
        run_id,
        *,
        parser_version,
        typed_parser_version=None,
        stateful_parser_version=None,
        page_kinds=None,
        limit,
    ):
        self.events.append(
            f"replay:{parser_version}:{typed_parser_version or 'none'}"
        )
        return self.list_run_fetches(
            run_id,
            page_kinds=page_kinds,
            limit=limit,
            only_unparsed=True,
            parser_version=parser_version,
            typed_parser_version=typed_parser_version,
            stateful_parser_version=stateful_parser_version,
        )

    def list_unprocessed_fetches(
        self,
        *,
        run_type,
        parser_version,
        typed_parser_version,
        stateful_parser_version,
        page_kinds,
        limit,
    ):
        self.recovery_run_types.append(run_type)
        rows = self.list_run_fetches(
            "all-runs",
            page_kinds=page_kinds,
            limit=limit,
            only_unparsed=True,
            owned_shells_only=True,
            parser_version=parser_version,
            typed_parser_version=typed_parser_version,
            stateful_parser_version=stateful_parser_version,
        )
        return [
            {
                "run_id": item.get("run_id", str(uuid.UUID(int=1))),
                "source_run_type": item.get(
                    "source_run_type", self.run["run_type"]
                ),
                **item,
            }
            for item in rows
            if item.get("source_run_type", self.run["run_type"]) == run_type
            if self.frontier.get(
                str(item["target_id"]), {}
            ).get("state") != "quarantined"
        ]

    def list_version_lagging_fetches(
        self,
        *,
        parser_version,
        typed_parser_version,
        stateful_parser_version,
        page_kinds,
        limit,
    ):
        self.reparse_limits.append(limit)
        rows = self.list_run_fetches(
            "all-runs",
            page_kinds=page_kinds,
            limit=limit,
            only_unparsed=True,
            include_quarantined=False,
            parser_version=parser_version,
            typed_parser_version=typed_parser_version,
            stateful_parser_version=stateful_parser_version,
        )
        return [
            {
                "run_id": item.get("run_id", str(uuid.UUID(int=1))),
                "source_run_type": item.get("source_run_type", "current"),
                **item,
            }
            for item in rows
        ]

    def quarantine_contract_rejected_target(
        self, target_id, *, content_hash, reason
    ):
        row = self.frontier.get(str(target_id))
        if row is None or row.get("state") in {"leased", "dead"}:
            return False
        if str(row.get("last_content_hash") or "") != str(content_hash):
            return False
        row.update(
            state="quarantined",
            next_fetch_at=None,
            retry_after=None,
            last_error_class="ParseContractQuarantined",
            last_error_message=str(reason),
        )
        self.events.append(f"contract_quarantine:{target_id}")
        return True

    def claim_observation_processing(self, **kwargs):
        self.observation_claim_calls.append(dict(kwargs))
        key = (
            str(kwargs["logical_refresh_id"]),
            str(kwargs["parser_version"]),
            str(kwargs["typed_parser_version"]),
            str(kwargs["stateful_parser_version"]),
        )
        row = self.observations.get(key)
        if row is not None and row["status"] in {"processing", "succeeded"}:
            return None
        token = str(uuid.uuid4())
        self.observations[key] = {
            "status": "processing",
            "target_id": str(kwargs["target_id"]),
            "content_hash": str(kwargs["content_hash"]),
            "claim_token": token,
        }
        return ObservationLease(
            logical_refresh_id=key[0],
            target_id=str(kwargs["target_id"]),
            content_hash=str(kwargs["content_hash"]),
            parser_version=key[1],
            typed_parser_version=key[2],
            stateful_parser_version=key[3],
            claim_token=token,
            lease_expires_at=NOW + timedelta(
                seconds=int(kwargs["lease_seconds"])
            ),
        )

    def complete_observation_processing(self, lease, **kwargs):
        key = (
            lease.logical_refresh_id,
            lease.parser_version,
            lease.typed_parser_version,
            lease.stateful_parser_version,
        )
        self.observations[key].update(status="succeeded", **kwargs)
        self.events.append(f"observation_complete:{lease.target_id}")

    def fail_observation_processing(self, lease, **kwargs):
        key = (
            lease.logical_refresh_id,
            lease.parser_version,
            lease.typed_parser_version,
            lease.stateful_parser_version,
        )
        self.observations[key].update(status="failed", **kwargs)
        self.events.append(f"observation_fail:{lease.target_id}")

    def list_backfill_seasons(self, *, limit):
        rows = []
        for entry in self.seasons:
            if entry.is_current:
                continue
            target = season_page_target(
                entry.competition_id,
                entry.season_id,
                entry.canonical_url,
            )
            frontier = self.frontier.get(target.target_id, {})
            completed = (
                frontier.get("refresh_policy") == "historical_once"
                and frontier.get("state") == "fetched"
                and frontier.get("next_fetch_at") is None
            )
            if completed:
                continue
            rows.append(
                {
                    "competition_id": entry.competition_id,
                    "season_id": entry.season_id,
                    "canonical_url": entry.canonical_url,
                    "is_current": entry.is_current,
                }
            )
        return rows[:limit]

    def record_dataset_manifest(self, **kwargs):
        self.manifests.append(kwargs)
        self.events.append(f"manifest:{kwargs['target_id']}:{kwargs['dataset']}")

    def create_registry_snapshot(self, **kwargs):
        self.events.append("snapshot")
        self.snapshots.append(dict(kwargs))
        return str(kwargs.get("snapshot_id") or uuid.uuid4())

    def reconcile_competitions(self, snapshot_id, entries):
        for entry in entries:
            self.registry[entry.competition_id] = {
                "competition_id": entry.competition_id,
                "canonical_url": entry.canonical_url,
                "name": entry.name,
                "gender": entry.gender,
                "classification": entry.classification,
                "crawl_state": entry.crawl_state,
                "metadata": dict(entry.metadata),
                "last_snapshot_id": snapshot_id,
            }
        return {}

    def eligible_competitions(self):
        self.eligible_competition_calls += 1
        for row in self.registry.values():
            metadata = row.setdefault("metadata", {})
            if "current_season_index" in metadata:
                continue
            label = metadata.get("last_season")
            href = metadata.get("last_season_url")
            if bool(label) != bool(href):
                continue
            evidence = _fake_current_season_index(
                str(row["competition_id"]),
                label,
                href,
            )
            metadata["advertised_current_season_id"] = evidence[
                "advertised"
            ]["season_id"]
            metadata["current_season_index"] = evidence
            row["last_snapshot_id"] = evidence["snapshot_id"]
        return [
            row for row in self.registry.values()
            if row["gender"] == "male"
            and row.get("crawl_state", "active") == "active"
        ]

    def reconcile_seasons(self, snapshot_id, competition_id, entries):
        self.seasons.extend(entries)
        return {}

    def upsert_season_alias(self, alias, *, snapshot_id=None):
        key = (alias.source, alias.competition_id, alias.alias)
        previous = self.season_aliases.get(key)
        # A display label follows its season rollover; only an identity token
        # refuses to be remapped.  Mirrors ControlStore.upsert_season_alias.
        if (
            previous is not None
            and previous[0].season_id != alias.season_id
            and previous[0].alias_kind != "label"
        ):
            raise StateConflict(
                f"Season alias {alias.competition_id}/{alias.alias} "
                "is already mapped to a different season"
            )
        self.season_aliases[key] = (alias, snapshot_id)
        self.season_alias_calls.append((alias, snapshot_id))

    def upsert_frontier_target(self, target):
        self.events.append(f"frontier_upsert:{target.target_id}")
        previous = self.frontier.get(target.target_id, {})
        one_shot = {"historical_once", "current_completed_once"}
        previous_policy = previous.get("refresh_policy")
        incoming_policy = target.refresh_policy
        keep_recurring = (
            previous_policy is not None
            and previous_policy not in one_shot
            and incoming_policy == "historical_once"
            and target.page_kind in {"player", "squad"}
        )
        upgrade_to_recurring = (
            previous_policy in one_shot
            and incoming_policy not in one_shot
            and previous.get("next_fetch_at") is None
        )
        lifecycle_transition = (
            previous_policy is not None
            and previous_policy not in one_shot
            and (
                target.page_kind == "match"
                and incoming_policy == "current_completed_once"
                or target.page_kind == "season"
                and incoming_policy == "historical_once"
            )
        )
        self.frontier[target.target_id] = {
            "target_id": target.target_id,
            "page_kind": target.page_kind,
            "canonical_url": target.canonical_url,
            "source_ids": dict(target.source_ids),
            "refresh_policy": (
                previous_policy if keep_recurring else incoming_policy
            ),
            "state": previous.get("state", "queued"),
            "next_fetch_at": (
                target.next_fetch_at
                if target.next_fetch_at is not None
                else NOW if upgrade_to_recurring or lifecycle_transition
                else previous.get("next_fetch_at")
            ),
        }

    def upsert_frontier_discovery_batch(self, *, targets, provenance):
        targets = list(targets)
        provenance = list(provenance)
        self.frontier_batches.append((targets, provenance))
        self.events.append("frontier_batch:start")
        for target in targets:
            self.upsert_frontier_target(target)
        for edge in provenance:
            self.record_frontier_provenance(edge)
        self.events.append("frontier_batch:end")
        return {
            "target_count": len(targets),
            "provenance_count": len(provenance),
        }

    def create_run_cohort(self, run_id, cohort):
        self.events.append(f"explicit_cohort:{len(cohort)}")
        return len(cohort)

    def create_explicit_run_cohort(self, run_id, target_ids):
        cohort = [
            CohortTarget(
                target_id=str(target_id),
                logical_refresh_id=str(
                    uuid.uuid5(
                        uuid.NAMESPACE_URL,
                        f"fbref:{run_id}:{target_id}",
                    )
                ),
                ordinal=ordinal,
            )
            for ordinal, target_id in enumerate(target_ids)
        ]
        self.events.append(f"acceptance_cohort:{len(cohort)}")
        return cohort

    def record_acceptance_cohort(self, run_id, evidence):
        self.run.setdefault("metadata", {})["acceptance_cohort"] = dict(evidence)
        self.events.append("acceptance_cohort_anchored")
        return {**dict(evidence), "idempotent": False}

    def record_bronze_acceptance(self, run_id, evidence, *, replay=False):
        key = "bronze_acceptance_replay" if replay else "bronze_acceptance"
        self.run.setdefault("metadata", {})[key] = dict(evidence)
        self.events.append(f"{key}_anchored")
        return {**dict(evidence), "idempotent": False}

    def get_acceptance_run_evidence(self, run_id):
        return getattr(self, "acceptance_evidence", None)

    def get_run_target_counts(self, run_id):
        return dict(self.get_run_summary(run_id)["target_counts"])

    def get_run_summary(self, run_id, **_versions):
        return {
            **self.run,
            "budget_exceeded": False,
            "target_counts": {"succeeded": 1},
            "dataset_validation_counts": {"succeeded": 1},
            "sentinel_coverage": _complete_sentinel_coverage(),
            "unknown_gender_registry_count": 0,
            "frontier_gender_total": 1,
            "frontier_gender_classified": 1,
            "unvalidated_target_count": 0,
            "unprocessed_raw_count": 0,
            "lane_unprocessed_raw_count": 0,
            "lane_unprocessed_raw_sla_overdue_count": 0,
            "global_unprocessed_raw_count": 0,
            "global_unprocessed_raw_sla_overdue_count": 0,
            "crawlable_frontier_scope_counts": {"eligible_male": 1},
            "current_scope_freshness": {
                "total_targets": 1,
                "fresh_targets": 1,
                "stale_targets": 0,
                "all_within_sla": True,
            },
        }

    def finish_run(self, run_id, *, succeeded):
        self.events.append(f"finish:{succeeded}")


class BudgetAwareFakeControl(FakeControl):
    """Small in-memory copy of the control store's atomic budget ceiling."""

    def __init__(self, raw_store=None):
        super().__init__(raw_store)
        self._open_budget_reservations = {}

    def reserve_budget(self, *args, **kwargs):
        requests = int(kwargs["requests"])
        bytes_ = int(kwargs["bytes_"])
        if (
            self.run["requests_used"]
            + self.run["requests_reserved"]
            + requests
            > self.run["request_limit"]
            or self.run["bytes_used"]
            + self.run["bytes_reserved"]
            + bytes_
            > self.run["byte_limit"]
        ):
            raise BudgetExceeded("fake run budget exhausted")
        reservation_id = str(
            uuid.UUID(int=500 + len(self.reservations))
        )
        self.events.append("reserve")
        self.reservations.append((args, kwargs))
        self.run["requests_reserved"] += requests
        self.run["bytes_reserved"] += bytes_
        self._open_budget_reservations[reservation_id] = (requests, bytes_)
        return BudgetReservation(
            reservation_id=reservation_id,
            run_id=args[0],
            logical_refresh_id=args[1],
            requests_reserved=requests,
            bytes_reserved=bytes_,
            status="reserved",
        )

    def settle_budget(self, reservation_id, **kwargs):
        requests, bytes_ = self._open_budget_reservations.pop(reservation_id)
        self.run["requests_reserved"] -= requests
        self.run["bytes_reserved"] -= bytes_
        super().settle_budget(reservation_id, **kwargs)


class PersistentFakeControl(BudgetAwareFakeControl):
    def __init__(self, raw_store=None):
        super().__init__(raw_store)
        self.run["metadata"] = {"persistent_http_session": True}
        self.page_evidence = []
        self.tail_evidence = []
        self._tail_reserved = 0
        self.force_page_budget_exceeded = False
        self.force_tail_over_reservation = False

    def reserve_clearance_session_tail(
        self,
        run_id,
        session_id,
        *,
        bytes_reserved,
        baseline_provider_bytes,
    ):
        self.events.append("tail_reserve")
        self._tail_reserved = int(bytes_reserved)
        self.run["bytes_reserved"] += self._tail_reserved
        return {
            "run_id": run_id,
            "session_id": session_id,
            "bytes_reserved": bytes_reserved,
            "baseline_provider_bytes": baseline_provider_bytes,
        }

    def settle_clearance_session_page(
        self, session_id, reservation_id, **kwargs
    ):
        self.events.append("page_settle")
        requests_reserved, bytes_reserved = (
            self._open_budget_reservations.pop(reservation_id)
        )
        self.run["requests_reserved"] -= requests_reserved
        self.run["bytes_reserved"] -= bytes_reserved
        self.run["requests_used"] += int(kwargs["requests_used"])
        self.run["bytes_used"] += int(kwargs["provider_billed_bytes"])
        self.page_evidence.append((session_id, reservation_id, dict(kwargs)))
        return {
            "budget_exceeded": self.force_page_budget_exceeded,
            "idempotent": False,
        }

    def settle_clearance_session_tail(self, session_id, receipt):
        self.events.append("tail_settle")
        self.run["bytes_reserved"] -= self._tail_reserved
        self.run["bytes_used"] += int(receipt.tail_provider_bytes)
        self._tail_reserved = 0
        self.tail_evidence.append((session_id, receipt))
        return {
            "terminal": (
                self.force_page_budget_exceeded
                or self.force_tail_over_reservation
            ),
            "budget_exceeded_by_tail": self.force_tail_over_reservation,
            "tail_over_reservation": self.force_tail_over_reservation,
            "idempotent": False,
        }

    def assert_persistent_metering_reconciled(self, run_id):
        assert self.run["requests_reserved"] == 0
        assert self.run["bytes_reserved"] == 0
        assert self.run["bytes_used"] == 130
        self.events.append("persistent_reconcile")
        return {"run_id": run_id, "reconciled": True}


class PersistentFakeFetcher:
    persistent_http_session = True

    def __init__(self, events):
        self.events = events
        self.session_id = None
        self.receipt = None

    def __enter__(self):
        self.events.append("fetcher_enter")
        return self

    def __exit__(self, *_args):
        self.events.append("fetcher_exit")

    def begin_metered_session(self, session_id):
        self.session_id = session_id
        self.receipt = None
        self.events.append("meter_begin")
        return 0

    def ensure_clearance(self):
        self.events.append("browser")
        return True

    def persistent_session_rollover_due(self, *, within_seconds=0):
        assert within_seconds >= 0
        return False

    def fetch(self, url, **_kwargs):
        self.events.append("http")
        return FetchResponse(
            url=url,
            status_code=200,
            body=b"<html><table></table></html>",
            headers={"content-type": "text/html"},
            latency_ms=5,
            http_wire_bytes=80,
            decoded_html_bytes=28,
            http_requests=1,
            http_status_history=(200,),
            browser_document_bytes=20,
            browser_asset_bytes=10,
            browser_requests=1,
            browser_bootstrap_attempts=1,
            provider_billed_bytes=120,
        )

    def finalize_metered_session(self):
        if self.receipt is None:
            self.events.append("provider_finalize")
            self.receipt = PersistentMeteredSessionReceipt(
                session_id=self.session_id,
                meter="proxy_filter_provider_path_v2",
                baseline_provider_bytes=0,
                page_provider_bytes=120,
                authoritative_provider_bytes=130,
                tail_provider_bytes=10,
            )
        return self.receipt


class FakeFetcher:
    def __init__(self, events, body, *, http_requests=1):
        self.events = events
        self.body = body
        self.http_requests = http_requests
        self.clearance_ready = False

    def __enter__(self):
        self.events.append("fetcher_enter")
        return self

    def __exit__(self, *args):
        self.events.append("fetcher_exit")

    def ensure_clearance(self):
        if self.clearance_ready:
            return False
        self.clearance_ready = True
        self.events.append("browser")
        return True

    def fetch(self, url, **kwargs):
        self.events.append("http")
        return FetchResponse(
            url=url,
            status_code=200,
            body=self.body,
            headers={"etag": '"v1"'},
            latency_ms=10,
            http_wire_bytes=len(self.body) + 120,
            decoded_html_bytes=len(self.body),
            http_requests=self.http_requests,
            http_status_history=(
                (500, 200)
                if self.http_requests == 2
                else (200,) * self.http_requests
            ),
            browser_document_bytes=500,
            browser_asset_bytes=100,
            browser_requests=1,
            browser_bootstrap_attempts=1,
        )


class FakeFailingFetcher:
    def __init__(self, events):
        self.events = events

    def __enter__(self):
        self.events.append("fetcher_enter")
        return self

    def __exit__(self, *args):
        self.events.append("fetcher_exit")

    def ensure_clearance(self):
        self.events.append("browser")
        return True

    def fetch(self, url, **kwargs):
        self.events.append("http")
        raise FetchError(
            "redacted status_history=500,500 body_sha256=abc",
            error_class="http_status",
            http_status=500,
            wire_bytes=303,
            browser_document_bytes=500,
            browser_asset_bytes=100,
            browser_requests=3,
            browser_bootstrap_attempts=2,
            browser_unobserved_bytes=400,
            target_requests=2,
            http_status_history=(500, 500),
            latency_ms=321,
        )


def _raw_store(tmp_path):
    return RawPageStore.from_uri(tmp_path.as_uri())


def _settings(run_type="current"):
    return PipelineSettings(
        run_type=run_type,
        request_limit=25,
        byte_limit=25 * 1024 * 1024,
        shard_size=4,
        request_reservation_bytes=4 * 1024 * 1024,
        domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
    )


def _persistent_settings():
    return replace(_settings(), persistent_http_session=True)


def test_persistent_fetch_commits_raw_before_page_tail_and_control_close(
    tmp_path, monkeypatch
):
    raw = _raw_store(tmp_path)
    control = PersistentFakeControl(raw)
    fetcher = PersistentFakeFetcher(control.events)
    original_commit = raw.commit_fetch

    def commit_with_event(*args, **kwargs):
        control.events.append("raw_commit")
        return original_commit(*args, **kwargs)

    monkeypatch.setattr(raw, "commit_fetch", commit_with_event)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_args: fetcher,
    )

    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="persistent-worker",
        page_kinds=["competition_index"],
        settings=_persistent_settings(),
    )

    assert result.fetched == 1
    evidence = control.page_evidence[0][2]
    assert evidence["provider_billed_bytes"] == 120
    assert evidence["compressed_raw_bytes"] > 0
    expected_order = (
        "raw_commit",
        "page_settle",
        "provider_finalize",
        "tail_settle",
        "session_close",
        "fetcher_exit",
        "persistent_reconcile",
    )
    positions = [control.events.index(item) for item in expected_order]
    assert positions == sorted(positions)


def test_persistent_raw_store_failure_settles_authoritative_page_once(
    tmp_path, monkeypatch
):
    raw = _raw_store(tmp_path)
    control = PersistentFakeControl(raw)
    fetcher = PersistentFakeFetcher(control.events)
    monkeypatch.setattr(
        raw,
        "commit_fetch",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            OSError("raw store unavailable")
        ),
    )
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_args: fetcher,
    )

    with pytest.raises(FetchWaveError, match="OSError"):
        pipeline.fetch_wave(
            str(uuid.UUID(int=1)),
            worker_id="persistent-worker",
            page_kinds=["competition_index"],
            settings=_persistent_settings(),
        )

    assert len(control.page_evidence) == 1
    evidence = control.page_evidence[0][2]
    assert evidence["provider_billed_bytes"] == 120
    assert evidence["compressed_raw_bytes"] == 0
    assert control.events.index("page_settle") < control.events.index("fail")
    assert control.events.index("fail") < control.events.index(
        "provider_finalize"
    )
    assert len(control.tail_evidence) == 1


def _persistent_budget_leases(run_id):
    return [
        TargetLease(
            attempt_id=str(uuid.UUID(int=610 + number)),
            run_id=run_id,
            target_id=f"fbref:competition:{number}",
            logical_refresh_id=str(uuid.UUID(int=620 + number)),
            canonical_url=(
                f"https://fbref.com/en/comps/{number}/history/x-Seasons"
            ),
            page_kind="competition",
            source_ids={"competition_id": str(number)},
            claim_token=str(uuid.UUID(int=630 + number)),
            lease_epoch=1,
            attempt_number=1,
            leased_by="persistent-budget",
            lease_expires_at=NOW + timedelta(minutes=10),
        )
        for number in (9, 12)
    ]


def test_persistent_canary_page_overrun_completes_success_and_requeues_rest(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = PersistentFakeControl(raw)
    control.force_page_budget_exceeded = True
    run_id = str(uuid.UUID(int=1))
    leases = _persistent_budget_leases(run_id)
    control.claim_targets = lambda *_args, **_kwargs: leases
    fetcher = PersistentFakeFetcher(control.events)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_args: fetcher,
        sleep=lambda _seconds: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="persistent-budget",
        page_kinds=["competition"],
        settings=_persistent_settings(),
    )

    assert result.fetched == 1
    assert result.budget_exhausted is True
    assert result.requeued_at_budget == 1
    assert result.failures == []
    assert [item[0].target_id for item in control.completed] == [
        leases[0].target_id
    ]
    assert f"requeue:{leases[1].target_id}" in control.events
    assert len(control.tail_evidence) == 1


def test_persistent_canary_fetch_error_overrun_requeues_current_and_rest(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = PersistentFakeControl(raw)
    control.force_page_budget_exceeded = True
    run_id = str(uuid.UUID(int=1))
    leases = _persistent_budget_leases(run_id)
    control.claim_targets = lambda *_args, **_kwargs: leases

    class ErrorFetcher(PersistentFakeFetcher):
        def fetch(self, url, **_kwargs):
            self.events.append("http_error")
            raise FetchError(
                "clearance rejected at the canary boundary",
                error_class="http_status",
                http_status=403,
                wire_bytes=80,
                browser_document_bytes=20,
                browser_asset_bytes=10,
                browser_requests=1,
                browser_bootstrap_attempts=1,
                provider_billed_bytes=120,
                target_requests=1,
                http_status_history=(403,),
            )

    fetcher = ErrorFetcher(control.events)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_args: fetcher,
        sleep=lambda _seconds: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="persistent-budget",
        page_kinds=["competition"],
        settings=_persistent_settings(),
    )

    assert result.budget_exhausted is True
    assert result.requeued_at_budget == 2
    assert result.failures == []
    assert control.failed[0][1]["requeue"] is True
    assert control.failed[0][1]["provider_billed_bytes"] == 120
    assert f"requeue:{leases[1].target_id}" in control.events
    assert len(control.tail_evidence) == 1


def test_persistent_production_page_overrun_is_loud_after_exact_close(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = PersistentFakeControl(raw)
    settings = replace(
        PipelineSettings(), persistent_http_session=True, shard_size=2
    )
    control.run.update(
        request_limit=settings.request_limit,
        byte_limit=settings.byte_limit,
    )
    control.force_page_budget_exceeded = True
    run_id = str(uuid.UUID(int=1))
    leases = _persistent_budget_leases(run_id)
    control.claim_targets = lambda *_args, **_kwargs: leases
    fetcher = PersistentFakeFetcher(control.events)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_args: fetcher,
        sleep=lambda _seconds: None,
        clock=lambda: NOW,
    )

    with pytest.raises(
        FetchWaveError, match="production_safety_circuit_exhausted"
    ):
        pipeline.fetch_wave(
            run_id,
            worker_id="persistent-budget",
            page_kinds=["competition"],
            settings=settings,
        )

    assert f"requeue:{leases[1].target_id}" in control.events
    assert control.events.index("tail_settle") < control.events.index(
        "session_close"
    )


def test_page_budget_latch_does_not_hide_true_tail_over_reservation():
    events = []

    class Fetcher:
        def finalize_metered_session(self):
            events.append("provider_finalized")
            return {"session_id": "session-1"}

    class Control:
        def settle_clearance_session_tail(self, _session_id, _receipt):
            events.append("tail_settled")
            return {
                "terminal": True,
                "budget_exceeded_by_tail": True,
                "tail_over_reservation": True,
            }

        def close_clearance_session(self, _session_id, *, status):
            events.append(("control_closed", status))

    live = _LiveFetchSession(fetcher=Fetcher(), persistent_enabled=True)
    live.attach_control_session("session-1")
    live.state = "active"
    live.tail_reserved = True
    live.page_budget_latched = True

    with pytest.raises(FetchWaveError, match="tail exceeded"):
        live.close(Control(), status="closed")

    assert events == [
        "provider_finalized",
        "tail_settled",
        ("control_closed", "failed"),
    ]


def test_settings_cannot_underreserve_bounded_status_retry_requests():
    with pytest.raises(ValueError, match="cover both HTTP attempts"):
        PipelineSettings(target_request_reservation=1)


def test_settings_enforce_the_published_fbref_page_rate():
    assert PipelineSettings().domain_interval_seconds == (
        DEFAULT_DOMAIN_INTERVAL_SECONDS
    )
    with pytest.raises(ValueError, match="source minimum"):
        PipelineSettings(
            domain_interval_seconds=MIN_DOMAIN_INTERVAL_SECONDS - 0.001
        )


def _commit_for_parse(store, target, html):
    refresh = str(uuid.uuid4())
    record = store.commit_fetch(
        target,
        html.encode(),
        logical_refresh_id=refresh,
        attempt_id=str(uuid.uuid4()),
        http_status=200,
    )
    return refresh, record


def _fake_current_season_index(
    competition_id: str,
    label: str | None,
    href: str | None,
    *,
    season_id: str | None = None,
) -> dict:
    return {
        "schema_version": "fbref-current-season-index-evidence-v1",
        "snapshot_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"index:{competition_id}")),
        "run_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"index-run:{competition_id}")),
        "content_hash": f"index-content-{competition_id}",
        "raw": {
            "attempt_id": str(
                uuid.uuid5(uuid.NAMESPACE_URL, f"index-attempt:{competition_id}")
            ),
            "content_hash": f"index-content-{competition_id}",
            "logical_refresh_id": str(
                uuid.uuid5(uuid.NAMESPACE_URL, f"index-refresh:{competition_id}")
            ),
            "manifest_key": f"manifests/fetches/index-{competition_id}.json",
            "target_id": "fbref:competition_index:all",
        },
        "advertised": {
            "label": label,
            "href": href,
            "season_id": label if season_id is None else season_id,
        },
    }


MATCH_FIXTURE = (
    Path(__file__).parents[2]
    / "fixtures"
    / "fbref"
    / "matches"
    / "0701e218.html.gz"
)


def _pipeline_with_saved_matches(tmp_path, match_ids=("0701e218", "a071faa8")):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    html = gzip.decompress(MATCH_FIXTURE.read_bytes()).decode("utf-8")
    records = []
    for position, match_id in enumerate(match_ids):
        target = PageTarget(
            source="fbref",
            page_kind="match",
            target_id=f"fbref:match:{match_id}",
            canonical_url=(
                f"https://fbref.com/en/matches/{match_id}/x-{position}"
            ),
            source_ids={
                "competition_id": "9",
                "season_id": "2025-2026",
                "match_id": match_id,
            },
        )
        refresh, record = _commit_for_parse(raw, target, html)
        records.append(record)
        control.frontier[target.target_id] = {
            "target_id": target.target_id,
            "page_kind": "match",
            "state": "fetched",
            "last_content_hash": record.content_hash,
            "last_logical_refresh_id": refresh,
        }
        control.fetches.append({
            "target_id": target.target_id,
            "page_kind": "match",
            "logical_refresh_id": refresh,
            "content_hash": record.content_hash,
        })
    generic = FakeWriter()
    typed = FakeTypedWriter(events=control.events)

    def forbidden_transport(*_args):
        raise AssertionError("parse batching must not construct a transport")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=generic,
        typed_adapter=FakeTypedAdapter(typed),
        fetcher_factory=forbidden_transport,
    )
    pipeline.batch_persist_enabled = True
    # These fixtures isolate cohort persistence/fencing; sampling is covered
    # by the parse-wave regression in test_fbref_history_controller.py.
    pipeline._process_prepared_observations = (
        lambda items, process_batch, **_kwargs: process_batch(items)
    )
    return pipeline, control, records, generic, typed


GENERIC_DURABLE_STAGES = (
    TABLE_CELLS_TABLE,
    TABLE_INVENTORY_TABLE,
    PAGE_MANIFEST_TABLE,
)
TYPED_DURABLE_STAGES = (
    *MATCH_DATASET_TABLES.values(),
    MATCH_AVAILABILITY_TABLE,
)


def _stable(value):
    if isinstance(value, dict):
        return tuple(
            (str(key), _stable(item))
            for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))
        )
    if isinstance(value, (list, tuple)):
        return tuple(_stable(item) for item in value)
    return value


def _digest(value):
    rendered = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    return hashlib.sha256(rendered).hexdigest()


class DurableGenericWriter:
    """Natural-keyed generic tables with one post-commit batch fault."""

    def __init__(self, *, fault_after_stage=None):
        self.fault_after_stage = fault_after_stage
        self.faulted = False
        self.fault_was_durable = False
        self.state = {stage: {} for stage in GENERIC_DURABLE_STAGES}
        self.batch_page_ids = []
        self.singleton_page_ids = []

    @staticmethod
    def _counts(page):
        return {
            "cells": len(page.cell_records()),
            "tables": len(page.tables),
            "manifest": 1,
        }

    def _commit(self, stage, item):
        page = item.page
        if stage == TABLE_CELLS_TABLE:
            for record in page.cell_records():
                key = (
                    record["table_instance_id"],
                    record["row_id"],
                    record["cell_id"],
                    record["parser_version"],
                )
                self.state[stage][key] = _digest(record)
            return
        if stage == TABLE_INVENTORY_TABLE:
            for record in page.inventory_records():
                key = (
                    record["table_instance_id"],
                    record["parser_version"],
                )
                self.state[stage][key] = _digest(record)
            return
        key = (page.target_id, page.content_hash, page.parser_version)
        self.state[stage][key] = _digest({
            "target_id": page.target_id,
            "canonical_url": item.canonical_url,
            "page_kind": page.page_kind,
            "content_hash": page.content_hash,
            "parser_version": page.parser_version,
            "table_count": len(page.tables),
            "cell_count": len(page.cell_records()),
            "errors": page.errors,
        })

    def persist_page(
        self,
        page,
        *,
        canonical_url,
        run_id,
        staging_identity,
    ):
        item = GenericPagePersistItem(
            page=page,
            canonical_url=canonical_url,
            run_id=run_id,
            staging_identity=staging_identity,
        )
        self.singleton_page_ids.append(id(page))
        for stage in GENERIC_DURABLE_STAGES:
            self._commit(stage, item)
        return self._counts(page)

    def persist_pages(self, items):
        materialized = tuple(items)
        self.batch_page_ids.extend(id(item.page) for item in materialized)
        for stage in GENERIC_DURABLE_STAGES:
            for item in materialized:
                self._commit(stage, item)
            if not self.faulted and stage == self.fault_after_stage:
                self.faulted = True
                self.fault_was_durable = bool(self.state[stage])
                raise RuntimeError(f"generic durable fault after {stage}")
        return [self._counts(item.page) for item in materialized]

    def snapshot(self):
        return _stable(self.state)


class DurableTypedWriter:
    """Match/availability tables with one post-commit batch fault."""

    def __init__(self, *, fault_after_stage=None, misalign=False):
        self.fault_after_stage = fault_after_stage
        self.misalign = misalign
        self.faulted = False
        self.fault_was_durable = False
        self.state = {stage: {} for stage in TYPED_DURABLE_STAGES}
        self.batch_parsed_ids = []
        self.singleton_parsed_ids = []
        self.batch_sizes = []

    @staticmethod
    def _dataset_value(result):
        status = str(getattr(result.status, "value", result.status))
        frame = result.frame
        return (
            status,
            result.row_count,
            result.reason,
            result.error_type,
            None
            if frame is None
            else hashlib.sha256(
                frame.to_json(
                    orient="split", date_format="iso", default_handler=str
                ).encode("utf-8")
            ).hexdigest(),
        )

    @staticmethod
    def _counts(item):
        return {
            dataset: result.row_count
            for dataset, result in item.parsed.datasets.items()
        }

    def _commit(self, stage, item):
        if stage == MATCH_AVAILABILITY_TABLE:
            for dataset, result in item.parsed.datasets.items():
                self.state[stage][(item.match_id, dataset)] = (
                    str(getattr(result.status, "value", result.status)),
                    result.row_count,
                    result.reason,
                    result.error_type,
                )
            return
        dataset = next(
            name for name, table in MATCH_DATASET_TABLES.items()
            if table == stage
        )
        self.state[stage][item.match_id] = self._dataset_value(
            item.parsed.datasets[dataset]
        )

    def persist_match(
        self,
        parsed,
        *,
        match_id,
        context,
        run_id,
        target_identity,
    ):
        item = TypedMatchPersistItem(
            parsed=parsed,
            match_id=match_id,
            context=context,
            run_id=run_id,
            target_identity=target_identity,
        )
        self.singleton_parsed_ids.append(id(parsed))
        for stage in TYPED_DURABLE_STAGES:
            self._commit(stage, item)
        return self._counts(item)

    def persist_matches(self, items):
        materialized = tuple(items)
        self.batch_sizes.append(len(materialized))
        self.batch_parsed_ids.extend(id(item.parsed) for item in materialized)
        for stage in TYPED_DURABLE_STAGES:
            for item in materialized:
                self._commit(stage, item)
            if not self.faulted and stage == self.fault_after_stage:
                self.faulted = True
                self.fault_was_durable = bool(self.state[stage])
                raise RuntimeError(f"typed durable fault after {stage}")
        counts = [self._counts(item) for item in materialized]
        return counts[:-1] if self.misalign else counts

    def snapshot(self):
        return _stable(self.state)


def _normalized_control_state(control):
    manifests = {}
    for item in control.manifests:
        key = (
            item["target_id"],
            item["content_hash"],
            item["parser_version"],
            item["dataset"],
        )
        manifests[key] = _stable({
            name: item.get(name)
            for name in (
                "availability",
                "parse_status",
                "persistence_status",
                "validation_status",
                "row_count",
                "error_class",
                "error_message",
            )
        })
    observations = {
        row["target_id"]: _stable({
            name: row.get(name)
            for name in ("status", "typed_status", "stateful_status")
        })
        for row in control.observations.values()
    }
    frontier = {
        target_id: _stable({
            name: row.get(name)
            for name in (
                "page_kind",
                "source_ids",
                "refresh_policy",
                "state",
                "next_fetch_at",
            )
        })
        for target_id, row in control.frontier.items()
    }
    provenance = sorted(
        _stable({
            name: item.get(name)
            for name in (
                "parent_target_id",
                "child_target_id",
                "relation",
                "carried_competition_id",
                "carried_season_id",
                "parent_content_hash",
                "parser_version",
                "metadata",
            )
        })
        for item in control.provenance
    )
    return _stable({
        "manifests": manifests,
        "observations": observations,
        "frontier": frontier,
        "provenance": provenance,
    })


@dataclass(frozen=True)
class DurableReplayCase:
    snapshot: object
    raw_loads: int
    observation_claims: int
    network_calls: int
    same_generic_objects: bool
    same_typed_objects: bool
    fault_was_durable: bool
    guard_entries: int


class DurableReplayPipeline(FBrefPipeline):
    """Keep the fault matrix focused on persistence, not match parsing."""

    @staticmethod
    def _parse_typed_match(_html, record):
        context = TypedSourceContext("9", "2025-2026")
        parsed = MatchParseResult(
            parser_version=TYPED_BRONZE_PARSER_VERSION,
            parsed_at="2026-08-08T00:00:00+00:00",
            status=DatasetStatus.AVAILABLE,
            datasets={
                name: DatasetParseResult(name, DatasetStatus.EMPTY)
                for name in MATCH_DATASET_TABLES
            },
        )
        return parsed, str(record.source_ids["match_id"]), context

    def _persist_typed(self, run_id, html, record):
        parsed, match_id, context = self._parse_typed_match(html, record)
        self._persist_preparsed_typed_match(
            run_id,
            record,
            parsed,
            match_id=match_id,
            context=context,
        )


def _pipeline_with_small_durable_matches(
    path, match_ids=("d000000a", "d000000b")
):
    raw = _raw_store(path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    records = []
    html = """
    <html><body><table id="match_summary">
      <thead><tr><th data-stat="label">Label</th></tr></thead>
      <tbody><tr><td data-stat="label">durable</td></tr></tbody>
    </table></body></html>
    """
    for position, match_id in enumerate(match_ids):
        target = PageTarget(
            source="fbref",
            page_kind="match",
            target_id=f"fbref:match:{match_id}",
            canonical_url=(
                f"https://fbref.com/en/matches/{match_id}/x-{position}"
            ),
            source_ids={
                "competition_id": "9",
                "season_id": "2025-2026",
                "match_id": match_id,
            },
        )
        refresh, record = _commit_for_parse(raw, target, html)
        records.append(record)
        control.frontier[target.target_id] = {
            "target_id": target.target_id,
            "page_kind": "match",
            "state": "fetched",
            "last_content_hash": record.content_hash,
            "last_logical_refresh_id": refresh,
        }
        control.fetches.append({
            "target_id": target.target_id,
            "page_kind": "match",
            "logical_refresh_id": refresh,
            "content_hash": record.content_hash,
        })
    pipeline = DurableReplayPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
        fetcher_factory=lambda *_args: (_ for _ in ()).throw(
            AssertionError("durable replay cannot fetch")
        ),
    )

    pipeline.batch_persist_enabled = True
    pipeline._process_prepared_observations = (
        lambda items, process_batch, **_kwargs: process_batch(items)
    )
    return pipeline, control, records


def _durable_replay_case(
    path,
    *,
    batch,
    generic_fault_stage=None,
    typed_fault_stage=None,
    typed_misalign=False,
):
    pipeline, control, _records = _pipeline_with_small_durable_matches(path)
    generic = DurableGenericWriter(fault_after_stage=generic_fault_stage)
    typed = DurableTypedWriter(
        fault_after_stage=typed_fault_stage,
        misalign=typed_misalign,
    )
    pipeline.generic_writer = generic
    pipeline.typed_adapter = FakeTypedAdapter(typed)
    pipeline.batch_persist_enabled = batch
    raw_loads = 0
    original_load = pipeline.raw_store.load_fetch_html

    def counted_load(logical_refresh_id):
        nonlocal raw_loads
        raw_loads += 1
        return original_load(logical_refresh_id)

    pipeline.raw_store.load_fetch_html = counted_load
    network_calls = 0

    def forbidden_transport(*_args):
        nonlocal network_calls
        network_calls += 1
        raise AssertionError("durable replay must not construct a transport")

    pipeline.fetcher_factory = forbidden_transport
    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )
    assert result.parsed == 2
    faulted_writer = generic if generic_fault_stage else typed
    case = DurableReplayCase(
        snapshot=_stable({
            "generic": generic.snapshot(),
            "typed": typed.snapshot(),
            "control": _normalized_control_state(control),
        }),
        raw_loads=raw_loads,
        observation_claims=len(control.observation_claim_calls),
        network_calls=network_calls,
        same_generic_objects=(
            generic_fault_stage is None
            or set(generic.batch_page_ids) == set(generic.singleton_page_ids)
        ),
        same_typed_objects=(
            typed_fault_stage is None and not typed_misalign
            or set(typed.batch_parsed_ids) == set(typed.singleton_parsed_ids)
        ),
        fault_was_durable=(
            False if not batch else faulted_writer.fault_was_durable
        ),
        guard_entries=sum(
            event.startswith("content_guard:") for event in control.events
        ),
    )
    # BeautifulSoup and parser objects contain cycles. The fault matrix runs
    # many complete saved-HTML replays in one pytest process, so collect those
    # bounded per-case graphs instead of retaining them until cyclic GC fires.
    del pipeline, control, generic, typed
    gc.collect()
    return case


@pytest.fixture(scope="module")
def durable_sequential_baseline(tmp_path_factory):
    return _durable_replay_case(
        tmp_path_factory.mktemp("fbref-durable-baseline"), batch=False
    )


def test_batch_persist_configuration_is_bounded_and_default_off(monkeypatch):
    pipeline = FBrefPipeline(
        FakeControl(), object(), generic_writer=FakeWriter()
    )
    assert pipeline.batch_persist_enabled is False
    assert pipeline.batch_persist_matches == 8
    assert pipeline.batch_persist_max_cells == 150000
    monkeypatch.delenv("FBREF_BATCH_PERSIST_MATCHES", raising=False)
    assert _bounded_int(
        "FBREF_BATCH_PERSIST_MATCHES", default=8, lower=2, upper=25
    ) == 8
    monkeypatch.setenv("FBREF_BATCH_PERSIST_MATCHES", "2")
    assert _bounded_int(
        "FBREF_BATCH_PERSIST_MATCHES", default=8, lower=2, upper=25
    ) == 2
    monkeypatch.setenv("FBREF_BATCH_PERSIST_MATCHES", "26")
    with pytest.raises(ValueError, match="between 2 and 25"):
        _bounded_int(
            "FBREF_BATCH_PERSIST_MATCHES", default=8, lower=2, upper=25
        )


def test_match_parse_wave_batches_writers_and_completes_each_lease(tmp_path):
    pipeline, control, records, generic, typed = (
        _pipeline_with_saved_matches(tmp_path)
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["match"],
        settings=_settings(),
    )

    assert generic.batch_sizes == [2]
    assert typed.batch_sizes == [2]
    assert result.claimed == result.parsed == result.typed_promoted == 2
    assert all(row["status"] == "succeeded" for row in control.observations.values())
    for record in records:
        availability = control.events.index("typed_batch:availability")
        typed_complete = control.events.index(
            f"manifest:{record.target_id}:typed:__complete__"
        )
        page_complete = control.events.index(
            f"manifest:{record.target_id}:__page__"
        )
        observation_complete = control.events.index(
            f"observation_complete:{record.target_id}"
        )
        assert availability < typed_complete < page_complete < observation_complete
        completion, = [
            m for m in control.manifests
            if m["target_id"] == record.target_id and m["dataset"] == "typed:__complete__"
        ]
        assert (completion["content_hash"], completion["error_message"]) == (
            record.content_hash, "scored_match_requires_rows",
        )


@pytest.mark.parametrize("writer_name", ["generic", "typed"])
def test_match_batch_failure_reuses_claims_and_raw_without_network(
    tmp_path, writer_name
):
    pipeline, control, _records, generic, typed = (
        _pipeline_with_saved_matches(tmp_path)
    )
    writer = generic if writer_name == "generic" else typed
    writer.batch_error = RuntimeError("commit reset")
    load_calls = 0
    original_load = pipeline.raw_store.load_fetch_html

    def counted_load(logical_refresh_id):
        nonlocal load_calls
        load_calls += 1
        return original_load(logical_refresh_id)

    pipeline.raw_store.load_fetch_html = counted_load

    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )

    assert result.claimed == result.parsed == 2
    assert load_calls == 2
    assert len(control.observation_claim_calls) == 2
    assert len(control.observations) == 2
    assert all(row["status"] == "succeeded" for row in control.observations.values())
    if writer_name == "generic":
        assert len(generic.pages) == 2
    else:
        assert len(generic.pages) == 2
        assert [call[0] for call in typed.calls] == ["match", "match"]
        guards = [
            event for event in control.events
            if event.startswith("content_guard:")
        ]
        assert len(guards) == 2
        for call in typed.calls:
            target_identity = call[2]["target_identity"]
            record = next(
                record for record in _records
                if record.logical_refresh_id == target_identity
            )
            write = control.events.index(
                f"typed_write:match:{call[2]['match_id']}"
            )
            guard_exit = control.events.index(
                f"content_guard_exit:{record.target_id}"
            )
            assert write < guard_exit


def test_duplicate_match_identity_uses_claimed_sequential_fallback(tmp_path):
    pipeline, control, records, generic, typed = _pipeline_with_saved_matches(
        tmp_path
    )
    original_load = pipeline.raw_store.load_fetch_html

    def duplicate_match_id(logical_refresh_id):
        html, record = original_load(logical_refresh_id)
        if record.logical_refresh_id == records[1].logical_refresh_id:
            record = replace(
                record,
                source_ids={**record.source_ids, "match_id": "0701e218"},
            )
        return html, record

    pipeline.raw_store.load_fetch_html = duplicate_match_id
    # The fake control can represent duplicate source rows even though the raw
    # store target is the same. Each observation remains independently leased.
    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )

    assert result.claimed == result.parsed == 2
    assert generic.batch_sizes == []
    assert typed.batch_sizes == []
    assert len(generic.pages) == len(typed.calls) == 2
    assert all(row["status"] == "succeeded" for row in control.observations.values())


def test_duplicate_target_identity_uses_claimed_sequential_fallback(tmp_path):
    pipeline, control, records, generic, typed = _pipeline_with_saved_matches(
        tmp_path
    )
    original_load = pipeline.raw_store.load_fetch_html
    duplicate_target = records[0].target_id
    control.fetches[1]["target_id"] = duplicate_target

    def load_with_duplicate_target(logical_refresh_id):
        html, record = original_load(logical_refresh_id)
        if record.logical_refresh_id == records[1].logical_refresh_id:
            record = replace(record, target_id=duplicate_target)
        return html, record

    pipeline.raw_store.load_fetch_html = load_with_duplicate_target

    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )

    assert result.claimed == result.parsed == 2
    assert generic.batch_sizes == typed.batch_sizes == []
    assert len(generic.pages) == 2
    assert len(control.observation_claim_calls) == 2


def test_match_batch_size_and_cell_limits_are_inclusive(tmp_path):
    pipeline, _control, _records, generic, typed = (
        _pipeline_with_saved_matches(tmp_path)
    )
    pipeline.batch_persist_matches = 2
    pipeline.batch_persist_max_cells = 1000
    pipeline._match_item_cells = lambda _item: 500

    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )

    assert result.parsed == 2
    assert generic.batch_sizes == typed.batch_sizes == [2]

    overflow, _control, _records, generic, typed = _pipeline_with_saved_matches(
        tmp_path / "overflow"
    )
    overflow.batch_persist_max_cells = 1000
    overflow._match_item_cells = lambda _item: 600
    result = overflow.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )
    assert result.parsed == 2
    assert generic.batch_sizes == typed.batch_sizes == [1, 1]


def test_match_batches_flush_around_non_match_items(tmp_path):
    pipeline, control, records, generic, typed = _pipeline_with_saved_matches(
        tmp_path
    )
    player = PageTarget(
        source="fbref",
        page_kind="player",
        target_id="fbref:player:1234abcd",
        canonical_url="https://fbref.com/en/players/1234abcd/x",
        source_ids={"player_id": "1234abcd"},
    )
    refresh, player_record = _commit_for_parse(
        pipeline.raw_store,
        player,
        "<html><head><link rel='canonical' "
        "href='https://fbref.com/en/players/1234abcd/x'>"
        "<meta property='og:type' content='Athlete'></head>"
        "<body><div id='meta'><h1>X</h1></div></body></html>",
    )
    control.frontier[player.target_id] = {
        "state": "fetched",
        "last_content_hash": player_record.content_hash,
        "last_logical_refresh_id": refresh,
    }
    player_fetch = {
        "target_id": player.target_id,
        "page_kind": "player",
        "logical_refresh_id": refresh,
        "content_hash": player_record.content_hash,
    }
    control.fetches = [control.fetches[0], player_fetch, control.fetches[1]]

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["match", "player"],
        settings=_settings(),
    )

    assert result.parsed == 3
    assert generic.batch_sizes == typed.batch_sizes == [1, 1]
    assert [page.target_id for page, _ in generic.pages] == [
        records[0].target_id,
        player.target_id,
        records[1].target_id,
    ]


def test_batch_guards_enter_sorted_and_exit_reverse_sorted(tmp_path):
    pipeline, control, _records, _generic, _typed = (
        _pipeline_with_saved_matches(tmp_path)
    )
    control.fetches.reverse()

    pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )

    entries = [
        event.removeprefix("content_guard:")
        for event in control.events
        if event.startswith("content_guard:")
    ]
    exits = [
        event.removeprefix("content_guard_exit:")
        for event in control.events
        if event.startswith("content_guard_exit:")
    ]
    assert entries == sorted(entries)
    assert exits == list(reversed(entries))


def test_batch_latest_same_hash_new_refresh_is_stale_at_final_lock(tmp_path):
    pipeline, control, records, generic, typed = _pipeline_with_saved_matches(
        tmp_path
    )
    original_batch = generic.persist_pages

    def race_after_preparation(items):
        result = original_batch(items)
        first = records[0]
        # A -> B -> A: same final content hash, different observation identity.
        control.frontier[first.target_id].update(
            last_content_hash="b" * 64,
            last_logical_refresh_id=str(uuid.uuid4()),
        )
        control.frontier[first.target_id]["last_content_hash"] = (
            first.content_hash
        )
        return result

    generic.persist_pages = race_after_preparation

    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )

    assert result.parsed == 2
    assert result.typed_promoted == 1
    assert result.stale_typed_observations_skipped == 1
    assert typed.batch_sizes == [1]
    stale = next(
        item for item in control.manifests
        if item["target_id"] == records[0].target_id
        and item["dataset"] == "typed:__stale_observation__"
    )
    assert stale["persistence_status"] == "skipped"
    assert not any(
        item["target_id"] == records[0].target_id
        and item["dataset"] == "typed:__complete__"
        for item in control.manifests
    )


def test_batch_none_verdict_fails_lease_after_unlock_without_markers(tmp_path):
    pipeline, control, records, _generic, typed = _pipeline_with_saved_matches(
        tmp_path
    )
    deferred = records[0]
    control.frontier[deferred.target_id]["state"] = "leased"

    with pytest.raises(ParseWaveError, match="TypedPromotionDeferred"):
        pipeline.parse_wave(
            str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
        )

    deferred_manifests = [
        item for item in control.manifests
        if item["target_id"] == deferred.target_id
    ]
    assert not any(
        item["dataset"] in {
            "typed:__stale_observation__",
            "typed:__complete__",
            "__page__",
        }
        for item in deferred_manifests
    )
    key = next(
        key for key, row in control.observations.items()
        if row["target_id"] == deferred.target_id
    )
    assert control.observations[key]["status"] == "failed"
    assert typed.batch_sizes == [1]
    fail = control.events.index(f"observation_fail:{deferred.target_id}")
    exits = [
        index for index, event in enumerate(control.events)
        if event.startswith("content_guard_exit:")
    ]
    assert max(exits) < fail


def test_batch_limit_flushes_at_max_items_and_oversized_singleton_falls_back(
    tmp_path,
):
    pipeline, _control, _records, generic, typed = _pipeline_with_saved_matches(
        tmp_path,
        match_ids=("0701e218", "a071faa8", "643d26fd"),
    )
    pipeline.batch_persist_matches = 2
    pipeline._match_item_cells = lambda _item: 500

    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )

    assert result.parsed == 3
    assert generic.batch_sizes == typed.batch_sizes == [2, 1]

    singleton, _control, _records, generic, typed = (
        _pipeline_with_saved_matches(
            tmp_path / "singleton", match_ids=("0701e218",)
        )
    )
    singleton.batch_persist_max_cells = 1000
    singleton._match_item_cells = lambda _item: 1001
    result = singleton.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )
    assert result.parsed == 1
    assert generic.batch_sizes == typed.batch_sizes == []
    assert len(generic.pages) == len(typed.calls) == 1


def test_match_page_parser_error_keeps_legacy_sequential_error_evidence(
    tmp_path,
):
    pipeline, control, records, _generic, typed = _pipeline_with_saved_matches(
        tmp_path, match_ids=("0701e218",)
    )
    pipeline.generic_writer = ContractWriter()
    original_parse = pipeline._parse_generic

    def page_with_error(html, record):
        return replace(
            original_parse(html, record), errors=("forced_parser_error",)
        )

    pipeline._parse_generic = page_with_error

    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )

    # The wave now retires the one page it cannot use and carries on (#1317);
    # the legacy error evidence it writes on the way out is unchanged.
    assert result.failures == []
    assert result.dead_lettered == 1

    page_evidence = [
        item for item in control.manifests
        if item["target_id"] == records[0].target_id
        and item["dataset"] == "__page__"
    ]
    assert len(page_evidence) == 1
    assert page_evidence[0]["parse_status"] == "failed"
    assert page_evidence[0]["persistence_status"] == "failed"
    assert typed.calls == []
    assert next(iter(control.observations.values()))["status"] == "failed"


@pytest.mark.parametrize(
    "fault_dataset",
    ["typed:match_events", "typed:__complete__", "__page__"],
)
def test_batch_per_item_manifest_fault_never_completes_early_and_continues(
    tmp_path, fault_dataset
):
    pipeline, control, records, _generic, _typed = (
        _pipeline_with_saved_matches(tmp_path)
    )
    first = records[0]
    original_record = control.record_dataset_manifest
    injected = False

    def fail_one_manifest(**kwargs):
        nonlocal injected
        if (
            not injected
            and kwargs["target_id"] == first.target_id
            and kwargs["dataset"] == fault_dataset
        ):
            injected = True
            raise RuntimeError(f"fault after {fault_dataset}")
        return original_record(**kwargs)

    control.record_dataset_manifest = fail_one_manifest

    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )
    assert result.failures == []
    assert result.dead_lettered == 1

    first_key = next(
        key for key, row in control.observations.items()
        if row["target_id"] == first.target_id
    )
    second_key = next(
        key for key, row in control.observations.items()
        if row["target_id"] == records[1].target_id
    )
    assert control.observations[first_key]["status"] == "failed"
    assert control.observations[second_key]["status"] == "succeeded"
    first_datasets = [
        item["dataset"] for item in control.manifests
        if item["target_id"] == first.target_id
    ]
    if fault_dataset != "__page__":
        assert "__page__" in first_datasets
        assert next(
            item for item in control.manifests
            if item["target_id"] == first.target_id
            and item["dataset"] == "__page__"
        )["validation_status"] == "failed"
    assert f"observation_complete:{first.target_id}" not in control.events
    failure = control.events.index(f"observation_fail:{first.target_id}")
    guard_exits = [
        index for index, event in enumerate(control.events)
        if event.startswith("content_guard_exit:")
    ]
    assert max(guard_exits) < failure


def test_batch_observation_completion_fault_fails_only_that_lease(tmp_path):
    pipeline, control, records, _generic, _typed = (
        _pipeline_with_saved_matches(tmp_path)
    )
    first = records[0]
    original_complete = control.complete_observation_processing

    def fail_before_complete(lease, **kwargs):
        if lease.target_id == first.target_id:
            raise RuntimeError("observation commit fault")
        return original_complete(lease, **kwargs)

    control.complete_observation_processing = fail_before_complete

    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )
    assert result.failures == []
    assert result.dead_lettered == 1

    statuses = {
        row["target_id"]: row["status"] for row in control.observations.values()
    }
    assert statuses[first.target_id] == "failed"
    assert statuses[records[1].target_id] == "succeeded"
    assert not any(row["status"] == "processing" for row in control.observations.values())
    failure = control.events.index(f"observation_fail:{first.target_id}")
    assert max(
        index for index, event in enumerate(control.events)
        if event.startswith("content_guard_exit:")
    ) < failure


def test_generic_batch_misaligned_counts_use_idempotent_sequential_repair(
    tmp_path,
):
    pipeline, control, _records, generic, typed = (
        _pipeline_with_saved_matches(tmp_path)
    )
    original_batch = generic.persist_pages

    def misaligned(items):
        counts = original_batch(items)
        return counts[:-1]

    generic.persist_pages = misaligned

    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )

    assert result.parsed == 2
    assert len(control.observation_claim_calls) == 2
    # First batch writes plus one idempotent singleton repair per item.
    assert len(generic.pages) == 4
    assert typed.batch_sizes == []
    assert [call[0] for call in typed.calls] == ["match", "match"]


def test_match_batch_takes_one_batch_guard_for_the_whole_cohort(tmp_path):
    pipeline, control, records, _generic, typed = (
        _pipeline_with_saved_matches(tmp_path)
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )

    assert result.parsed == len(records)
    assert control.batch_guards == [
        sorted(record.target_id for record in records)
    ]


def test_second_batch_guard_enter_fault_closes_first_then_fails_all_leases(
    tmp_path,
):
    pipeline, control, records, _generic, typed = (
        _pipeline_with_saved_matches(tmp_path)
    )
    ordered = sorted(record.target_id for record in records)

    @contextmanager
    def guard_with_second_enter_fault(
        target_id, content_hash, logical_refresh_id
    ):
        del content_hash, logical_refresh_id
        control.events.append(f"content_guard:{target_id}")
        if target_id == ordered[1]:
            raise RuntimeError("second guard enter fault")
        try:
            yield True
        except RuntimeError:
            control.events.append(f"content_guard_rollback:{target_id}")
            raise
        finally:
            control.events.append(f"content_guard_exit:{target_id}")

    control.guard_latest_content = guard_with_second_enter_fault

    # A fence failure is the control store breaking, not a property of these
    # pages, so it stays loud: dead-lettering them would shrink the crawl scope
    # because one database call failed.
    with pytest.raises(ParseWaveError, match="content guard did not hold"):
        pipeline.parse_wave(
            str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
        )

    first_exit = control.events.index(f"content_guard_exit:{ordered[0]}")
    rollback = control.events.index(
        f"content_guard_rollback:{ordered[0]}"
    )
    failures = [
        control.events.index(f"observation_fail:{target_id}")
        for target_id in ordered
    ]
    assert rollback < first_exit
    assert all(first_exit < failure for failure in failures)
    assert typed.calls == []
    assert typed.batch_sizes == []
    assert {
        row["status"] for row in control.observations.values()
    } == {"failed"}


@pytest.mark.parametrize(
    "fault_stage",
    [TABLE_CELLS_TABLE, TABLE_INVENTORY_TABLE, PAGE_MANIFEST_TABLE],
)
def test_generic_partial_commit_repair_matches_sequential_durable_state(
    tmp_path, durable_sequential_baseline, fault_stage
):
    repaired = _durable_replay_case(
        tmp_path / "repaired",
        batch=True,
        generic_fault_stage=fault_stage,
    )

    assert repaired.snapshot == durable_sequential_baseline.snapshot
    assert repaired.raw_loads == repaired.observation_claims == 2
    assert repaired.same_generic_objects is True
    assert repaired.fault_was_durable is True
    assert repaired.network_calls == 0


@pytest.mark.parametrize(
    "fault_stage",
    [*MATCH_DATASET_TABLES.values(), MATCH_AVAILABILITY_TABLE],
)
def test_typed_partial_commit_repair_matches_sequential_durable_state(
    tmp_path, durable_sequential_baseline, fault_stage
):
    repaired = _durable_replay_case(
        tmp_path / "repaired",
        batch=True,
        typed_fault_stage=fault_stage,
    )

    assert repaired.snapshot == durable_sequential_baseline.snapshot
    assert repaired.raw_loads == repaired.observation_claims == 2
    assert repaired.same_typed_objects is True
    assert repaired.fault_was_durable is True
    assert repaired.guard_entries == 2
    assert repaired.network_calls == 0


def test_typed_batch_count_misalignment_repairs_same_objects_under_guards(
    tmp_path, durable_sequential_baseline
):
    repaired = _durable_replay_case(
        tmp_path / "repaired", batch=True, typed_misalign=True
    )

    assert repaired.snapshot == durable_sequential_baseline.snapshot
    assert repaired.raw_loads == repaired.observation_claims == 2
    assert repaired.same_typed_objects is True
    assert repaired.guard_entries == 2
    assert repaired.network_calls == 0


def test_guard_exit_fault_after_completion_is_loud_and_replay_claims_nothing(
    tmp_path,
):
    pipeline, control, records = _pipeline_with_small_durable_matches(tmp_path)
    generic = DurableGenericWriter()
    typed = DurableTypedWriter()
    pipeline.generic_writer = generic
    pipeline.typed_adapter = FakeTypedAdapter(typed)
    ordered = sorted(record.target_id for record in records)
    faulted = False

    @contextmanager
    def guard_with_exit_fault(target_id, content_hash, logical_refresh_id):
        nonlocal faulted
        control.events.append(f"content_guard:{target_id}")
        frontier = control.frontier[target_id]
        verdict = (
            frontier["last_content_hash"] == content_hash
            and frontier["last_logical_refresh_id"] == logical_refresh_id
        )
        try:
            yield verdict
        finally:
            control.events.append(f"content_guard_exit:{target_id}")
            if target_id == ordered[1] and not faulted:
                faulted = True
                raise RuntimeError("guard exit commit fault")

    control.guard_latest_content = guard_with_exit_fault
    raw_loads = 0
    original_load = pipeline.raw_store.load_fetch_html

    def counted_load(logical_refresh_id):
        nonlocal raw_loads
        raw_loads += 1
        return original_load(logical_refresh_id)

    pipeline.raw_store.load_fetch_html = counted_load

    with pytest.raises(ParseWaveError, match="guard exit commit fault"):
        pipeline.parse_wave(
            str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
        )

    before_replay = _stable({
        "generic": generic.snapshot(),
        "typed": typed.snapshot(),
        "control": _normalized_control_state(control),
    })
    assert {
        row["status"] for row in control.observations.values()
    } == {"succeeded"}
    assert not any(
        event.startswith("observation_fail:") for event in control.events
    )
    assert raw_loads == len(control.observation_claim_calls) == 2

    replay = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
    )
    after_replay = _stable({
        "generic": generic.snapshot(),
        "typed": typed.snapshot(),
        "control": _normalized_control_state(control),
    })

    assert replay.cohort_size == replay.claimed == replay.parsed == 0
    assert raw_loads == len(control.observation_claim_calls) == 2
    assert after_replay == before_replay


@pytest.mark.parametrize("in_comment", [False, True])
@pytest.mark.parametrize("identical", [False, True])
@pytest.mark.parametrize("alternate_control", [False, True])
def test_repeated_table_ids_keep_distinct_immutable_manifests_on_replay(
    tmp_path, in_comment, identical, alternate_control
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    destination = FakeControl(raw) if alternate_control else control
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="squad",
        canonical_url="https://fbref.com/en/squads/7c76bc53/2009-2010/Squad-Stats",
        source_ids={"squad_id": "7c76bc53"},
    ))

    def table(size):
        rows = "".join(
            f'<tr><td data-stat="squad">Team {index}</td></tr>'
            for index in range(size)
        )
        return (
            '<table id="results2009-20103111_overall">'
            '<thead><tr><th data-stat="squad">Squad</th></tr></thead>'
            f'<tbody>{rows}</tbody></table>'
        )

    html = table(5) + table(5 if identical else 6)
    if in_comment:
        html = f"<!-- {html} -->"
    _, record = _commit_for_parse(raw, target, html)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    page = pipeline._parse_generic(html, record)
    manifests = {}

    def immutable_manifest(**values):
        key = tuple(values[name] for name in (
            "target_id", "content_hash", "parser_version", "dataset"
        ))
        previous = manifests.setdefault(key, values)
        if previous != values:
            raise StateConflict("A completed dataset manifest is immutable")

    destination.record_dataset_manifest = immutable_manifest
    # A failed attempt already committed the first table's manifest at this
    # parser version. Recovery must retain it and finish the rest offline.
    first = replace(page, tables=page.tables[:1])
    kwargs = {"control": destination} if alternate_control else {}
    pipeline._record_generic_table_results(record, first, **kwargs)
    previous = dict(manifests)
    pipeline._record_generic_table_results(record, page, **kwargs)
    pipeline._record_generic_table_results(record, page, **kwargs)

    assert len(manifests) == 2
    assert all(manifests[key] == value for key, value in previous.items())
    assert sorted(value["row_count"] for value in manifests.values()) == (
        [5, 5] if identical else [5, 6]
    )
    assert {value["availability"] for value in manifests.values()} == (
        {"unknown", "duplicate"} if identical else {"unknown"}
    )
    assert next(iter(previous))[-1] == page.tables[0].dataset
    assert {key[-1] for key in manifests} == {
        "table:results2009-20103111_overall", "table:results2009-20103111_overall:instance:2",
    }
    if alternate_control:
        assert control.manifests == []


def test_history_recovery_replays_real_atlas_raw_with_repeated_table_ids(tmp_path):
    fixture = (
        Path(__file__).resolve().parents[2]
        / "fixtures/fbref/squads/atlas-2009-2010-7a795569.html.gz"
    )
    html_bytes = gzip.decompress(fixture.read_bytes())
    assert hashlib.sha256(html_bytes).hexdigest() == (
        "7a79556910ea5f403efb7850d0754e60d18e270ddcb7109a5f2a32e0a6d21167"
    )
    html = html_bytes.decode("utf-8")
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = PageTarget(
        source="fbref",
        target_id="fbref:squad:7c76bc53:a667b6f50d092c9f077c",
        canonical_url=(
            "https://fbref.com/en/squads/7c76bc53/2009-2010/c31/Atlas-Stats-Liga-MX"
        ),
        page_kind="squad",
        source_ids={"squad_id": "7c76bc53"},
    )
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[target.target_id] = {
        "target_id": target.target_id,
        "state": "fetched",
        "refresh_policy": "historical_once",
        "last_content_hash": record.content_hash,
        "last_logical_refresh_id": refresh,
    }
    control.fetches = [{
        "run_id": str(uuid.uuid4()),
        "source_run_type": "backfill",
        "target_id": target.target_id,
        "page_kind": "squad",
        "logical_refresh_id": refresh,
        "content_hash": record.content_hash,
    }]
    manifests = {}

    def immutable_manifest(**values):
        key = tuple(values[name] for name in (
            "target_id", "content_hash", "parser_version", "dataset"
        ))
        previous = manifests.setdefault(key, values)
        if previous != values:
            raise StateConflict("A completed dataset manifest is immutable")

    def forbidden_transport(*_args):
        raise AssertionError("history raw recovery must not use the network")

    control.record_dataset_manifest = immutable_manifest
    writer = FakeWriter()
    typed_writer = FakeTypedWriter()
    pipeline = FBrefPipeline(
        control, raw, generic_writer=writer, fetcher_factory=forbidden_transport,
        typed_adapter=FakeTypedAdapter(typed_writer),
    )
    page = pipeline._parse_generic(html, record)
    repeated = [
        table for table in page.tables
        if table.table_id == "results2009-20103111_overall"
        and table.source_location == "dom"
    ]
    assert [table.row_count for table in repeated] == [5, 6]
    rows = [row for table in page.tables for row in table.rows]
    total_rows = [row for row in rows if getattr(row, "is_total", False)]
    body_rows = [row for row in rows if not getattr(row, "is_total", False)]
    assert len(total_rows) == 10
    assert len(body_rows) == 188
    assert len({row.row_id for row in rows}) == len(rows)
    cells = page.cell_records()
    assert {
        cell["row_id"] for cell in cells if cell.get("is_total")
    } == {row.row_id for row in total_rows}
    assert len({
        (cell["table_instance_id"], cell["row_id"], cell["cell_id"])
        for cell in cells
    }) == len(cells)
    # The failed production attempt already persisted this exact prefix.
    pipeline._record_generic_table_results(
        record, replace(page, tables=page.tables[:6])
    )
    previous = dict(manifests)
    run_id = str(uuid.uuid4())
    result = pipeline.recover_unprocessed_wave(
        run_id, page_kinds=["squad"], settings=_settings("backfill")
    )
    replay = pipeline.recover_unprocessed_wave(
        run_id, page_kinds=["squad"], settings=_settings("backfill")
    )

    assert result.parsed == 1
    assert result.failures == []
    assert replay.cohort_size == replay.parsed == 0
    roster, = [value for value in manifests.values() if value["dataset"] == "typed:squad_roster"]
    assert (roster["row_count"], roster["persistence_status"]) == (34, "succeeded")
    assert [name for name, _, _ in typed_writer.calls] == ["squad_roster"]
    table_manifests = [
        value for value in manifests.values()
        if value["dataset"].startswith("table:")
    ]
    assert len(table_manifests) == len(page.tables)
    assert all(manifests[key] == value for key, value in previous.items())
    assert len(writer.pages) == 1
    assert {value["status"] for value in control.observations.values()} == {
        "succeeded"
    }


def test_completed_manifest_conflict_does_not_mask_processing_failure(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="player",
        canonical_url="https://fbref.com/en/players/1234abcd/Player",
        source_ids={"player_id": "1234abcd"},
    ))
    refresh, record = _commit_for_parse(
        raw,
        target,
        """
        <table id="stats_standard"><tr>
          <th data-stat="player">Player</th></tr>
          <tr><td data-stat="player">Player</td></tr></table>
        """,
    )
    control.frontier[target.target_id] = {
        "target_id": target.target_id,
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]

    class FailingWriter:
        def persist_page(self, *_args, **_kwargs):
            raise RuntimeError("generic write failed")

    def immutable_manifest(**_kwargs):
        raise StateConflict("completed manifest is immutable")

    control.record_dataset_manifest = immutable_manifest
    pipeline = FBrefPipeline(control, raw, generic_writer=FailingWriter())

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["player"],
        settings=_settings(),
    )

    assert result.failures == []
    assert result.dead_lettered == 1
    quarantined = control.frontier[record.target_id]
    assert quarantined["state"] == "quarantined"
    assert "generic write failed" in quarantined["last_error_message"]
    # The StateConflict on the immutable completion marker must not overwrite
    # the real cause in the dead-letter reason.
    assert (
        "completed manifest is immutable"
        not in quarantined["last_error_message"]
    )


def test_cross_run_recovery_processes_raw_from_failed_source_run_offline(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="player",
        canonical_url="https://fbref.com/en/players/1234abcd/Player",
        source_ids={"player_id": "1234abcd"},
    ))
    refresh, record = _commit_for_parse(
        raw,
        target,
        """
        <table id="stats_standard"><tr>
          <th data-stat="player">Player</th></tr>
          <tr><td data-stat="player">Player</td></tr></table>
        """,
    )
    source_run_id = str(uuid.uuid4())
    control.frontier[target.target_id] = {
        "target_id": target.target_id,
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "run_id": source_run_id,
        "source_run_type": "current",
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
        "content_hash": record.content_hash,
    }]

    def forbidden_transport(*_args):
        raise AssertionError("raw recovery cannot construct a transport")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=forbidden_transport,
    )
    stateful_provenance = []
    pipeline._apply_stateful_effects = (
        lambda stateful_run_id, _html, _record, *, run_type, historical: (
            stateful_provenance.append(
                (stateful_run_id, run_type, historical)
            )
            or (0, 0)
        )
    )
    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["player"],
        settings=_settings("current"),
    )

    assert result.parsed == 1
    assert control.recovery_run_types == ["current"]
    assert stateful_provenance == [(source_run_id, "current", False)]
    key = (
        refresh,
        PAGE_DOCUMENT_VERSION,
        TYPED_BRONZE_PARSER_VERSION,
        DISCOVERY_PARSER_VERSION,
    )
    assert control.observations[key]["status"] == "succeeded"


@pytest.mark.parametrize(
    ("source_lane", "invoking_lane"),
    [("current", "backfill"), ("backfill", "current")],
)
def test_cross_run_recovery_cannot_select_other_lane_raw(
    tmp_path,
    source_lane,
    invoking_lane,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="player",
        canonical_url="https://fbref.com/en/players/1234abcd/Player",
        source_ids={"player_id": "1234abcd"},
    ))
    refresh, record = _commit_for_parse(
        raw,
        target,
        "<table id='stats_standard'></table>",
    )
    control.frontier[target.target_id] = {
        "target_id": target.target_id,
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "run_id": str(uuid.uuid4()),
        "source_run_status": "cancelled",
        "source_run_type": source_lane,
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
        "content_hash": record.content_hash,
    }]
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["player"],
        settings=_settings(invoking_lane),
    )

    assert result.cohort_size == 0
    assert result.parsed == 0
    assert control.recovery_run_types == [invoking_lane]


def test_page_v3_recovers_verified_tableless_player_from_v2_raw_offline(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="player",
        canonical_url=(
            "https://fbref.com/en/players/406c5597/Naime-Said-Mchindra"
        ),
        source_ids={"player_id": "406c5597"},
    ))
    html = """
    <html><head>
      <link rel="canonical"
        href="https://fbref.com/en/players/406c5597/Naime-Said-Mchindra">
      <meta property="og:url"
        content="https://fbref.com/en/players/406c5597/Naime-Said-Mchindra">
      <meta property="og:type" content="Athlete">
    </head><body><div id="meta"><h1>Naime Said Mchindra</h1></div>
    </body></html>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    source_run_id = str(uuid.uuid4())
    control.frontier[target.target_id] = {
        "target_id": target.target_id,
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    old_key = (
        refresh,
        "fbref-page-document-v2",
        TYPED_BRONZE_PARSER_VERSION,
        DISCOVERY_PARSER_VERSION,
    )
    control.observations[old_key] = {"status": "succeeded"}
    control.fetches = [{
        "run_id": source_run_id,
        "source_run_type": "current",
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
        "content_hash": record.content_hash,
    }]

    def forbidden_transport(*_args):
        raise AssertionError("raw recovery cannot construct a transport")

    writer = ContractWriter()
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=writer,
        fetcher_factory=forbidden_transport,
    )
    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["player"],
        settings=_settings("current"),
    )

    assert PAGE_DOCUMENT_VERSION == "fbref-page-document-v6"
    assert TYPED_BRONZE_PARSER_VERSION == "fbref-typed-bronze-v8"
    assert result.parsed == 1
    assert writer.pages[0][0].tables == ()
    assert writer.pages[0][0].errors == ()
    new_key = (
        refresh,
        PAGE_DOCUMENT_VERSION,
        TYPED_BRONZE_PARSER_VERSION,
        DISCOVERY_PARSER_VERSION,
    )
    assert control.observations[old_key]["status"] == "succeeded"
    assert control.observations[new_key]["status"] == "succeeded"
    completion = next(
        item for item in control.manifests if item["dataset"] == "__page__"
    )
    assert completion["availability"] == "empty"
    assert completion["row_count"] == 0


def test_stats_subpages_have_distinct_canonical_target_identity():
    first = page_target_from_link(DiscoveredPageLink(
        page_kind="season_stats",
        canonical_url="https://fbref.com/en/comps/9/2025-2026/shooting/x",
        source_ids={
            "competition_id": "9",
            "season_id": "2025-2026",
            "stat_route": "shooting",
        },
    ))
    second = page_target_from_link(DiscoveredPageLink(
        page_kind="season_stats",
        canonical_url="https://fbref.com/en/comps/9/2025-2026/misc/x",
        source_ids={
            "competition_id": "9",
            "season_id": "2025-2026",
            "stat_route": "misc",
        },
    ))

    assert first.target_id != second.target_id
    assert first.canonical_url.endswith("/shooting/x")


def test_global_entity_target_has_stable_source_ids_across_contexts():
    first = page_target_from_link(DiscoveredPageLink(
        page_kind="player",
        canonical_url="https://fbref.com/en/players/1234abcd/Player",
        source_ids={
            "player_id": "1234abcd",
            "competition_id": "9",
            "season_id": "2025-2026",
        },
    ))
    second = page_target_from_link(DiscoveredPageLink(
        page_kind="player",
        canonical_url="https://fbref.com/en/players/1234abcd/Player",
        source_ids={
            "player_id": "1234abcd",
            "competition_id": "8",
            "season_id": "2024-2025",
            "squad_id": "wrong-squad",
        },
    ))

    assert first == second
    assert first.source_ids == {"player_id": "1234abcd"}


def test_current_and_historical_squad_urls_are_distinct_targets():
    current = page_target_from_link(DiscoveredPageLink(
        page_kind="squad",
        canonical_url="https://fbref.com/en/squads/abcd1234/Current-Team-Stats",
        source_ids={"squad_id": "abcd1234", "season_id": "2025-2026"},
    ))
    historical = page_target_from_link(DiscoveredPageLink(
        page_kind="squad",
        canonical_url=(
            "https://fbref.com/en/squads/abcd1234/2024-2025/Team-Stats"
        ),
        source_ids={"squad_id": "abcd1234", "season_id": "2024-2025"},
    ))

    assert current.target_id != historical.target_id
    assert current.source_ids != historical.source_ids
    assert current.source_ids["squad_id"] == historical.source_ids["squad_id"]
    assert set(current.source_ids) == {
        "squad_id", "squad_discriminator"
    }


def test_current_and_backfill_share_player_without_policy_downgrade():
    player = PageTarget(
        source="fbref",
        page_kind="player",
        target_id="fbref:player:1234abcd",
        canonical_url="https://fbref.com/en/players/1234abcd/Player",
        source_ids={"player_id": "1234abcd"},
    )
    control = FakeControl()
    control.upsert_frontier_target(frontier_target(player, historical=False))
    control.frontier[player.target_id].update(
        state="fetched", next_fetch_at=NOW + timedelta(days=30)
    )

    control.upsert_frontier_target(frontier_target(player, historical=True))

    assert control.frontier[player.target_id]["refresh_policy"] == "monthly"
    assert control.frontier[player.target_id]["next_fetch_at"] == (
        NOW + timedelta(days=30)
    )

    reverse = FakeControl()
    reverse.upsert_frontier_target(frontier_target(player, historical=True))
    reverse.frontier[player.target_id].update(
        state="fetched", next_fetch_at=None
    )
    reverse.upsert_frontier_target(frontier_target(player, historical=False))

    assert reverse.frontier[player.target_id]["refresh_policy"] == "monthly"
    assert reverse.frontier[player.target_id]["next_fetch_at"] == NOW

    match = match_page_target(
        "https://fbref.com/en/matches/abcdef12/source-match"
    )
    lifecycle = FakeControl()
    lifecycle.upsert_frontier_target(frontier_target(match, historical=False))
    lifecycle.frontier[match.target_id].update(
        state="fetched", next_fetch_at=NOW + timedelta(days=1)
    )
    current_completed = frontier_target(match, historical=False)
    lifecycle.upsert_frontier_target(FrontierTarget(
        **{
            **current_completed.__dict__,
            "refresh_policy": "current_completed_once",
        }
    ))
    assert lifecycle.frontier[match.target_id]["refresh_policy"] == (
        "current_completed_once"
    )
    assert lifecycle.frontier[match.target_id]["next_fetch_at"] == NOW

    season = season_page_target(
        "9", "2024-2025", "https://fbref.com/en/comps/9/2024-2025/x"
    )
    lifecycle.upsert_frontier_target(frontier_target(season, historical=False))
    lifecycle.frontier[season.target_id].update(
        state="fetched", next_fetch_at=NOW + timedelta(days=1)
    )
    lifecycle.upsert_frontier_target(frontier_target(season, historical=True))
    assert lifecycle.frontier[season.target_id]["refresh_policy"] == (
        "historical_once"
    )
    assert lifecycle.frontier[season.target_id]["next_fetch_at"] == NOW


def test_seed_links_persists_one_ordered_batch_per_observation(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    parent = page_target_from_link(DiscoveredPageLink(
        page_kind="schedule",
        canonical_url=(
            "https://fbref.com/en/comps/9/2025-2026/schedule/x"
        ),
        source_ids={"competition_id": "9", "season_id": "2025-2026"},
    ))
    _, parent_record = _commit_for_parse(raw, parent, "<html></html>")
    links = [
        DiscoveredPageLink(
            page_kind="squad",
            canonical_url=(
                f"https://fbref.com/en/squads/{index:08x}/Squad-Stats"
            ),
            source_ids={
                "squad_id": f"{index:08x}",
                "squad_discriminator": f"{index:08x}",
                "competition_id": "9",
                "season_id": "2025-2026",
            },
        )
        for index in reversed(range(50))
    ]
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
    )

    seeded, skipped = pipeline._seed_links(
        links,
        historical=False,
        parent_record=parent_record,
    )

    assert (seeded, skipped) == (50, 0)
    assert control.eligible_competition_calls == 1
    assert len(control.frontier_batches) == 1
    targets, provenance = control.frontier_batches[0]
    assert len(targets) == len(provenance) == 50
    assert [target.target_id for target in targets] == sorted(
        target.target_id for target in targets
    )
    assert control.events.index("frontier_batch:end") < control.events.index(
        "scope_reconcile"
    )


def _seed_parent(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    parent = page_target_from_link(DiscoveredPageLink(
        page_kind="schedule",
        canonical_url="https://fbref.com/en/comps/9/2025-2026/schedule/x",
        source_ids={"competition_id": "9", "season_id": "2025-2026"},
    ))
    _, parent_record = _commit_for_parse(raw, parent, "<html></html>")
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    return control, pipeline, parent_record


def _squad_link(canonical_url, squad_id="abcd1234"):
    return DiscoveredPageLink(
        page_kind="squad",
        canonical_url=canonical_url,
        source_ids={
            "squad_id": squad_id,
            "squad_discriminator": hashlib.sha256(
                canonical_url.encode("utf-8")
            ).hexdigest()[:20],
            "competition_id": "9",
            "season_id": "2025-2026",
        },
    )


def test_seed_drops_player_and_matchlog_links_without_targets_or_edges(
    tmp_path,
):
    control, pipeline, parent_record = _seed_parent(tmp_path)
    links = [
        DiscoveredPageLink(
            page_kind="player",
            canonical_url="https://fbref.com/en/players/1234abcd/Player",
            source_ids={
                "player_id": "1234abcd",
                "competition_id": "9",
                "season_id": "2025-2026",
            },
        ),
        DiscoveredPageLink(
            page_kind="matchlog",
            canonical_url=(
                "https://fbref.com/en/players/1234abcd/matchlogs/2025/"
                "summary/Slug"
            ),
            source_ids={
                "player_id": "1234abcd",
                "matchlog_season_id": "2025",
                "matchlog_discriminator": "2025/summary",
                "competition_id": "9",
                "season_id": "2025-2026",
            },
        ),
        _squad_link(
            "https://fbref.com/en/squads/abcd1234/2025-2026/Arsenal-Stats"
        ),
    ]

    seeded, skipped = pipeline._seed_links(
        links, historical=False, parent_record=parent_record
    )

    assert (seeded, skipped) == (1, 0)
    assert [item["page_kind"] for item in control.frontier.values()] == [
        "squad"
    ]
    assert [edge["metadata"]["child_page_kind"]
            for edge in control.provenance] == ["squad"]


@pytest.mark.parametrize(
    "canonical_url, seeded_count",
    [
        (
            "https://fbref.com/en/squads/33c6b26e/2008-2009/matchlogs/"
            "all_comps/misc/Standard-Liege-Match-Logs-All-Competitions",
            0,
        ),
        (
            "https://fbref.com/en/squads/f0ac8ee6/2019-2020/goallogs/"
            "all_comps/Eintracht-Frankfurt-Goal-Logs-All-Competitions",
            0,
        ),
        (
            "https://fbref.com/en/squads/33c6b26e/history/"
            "Standard-Liege-Stats-and-History",
            0,
        ),
        (
            "https://fbref.com/en/squads/206d90db/2025-2026/wages/"
            "Barcelona-Wage-Details",
            0,
        ),
        (
            "https://fbref.com/en/squads/db3b9613/2019-2020/all_comps/"
            "Atletico-Madrid-Stats-All-Competitions",
            1,
        ),
        (
            "https://fbref.com/en/squads/db3b9613/2019-2020/c569/"
            "Atletico-Madrid-Stats-Copa-del-Rey",
            1,
        ),
        (
            "https://fbref.com/en/squads/33c6b26e/"
            "Standard-Liege-Stats-and-History",
            1,
        ),
    ],
)
def test_seed_drops_squad_subkinds_but_keeps_roster_pages(
    tmp_path, canonical_url, seeded_count
):
    control, pipeline, parent_record = _seed_parent(tmp_path)

    seeded, skipped = pipeline._seed_links(
        [_squad_link(canonical_url)],
        historical=False,
        parent_record=parent_record,
    )

    assert (seeded, skipped) == (seeded_count, 0)
    assert len(control.frontier) == seeded_count
    assert len(control.provenance) == seeded_count


def test_is_squad_non_roster_url_matches_path_segments_not_slugs():
    assert _is_squad_non_roster_url(
        "https://fbref.com/en/squads/33c6b26e/2008-2009/matchlogs/all_comps/"
        "misc/Standard-Liege-Match-Logs-All-Competitions"
    )
    assert _is_squad_non_roster_url(
        "https://fbref.com/en/squads/206d90db/2025-2026/wages/"
        "Barcelona-Wage-Details"
    )
    # The display slug carries the same words and must not be read as the
    # structural route component.
    assert not _is_squad_non_roster_url(
        "https://fbref.com/en/squads/33c6b26e/Standard-Liege-Stats-and-History"
    )
    assert not _is_squad_non_roster_url(
        "https://fbref.com/en/squads/206d90db/2025-2026/Barcelona-Wages-Stats"
    )
    # A squad id shaped like a sub-kind segment is still a roster page.
    assert not _is_squad_non_roster_url(
        "https://fbref.com/en/squads/history/Team-Stats"
    )
    assert not _is_squad_non_roster_url(
        "https://fbref.com/en/comps/9/2025-2026/wages/Anything"
    )


def test_schedule_seeds_50_mixed_matches_in_one_frontier_batch(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="schedule",
        canonical_url=(
            "https://fbref.com/en/comps/9/2025-2026/schedule/x"
        ),
        source_ids={"competition_id": "9", "season_id": "2025-2026"},
    ))
    rows = "".join(
        f"""
        <tr><th data-stat="date">2026-01-{index % 28 + 1:02d}</th>
          <td data-stat="home_team">Home {index}</td>
          <td data-stat="away_team">Away {index}</td>
          <td data-stat="score">{"1–0" if index < 25 else ""}</td>
          <td data-stat="match_report"><a
            href="/en/matches/{index:08x}/Match-{index}">Report</a></td>
        </tr>
        """
        for index in range(50)
    )
    html = f"""
    <table id="sched_all"><thead><tr>
      <th data-stat="date">Date</th>
      <th data-stat="home_team">Home</th>
      <th data-stat="away_team">Away</th>
      <th data-stat="score">Score</th>
      <th data-stat="match_report">Report</th>
    </tr></thead><tbody>{rows}</tbody></table>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[target.target_id] = {
        "target_id": target.target_id,
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )
    seed_eligible_reads = []
    seed_candidates = pipeline._seed_link_candidates

    def measured_seed(*args, **kwargs):
        before = control.eligible_competition_calls
        result = seed_candidates(*args, **kwargs)
        seed_eligible_reads.append(
            control.eligible_competition_calls - before
        )
        return result

    pipeline._seed_link_candidates = measured_seed

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["schedule"],
        settings=_settings("current"),
    )

    assert (result.seeded, result.skipped_ineligible) == (50, 0)
    evidence = control.report_observations[0]
    assert evidence["fetched_at"] == datetime.fromisoformat(record.fetched_at)
    assert evidence["raw_key"] == raw.fetch_manifest_key(record.logical_refresh_id)
    assert len(evidence["records"]) == 50
    assert sum(row["completed"] for row in evidence["records"]) == 25
    assert control.eligible_competition_calls == 1
    assert seed_eligible_reads == [0]
    assert len(control.frontier_batches) == 1
    targets, provenance = control.frontier_batches[0]
    assert len(targets) == len(provenance) == 50
    policies = {
        target.source_ids["match_id"]: target.refresh_policy
        for target in targets
    }
    assert set(policies.values()) == {"current_completed_once", "daily"}
    assert all(
        policies[f"{index:08x}"] == (
            "current_completed_once" if index < 25 else "daily"
        )
        for index in range(50)
    )
    assert control.events.count("scope_reconcile") == 1
    assert control.events.index("frontier_batch:end") < control.events.index(
        "scope_reconcile"
    )


def test_fetch_wave_reserves_budget_and_commits_raw_before_control(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    html = b"<html><table id='comps'><tr><td>x</td></tr></table></html>"
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeFetcher(
            control.events, html, http_requests=2
        ),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition_index"],
        settings=_settings(),
    )

    assert result.fetched == 1
    assert raw.load_response(str(uuid.UUID(int=2)))[0] == html
    assert control.events.index("reserve") < control.events.index("http")
    assert control.events.index("http") < control.events.index("complete")
    assert control.events.index("settle") < control.events.index("complete")
    assert control.reservations[0][1]["requests"] == 22
    assert control.settlements[0][1]["requests_used"] == 3
    assert control.session_metrics[0][1]["http_requests"] == 2
    assert control.session_metrics[0][1]["browser_bootstrap_requests"] == 1
    assert control.session_metrics[0][1]["browser_bootstrap_attempts"] == 1
    _, raw_record = raw.load_response(str(uuid.UUID(int=2)))
    assert raw_record.http_requests == 2
    assert raw_record.http_status_history == (500, 200)
    assert raw_record.browser_bootstrap_attempts == 1
    assert control.completed[0][1]["http_request_count"] == 2
    assert control.completed[0][1]["http_status_history"] == (500, 200)
    assert result.requests == 3
    assert control.claim_calls[0]["lease_seconds"] == FETCH_LEASE_SECONDS


def test_browser_failure_advances_throttle_before_the_next_clearance(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)

    class BrowserFailureFetcher:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def ensure_clearance(self):
            control.events.append("browser_failure")
            raise FetchError(
                "browser export failed",
                error_class="clearance_failed",
                browser_requests=1,
                browser_bootstrap_attempts=1,
            )

    fetchers = iter(
        (
            BrowserFailureFetcher(),
            FakeFetcher(control.events, b"<html>ok</html>"),
        )
    )
    sleeps = []
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: next(fetchers),
        sleep=lambda seconds: sleeps.append(seconds),
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition_index"],
        settings=_settings(),
    )

    assert result.fetched == 1
    throttles = [
        index
        for index, event in enumerate(control.events)
        if event == "throttle"
    ]
    assert len(throttles) == 5
    assert control.events.index("browser_failure") < throttles[1]
    assert throttles[1] < throttles[2] < control.events.index("browser")
    assert control.events.index("browser") < throttles[3] < throttles[4]
    assert sleeps == []


def test_browser_bootstrap_and_warm_targets_have_separate_rate_slots(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.UUID(int=1))

    def lease(number):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=20 + number)),
            run_id=run_id,
            target_id=f"fbref:competition:{number}",
            logical_refresh_id=str(uuid.UUID(int=30 + number)),
            canonical_url=(
                f"https://fbref.com/en/comps/{number}/history/x-Seasons"
            ),
            page_kind="competition",
            source_ids={"competition_id": str(number)},
            claim_token=str(uuid.UUID(int=40 + number)),
            lease_epoch=1,
            attempt_number=1,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    control.claim_targets = lambda *args, **kwargs: [lease(9), lease(12)]
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeFetcher(
            control.events, b"<html>ok</html>"
        ),
        sleep=lambda seconds: control.events.append(f"sleep:{seconds}"),
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["competition"],
        settings=_settings(),
    )

    assert result.fetched == 2
    throttles = [
        index
        for index, event in enumerate(control.events)
        if event == "throttle"
    ]
    requests = [
        index for index, event in enumerate(control.events) if event == "http"
    ]
    browser = control.events.index("browser")
    assert len(throttles) == 4
    assert len(requests) == 2
    assert throttles[0] < browser < throttles[1] < throttles[2]
    assert throttles[2] < requests[0] < throttles[3] < requests[1]
    assert control.events.count("browser") == 1
    assert not any(event.startswith("sleep:") for event in control.events)


def test_fetch_wave_settles_exact_provider_bytes_not_geoip_reserve(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    html = b"<html><table id='comps'><tr><td>x</td></tr></table></html>"

    class MeteredFetcher(FakeFetcher):
        def fetch(self, url, **kwargs):
            return replace(
                super().fetch(url, **kwargs),
                browser_unobserved_bytes=GEOIP_BYTE_RESERVATION_BYTES,
                provider_billed_bytes=321,
            )

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: MeteredFetcher(control.events, html),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition_index"],
        settings=_settings(),
    )

    assert control.settlements[0][1]["bytes_used"] == 321
    assert control.session_metrics[0][1]["browser_unobserved_bytes"] == (
        GEOIP_BYTE_RESERVATION_BYTES
    )
    assert control.session_metrics[0][1]["provider_billed_bytes"] == 321


def test_default_off_raw_store_failure_still_settles_authoritative_meter(
    tmp_path,
    monkeypatch,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)

    class MeteredFetcher(FakeFetcher):
        def fetch(self, url, **kwargs):
            return replace(
                super().fetch(url, **kwargs),
                provider_billed_bytes=321,
            )

    monkeypatch.setattr(
        raw,
        "commit_fetch",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(
            OSError("raw store unavailable")
        ),
    )
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: MeteredFetcher(
            control.events, b"<html>ok</html>"
        ),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    with pytest.raises(FetchWaveError, match="OSError"):
        pipeline.fetch_wave(
            str(uuid.UUID(int=1)),
            worker_id="worker-1",
            page_kinds=["competition_index"],
            settings=_settings(),
        )

    assert control.settlements[0][1]["bytes_used"] == 321
    assert len(control.session_metrics) == 1
    assert control.session_metrics[0][1]["provider_billed_bytes"] == 321
    assert control.events.index("settle") < control.events.index("fail")


def test_fetch_wave_persists_retry_failure_evidence_and_exact_request_count(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeFailingFetcher(control.events),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    # #1324: a target-local 5xx defers that target; the wave does not raise.
    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition_index"],
        settings=_settings(),
    )

    assert result.failures == []
    assert result.deferred_target_failures == [
        "fbref:competition_index:all:http_status"
    ]
    assert control.reservations[0][1]["requests"] == 22
    assert control.settlements[0][1]["requests_used"] == 5
    assert control.events.count("throttle") == 4
    assert control.events.index("http") < control.events.index(
        "throttle", control.events.index("http") + 1
    )
    assert control.run["requests_used"] == 5
    assert control.session_metrics[0][1]["http_requests"] == 2
    assert control.session_metrics[0][1]["browser_bootstrap_requests"] == 3
    assert control.session_metrics[0][1]["browser_bootstrap_attempts"] == 2
    assert control.session_metrics[0][1]["browser_unobserved_bytes"] == 400
    assert control.settlements[0][1]["bytes_used"] == 1303
    assert control.failed[0][1] == {
        "error_class": "http_status",
        "error_message": "redacted status_history=500,500 body_sha256=abc",
        "retry_delay_seconds": 60,
        "permanent": False,
        # requeue=True is the store's queued/skipped shape (retry_after
        # NULL): reversible, and not "unfinished" for the run gates.
        "requeue": True,
        "http_status": 500,
        "http_request_count": 2,
        "http_status_history": (500, 500),
        "wire_bytes": 303,
        "provider_billed_bytes": None,
        "latency_ms": 321,
        "transport_version": FETCHER_VERSION,
        "session_version": str(uuid.UUID(int=7)),
    }


def test_generic_fetch_exception_settles_and_terminates_attempt(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)

    class ExplodingFetcher:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def ensure_clearance(self):
            return True

        def fetch(self, *args, **kwargs):
            raise RuntimeError("driver exploded")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: ExplodingFetcher(),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    with pytest.raises(FetchWaveError, match="RuntimeError"):
        pipeline.fetch_wave(
            str(uuid.UUID(int=1)),
            worker_id="worker-1",
            page_kinds=["competition_index"],
            settings=_settings(),
        )

    assert control.settlements[0][1] == {
        "requests_used": 0,
        "bytes_used": 0,
    }
    assert len(control.failed) == 1
    assert control.failed[0][1]["error_class"] == "RuntimeError"
    assert control.failed[0][1]["error_message"] == "driver exploded"
    assert control.events.index("settle") < control.events.index("fail")


def test_fetch_wave_recovers_committed_raw_without_constructing_transport(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = competition_index_target()
    raw.commit_fetch(
        target,
        b"<html>committed</html>",
        logical_refresh_id=str(uuid.UUID(int=2)),
        attempt_id=str(uuid.UUID(int=99)),
        http_status=200,
    )

    def forbidden(*_):
        raise AssertionError("transport constructed during raw recovery")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=forbidden,
        clock=lambda: NOW,
    )
    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition_index"],
        settings=_settings(),
    )

    assert result.recovered_from_raw == 1
    assert result.requests == 0
    assert result.wire_bytes == 0
    assert result.decoded_html_bytes == 0
    assert result.browser_document_bytes == 0
    assert result.browser_asset_bytes == 0
    assert "reserve" not in control.events
    assert control.completed[0][1]["recovered_from_attempt_id"] == str(
        uuid.UUID(int=99)
    )


def test_persistent_rollover_precedes_raw_recovery_early_exit(tmp_path):
    raw = _raw_store(tmp_path)
    control = PersistentFakeControl(raw)
    target = competition_index_target()
    raw.commit_fetch(
        target,
        b"<html>committed</html>",
        logical_refresh_id=str(uuid.UUID(int=2)),
        attempt_id=str(uuid.UUID(int=99)),
        http_status=200,
    )

    class DueFetcher:
        persistent_http_session = True

        def persistent_session_rollover_due(self, *, within_seconds=0):
            control.events.append(("rollover_check", within_seconds))
            return True

        def finalize_metered_session(self):
            control.events.append("provider_finalize")
            return PersistentMeteredSessionReceipt(
                session_id="session-existing",
                meter="proxy_filter_provider_path_v2",
                baseline_provider_bytes=0,
                page_provider_bytes=0,
                authoritative_provider_bytes=0,
                tail_provider_bytes=0,
            )

        def reset_clearance(self):
            control.events.append("rollover_reset")

    live = _LiveFetchSession(
        fetcher=DueFetcher(),
        session_id="session-existing",
        needs_clearance=False,
        persistent_enabled=True,
        state="active",
        tail_reserved=True,
    )
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: (_ for _ in ()).throw(
            AssertionError("raw recovery must not build a transport")
        ),
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition_index"],
        settings=_persistent_settings(),
        _live_session=live,
    )

    assert result.recovered_from_raw == 1
    assert control.events.index("provider_finalize") < control.events.index(
        "complete"
    )
    assert control.events.index("session_close") < control.events.index(
        "complete"
    )
    assert "rollover_reset" in control.events


def test_sequential_wave_renews_current_and_waiting_leases(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.UUID(int=1))

    def lease(number, target_id, page_kind, canonical_url, source_ids):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=30 + number)),
            run_id=run_id,
            target_id=target_id,
            logical_refresh_id=str(uuid.UUID(int=40 + number)),
            canonical_url=canonical_url,
            page_kind=page_kind,
            source_ids=source_ids,
            claim_token=str(uuid.UUID(int=50 + number)),
            lease_epoch=1,
            attempt_number=1,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    first = lease(
        1,
        "fbref:competition_index:all",
        "competition_index",
        "https://fbref.com/en/comps",
        {"competition_index": "all"},
    )
    second = lease(
        2,
        "fbref:competition:9",
        "competition",
        "https://fbref.com/en/comps/9/history/Premier-League-Seasons",
        {"competition_id": "9"},
    )
    control.claim_targets = lambda *args, **kwargs: [first, second]
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeFetcher(
            control.events, b"<html>ok</html>"
        ),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["competition_index", "competition"],
        settings=_settings(),
    )

    assert result.fetched == 2
    assert [item[0].target_id for item in control.heartbeats] == [
        first.target_id,
        second.target_id,
        second.target_id,
    ]
    assert all(
        seconds == FETCH_LEASE_SECONDS for _, seconds in control.heartbeats
    )


@pytest.mark.parametrize("raw_version", ["v1", "prior-v2"])
def test_current_completed_transition_refreshes_instead_of_adopting_prior_raw(
    tmp_path,
    raw_version,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.UUID(int=1))
    refresh_id = str(uuid.UUID(int=20))
    target = match_page_target("a071faa8")
    stale = b"<html>stale-before-transition</html>"
    fresh = b"<html>fresh-final-state</html>"
    if raw_version == "v1":
        raw.store_html(target, stale.decode("utf-8"))
    else:
        raw.commit_fetch(
            target,
            stale,
            logical_refresh_id=str(uuid.UUID(int=19)),
            http_status=200,
        )
    lease = TargetLease(
        attempt_id=str(uuid.UUID(int=21)),
        run_id=run_id,
        target_id=target.target_id,
        logical_refresh_id=refresh_id,
        canonical_url=target.canonical_url,
        page_kind=target.page_kind,
        source_ids=dict(target.source_ids),
        claim_token=str(uuid.UUID(int=22)),
        lease_epoch=1,
        attempt_number=1,
        leased_by="worker-1",
        lease_expires_at=NOW + timedelta(minutes=10),
    )
    control.claim_targets = lambda *args, **kwargs: [lease]
    control.frontier[target.target_id] = {
        "refresh_policy": "current_completed_once",
        "state": "queued",
    }

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeFetcher(control.events, fresh),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )
    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["match"],
        settings=_settings("current"),
    )

    committed_body, committed = raw.load_fetch(refresh_id)
    assert committed_body == fresh
    assert committed.imported_from_manifest_key is None
    assert result.fetched == 1
    assert result.recovered_from_raw == 0
    assert result.requests == 2
    assert "reserve" in control.events
    assert "http" in control.events


@pytest.mark.parametrize("incomplete_match", [False, True])
def test_historical_refetch_does_not_adopt_prior_logical_refresh_raw(tmp_path, incomplete_match):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.UUID(int=1))
    prior_refresh_id = str(uuid.UUID(int=19))
    refresh_id = str(uuid.UUID(int=20))
    target = season_page_target(
        "9",
        "2024-2025",
        "https://fbref.com/en/comps/9/2024-2025/Premier-League-Stats",
    )
    if incomplete_match:
        target = match_page_target("a071faa8")
    stale = b"<html>prior-season-observation</html>"
    fresh = b"<html>fresh-season-observation</html>"
    raw.commit_fetch(
        target,
        stale,
        logical_refresh_id=prior_refresh_id,
        http_status=200,
    )
    lease = TargetLease(
        attempt_id=str(uuid.UUID(int=21)),
        run_id=run_id,
        target_id=target.target_id,
        logical_refresh_id=refresh_id,
        canonical_url=target.canonical_url,
        page_kind=target.page_kind,
        source_ids=dict(target.source_ids),
        claim_token=str(uuid.UUID(int=22)),
        lease_epoch=1,
        attempt_number=1,
        leased_by="worker-1",
        lease_expires_at=NOW + timedelta(minutes=10),
    )
    control.claim_targets = lambda *args, **kwargs: [lease]
    control.frontier[target.target_id] = {
        "refresh_policy": "historical_once",
        "state": "queued",
        "requires_fresh_match_fetch": incomplete_match,
        # A transient network failure must not re-enable old-raw adoption.
        "last_error_class": "ReadTimeout" if incomplete_match else None,
    }

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeFetcher(control.events, fresh),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )
    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=[target.page_kind],
        settings=_settings("backfill"),
    )

    assert result.recovered_from_raw == 0
    assert result.fetched == 1
    assert result.requests == 2
    committed_body, committed = raw.load_fetch(refresh_id)
    assert committed_body == fresh
    assert committed.imported_from_manifest_key is None
    assert "reserve" in control.events
    assert "http" in control.events


def test_historical_season_recovers_exact_logical_refresh_raw_without_network(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.UUID(int=1))
    refresh_id = str(uuid.UUID(int=20))
    source_attempt_id = str(uuid.UUID(int=99))
    target = season_page_target(
        "9",
        "2024-2025",
        "https://fbref.com/en/comps/9/2024-2025/Premier-League-Stats",
    )
    exact_body = b"<html>exact-season-crash-recovery</html>"
    raw.commit_fetch(
        target,
        exact_body,
        logical_refresh_id=refresh_id,
        attempt_id=source_attempt_id,
        http_status=200,
    )
    lease = TargetLease(
        attempt_id=str(uuid.UUID(int=21)),
        run_id=run_id,
        target_id=target.target_id,
        logical_refresh_id=refresh_id,
        canonical_url=target.canonical_url,
        page_kind=target.page_kind,
        source_ids=dict(target.source_ids),
        claim_token=str(uuid.UUID(int=22)),
        lease_epoch=1,
        attempt_number=1,
        leased_by="worker-1",
        lease_expires_at=NOW + timedelta(minutes=10),
    )
    control.claim_targets = lambda *args, **kwargs: [lease]
    control.frontier[target.target_id] = {
        "refresh_policy": "historical_once",
        "state": "queued",
    }

    def unexpected_fetcher(*_args):
        raise AssertionError("exact season crash recovery must stay offline")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=unexpected_fetcher,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )
    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["season"],
        settings=_settings("backfill"),
    )

    assert result.recovered_from_raw == 1
    assert result.fetched == 0
    assert result.requests == 0
    assert "reserve" not in control.events
    assert "http" not in control.events
    assert control.completed[0][1]["recovered_from_attempt_id"] == source_attempt_id


@pytest.mark.parametrize("raw_version", ["v1", "prior-v2"])
def test_historical_match_adopts_verified_prior_raw_without_network(
    tmp_path,
    raw_version,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.UUID(int=1))
    refresh_id = str(uuid.UUID(int=20))
    target = match_page_target("a071faa8")
    historical_body = b"<html>immutable-history</html>"
    if raw_version == "v1":
        raw.store_html(target, historical_body.decode("utf-8"))
    else:
        raw.commit_fetch(
            target,
            historical_body,
            logical_refresh_id=str(uuid.UUID(int=19)),
            http_status=200,
        )
    lease = TargetLease(
        attempt_id=str(uuid.UUID(int=21)),
        run_id=run_id,
        target_id=target.target_id,
        logical_refresh_id=refresh_id,
        canonical_url=target.canonical_url,
        page_kind=target.page_kind,
        source_ids=dict(target.source_ids),
        claim_token=str(uuid.UUID(int=22)),
        lease_epoch=1,
        attempt_number=1,
        leased_by="worker-1",
        lease_expires_at=NOW + timedelta(minutes=10),
    )
    control.claim_targets = lambda *args, **kwargs: [lease]
    control.frontier[target.target_id] = {
        "refresh_policy": "historical_once",
        "state": "queued",
    }

    def unexpected_fetcher(*_args):
        raise AssertionError("historical raw reuse must not open a transport")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=unexpected_fetcher,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )
    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["match"],
        settings=_settings("backfill"),
    )

    committed_body, committed = raw.load_fetch(refresh_id)
    assert committed_body == historical_body
    assert committed.imported_from_manifest_key is not None
    assert result.fetched == 0
    assert result.recovered_from_raw == 1
    assert result.requests == 0
    assert "reserve" not in control.events
    assert "http" not in control.events


def test_recurring_current_target_does_not_adopt_stale_v1_raw(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = competition_index_target()
    raw.store_html(target, "<html>stale</html>")
    control.frontier[target.target_id] = {
        "refresh_policy": "current_refresh",
        "state": "queued",
    }
    fresh = b"<html>fresh</html>"
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeFetcher(control.events, fresh),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition_index"],
        settings=_settings("current"),
    )

    assert result.fetched == 1
    assert result.recovered_from_raw == 0
    assert raw.load_fetch(str(uuid.UUID(int=2)))[0] == fresh
    assert "reserve" in control.events
    assert "http" in control.events


def test_offline_index_parse_seeds_only_male_competitions(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    html = """
    <h2>Domestic Leagues</h2><table id="comps"><tbody>
      <tr><td data-stat="gender">M</td><th><a href="/en/comps/9/history/Premier-League-Seasons">Premier League</a></th>
        <td data-stat="maxseason"><a href="/en/comps/9/Premier-League-Stats">2026-2027</a></td></tr>
      <tr><td data-stat="gender">M</td><th><a href="/en/comps/68/history/Discontinued-League-Seasons">Discontinued League</a></th>
        <td data-stat="maxseason"><a href="/en/comps/68/2009/Discontinued-League-Stats">2009</a></td></tr>
      <tr><td data-stat="gender">M</td><th><a href="/en/comps/76/history/Discontinued-League-Two-Seasons">Discontinued League Two</a></th>
        <td data-stat="maxseason"><a href="/en/comps/76/2017/Discontinued-League-Two-Stats">2017</a></td></tr>
      <tr><td data-stat="gender">M</td><th><a href="/en/comps/79/history/Discontinued-League-Three-Seasons">Discontinued League Three</a></th>
        <td data-stat="maxseason"><a href="/en/comps/79/2010/Discontinued-League-Three-Stats">2010</a></td></tr>
      <tr><td data-stat="gender">F</td><th><a href="/en/comps/189/history/Womens-Super-League-Seasons">Women's Super League</a></th></tr>
      <tr><td data-stat="gender">?</td><th><a href="/en/comps/x/history/Unknown-Seasons">Unknown Cup</a></th></tr>
    </tbody></table>
    """
    refresh, record = _commit_for_parse(raw, competition_index_target(), html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]

    def forbidden(*_):
        raise AssertionError("offline parse constructed transport")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=forbidden,
    )
    run_id = str(uuid.uuid4())
    result = pipeline.parse_wave(
        run_id,
        page_kinds=["competition_index"],
        settings=_settings(),
    )

    assert result.parsed == 1
    assert result.seeded == 1
    assert result.skipped_ineligible == 5
    child_kinds = [
        row["page_kind"] for key, row in control.frontier.items()
        if key != "fbref:competition_index:all"
    ]
    assert child_kinds == ["competition"]
    assert all(
        row["source_ids"].get("competition_id") == "9"
        for key, row in control.frontier.items()
        if key != "fbref:competition_index:all"
    )
    assert control.registry["9"]["metadata"]["last_season"] == "2026-2027"
    assert control.registry["9"]["metadata"]["last_season_url"] == (
        "https://fbref.com/en/comps/9/Premier-League-Stats"
    )
    assert control.registry["9"]["metadata"][
        "advertised_current_season_id"
    ] == "2026-2027"
    for competition_id, reason in {
        "68": "last_source_season_2009",
        "76": "last_source_season_2017",
        "79": "last_source_season_2010",
    }.items():
        assert control.registry[competition_id]["crawl_state"] == "skipped"
        assert control.registry[competition_id]["metadata"][
            "current_scope_lifecycle"
        ] == "discontinued"
        assert control.registry[competition_id]["metadata"][
            "current_scope_reason"
        ] == reason
        assert f"fbref:competition:{competition_id}" not in control.frontier
    index_evidence = control.registry["9"]["metadata"][
        "current_season_index"
    ]
    assert index_evidence == {
        "schema_version": "fbref-current-season-index-evidence-v1",
        "snapshot_id": control.snapshots[0]["snapshot_id"],
        "run_id": run_id,
        "content_hash": record.content_hash,
        "raw": {
            "attempt_id": record.attempt_id,
            "content_hash": record.content_hash,
            "logical_refresh_id": record.logical_refresh_id,
            "manifest_key": raw.fetch_manifest_key(record.logical_refresh_id),
            "target_id": record.target_id,
        },
        "advertised": {
            "label": "2026-2027",
            "href": "https://fbref.com/en/comps/9/Premier-League-Stats",
            "season_id": "2026-2027",
        },
    }
    assert control.snapshots[0]["metadata"]["raw"] == index_evidence["raw"]


def test_registry_snapshot_identity_is_stable_for_raw_retry(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    html = """
    <h2>Domestic Leagues</h2><table id="comps"><tbody>
      <tr><td data-stat="gender">M</td><th><a href="/en/comps/9/history/x">Premier League</a></th></tr>
    </tbody></table>
    """
    _, record = _commit_for_parse(raw, competition_index_target(), html)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    run_id = str(uuid.uuid4())

    pipeline._parse_competition_index(run_id, html, record)
    pipeline._parse_competition_index(run_id, html, record)

    snapshot_ids = [item["snapshot_id"] for item in control.snapshots]
    assert snapshot_ids[0] == snapshot_ids[1]
    assert uuid.UUID(snapshot_ids[0]).version == 5


def test_registry_snapshot_identity_tracks_exact_history_attempt(tmp_path):
    raw = _raw_store(tmp_path)
    _, record = _commit_for_parse(
        raw,
        competition_index_target(),
        "<table><tr><td>index</td></tr></table>",
    )

    assert pipeline_module._registry_snapshot_id(record) != (
        pipeline_module._registry_snapshot_id(
            replace(record, attempt_id=str(uuid.uuid4()))
        )
    )


def test_registry_snapshot_identity_tracks_current_install_contract(
    tmp_path, monkeypatch
):
    raw = _raw_store(tmp_path)
    _, record = _commit_for_parse(
        raw,
        competition_index_target(),
        "<table><tr><td>index</td></tr></table>",
    )

    first = pipeline_module._registry_snapshot_id(record)
    assert first == pipeline_module._registry_snapshot_id(record)
    monkeypatch.setattr(
        pipeline_module,
        "CURRENT_SEASON_INSTALL_CONTRACT_VERSION",
        "fbref-current-season-install-vnext",
    )

    assert pipeline_module._registry_snapshot_id(record) != first


def test_registry_snapshot_identity_tracks_exact_index_input(tmp_path):
    raw = _raw_store(tmp_path)
    _, record = _commit_for_parse(
        raw,
        page_target_from_link(DiscoveredPageLink(
            page_kind="competition",
            canonical_url="https://fbref.com/en/comps/6/history/x",
            source_ids={"competition_id": "6"},
        )),
        "<table><tr><td>history</td></tr></table>",
    )
    index_v1 = {
        "snapshot_id": str(uuid.uuid4()),
        "content_hash": "index-hash-v1",
        "advertised": {
            "label": "2026",
            "href": "https://fbref.com/en/comps/6/WCQ----UEFA-M-Stats",
            "season_id": "2026",
        },
    }
    index_v2 = {
        **index_v1,
        "snapshot_id": str(uuid.uuid4()),
        "content_hash": "index-hash-v2",
        "advertised": {
            "label": "2030",
            "href": "https://fbref.com/en/comps/6/WCQ----UEFA-M-Stats",
            "season_id": "2030",
        },
    }

    first = pipeline_module._registry_snapshot_id(
        record, current_season_index=index_v1
    )

    assert first == pipeline_module._registry_snapshot_id(
        record, current_season_index=index_v1
    )
    assert first != pipeline_module._registry_snapshot_id(
        record, current_season_index=index_v2
    )


def _seasons_html(competition_id: str) -> str:
    return f"""
    <table id="seasons"><tbody>
      <tr><th data-stat="season"><a href="/en/comps/{competition_id}/2024-2025/x">2024-2025</a></th></tr>
    </tbody></table>
    """


def _pipeline_with_saved_generic_pages(tmp_path, competition_ids, broken=()):
    """Competition pages ready to parse, one per id, batch persistence on."""

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.fetches = []
    for competition_id in competition_ids:
        control.registry[competition_id] = {
            "competition_id": competition_id,
            "canonical_url": (
                f"https://fbref.com/en/comps/{competition_id}/history/x"
            ),
            "name": f"Competition {competition_id}",
            "gender": "male",
            "classification": "league:club",
            "metadata": {},
        }
        target = page_target_from_link(DiscoveredPageLink(
            page_kind="competition",
            canonical_url=(
                f"https://fbref.com/en/comps/{competition_id}/history/x"
            ),
            source_ids={"competition_id": competition_id},
        ))
        html = (
            '<table id="not_seasons"><tbody><tr><td>1</td></tr></tbody></table>'
            if competition_id in broken
            else _seasons_html(competition_id)
        )
        refresh, record = _commit_for_parse(raw, target, html)
        control.frontier[record.target_id] = {
            "target_id": record.target_id,
            "page_kind": record.page_kind,
            "source_ids": dict(record.source_ids),
            "state": "fetched",
            "last_content_hash": record.content_hash,
        }
        control.fetches.append({
            "target_id": record.target_id,
            "page_kind": record.page_kind,
            "logical_refresh_id": refresh,
        })
    generic = FakeWriter()

    def forbidden_transport(*_args):
        raise AssertionError("parse batching must not construct a transport")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=generic,
        fetcher_factory=forbidden_transport,
    )
    pipeline.batch_persist_enabled = True
    pipeline._process_prepared_observations = (
        lambda items, process_batch, **_kwargs: process_batch(items)
    )
    return pipeline, control, generic


def test_generic_pages_share_one_write_per_cohort(tmp_path):
    """A page alone costs three staged writes, two of them a single row.

    Measured on history_20260818T015855Z: 15 pages produced 67 inserts (39 of
    exactly one row), 130 drops and 3485 HTTP round trips to Trino, while the
    wave fetched for about a minute.  Matches were already cohorted; every
    other page kind was not, and the history campaign fetches almost nothing
    but other page kinds.
    """

    pipeline, control, generic = _pipeline_with_saved_generic_pages(
        tmp_path, ["9", "12", "13"]
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings("current"),
    )

    assert generic.batch_sizes == [3]
    assert result.claimed == result.parsed == 3
    assert result.seeded == 3
    assert all(
        row["status"] == "succeeded" for row in control.observations.values()
    )


def test_scope_is_reconciled_once_per_wave_not_once_per_page(tmp_path):
    """The reconciler sweeps the whole frontier, so its cost is per call.

    Measured live 18.08: ~70s per call, running back to back, against a 122s
    page-to-page cycle -- the largest single cost in a wave, ahead of every
    Trino write.  Nothing claims targets while a parse wave runs, so one
    reconcile at the end of the wave is as timely as one per page.
    """

    pipeline, control, _generic = _pipeline_with_saved_generic_pages(
        tmp_path, ["9", "12", "13"]
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings("current"),
    )

    assert result.seeded == 3
    assert control.events.count("scope_reconcile") == 1


def test_a_dead_lettering_wave_still_reconciles_the_scope_it_changed(tmp_path):
    pipeline, control, _generic = _pipeline_with_saved_generic_pages(
        tmp_path, ["9", "12", "13"], broken=("12",)
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings("current"),
    )
    assert result.dead_lettered == 1

    # Page 9 seeded before the wave failed; leaving its scope unreconciled
    # would park the target it created until some later run swept the frontier.
    assert control.events.count("scope_reconcile") == 1


def test_generic_cohort_stops_at_the_configured_size(tmp_path):
    pipeline, control, generic = _pipeline_with_saved_generic_pages(
        tmp_path, ["9", "12", "13", "14", "15"]
    )
    pipeline.batch_persist_matches = 2

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=replace(_settings("current"), shard_size=5),
    )

    assert generic.batch_sizes == [2, 2, 1]
    assert result.parsed == 5


def _reparse_case(tmp_path, monkeypatch, competition_ids, group_pages=10):
    pipeline, control, generic = _pipeline_with_saved_generic_pages(
        tmp_path, competition_ids
    )
    # Real sampling path: re-parse must not spend a lone sample write.
    del pipeline._process_prepared_observations
    pipeline.batch_persist_matches = 2
    monkeypatch.setattr(
        pipeline_module, "FBREF_REPARSE_GROUP_PAGES", group_pages
    )
    control.run = {
        **control.run,
        "run_type": "replay",
        "status": "running",
        "request_limit": 0,
        "byte_limit": 0,
        "metadata": {"execution_mode": "version_reparse"},
    }
    source_run_id = str(uuid.uuid4())
    for item in control.fetches:
        item.update(run_id=source_run_id, source_run_type="backfill")
    return pipeline, control, generic, source_run_id


def _replay_settings():
    return replace(_settings("replay"), request_limit=0, byte_limit=0)


def test_version_reparse_writes_one_group_offline_with_source_identity(
    tmp_path, monkeypatch
):
    """#1332: a whole selection is one write; identity is the fetching run's."""

    pipeline, control, generic, source_run_id = _reparse_case(
        tmp_path, monkeypatch, ["9", "12", "13", "14", "15"]
    )
    stateful = []
    pipeline._apply_stateful_effects = (
        lambda stateful_run_id, _html, _record, *, run_type, historical: (
            stateful.append((stateful_run_id, run_type, historical)) or (0, 0)
        )
    )

    result = pipeline.reparse_version_lag_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_replay_settings(),
        # A deadline shrinks recovery groups to 4 pages; not re-parse groups.
        deadline=time.monotonic() + 3600,
    )

    assert control.reparse_limits == [10]
    assert generic.batch_sizes == [5]
    assert result.claimed == result.parsed == 5
    assert set(stateful) == {(source_run_id, "backfill", True)}


def test_version_reparse_group_still_splits_at_the_cell_cap(
    tmp_path, monkeypatch
):
    pipeline, _control, generic, _source = _reparse_case(
        tmp_path, monkeypatch, ["9", "12", "13", "14"]
    )
    cells = pipeline._generic_item_cells
    pipeline._generic_item_cells = lambda item: max(cells(item), 1)
    pipeline.batch_persist_max_cells = 2

    result = pipeline.reparse_version_lag_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_replay_settings(),
    )

    assert result.parsed == 4
    assert len(generic.batch_sizes) > 1
    assert max(generic.batch_sizes) < 4


@pytest.mark.parametrize(
    ("settings", "kwargs", "metadata", "error"),
    [
        (_settings("current"), {}, "version_reparse", "sourceless_replay"),
        (
            _replay_settings(),
            {"source_run_id": "11111111-1111-4111-8111-111111111111"},
            "version_reparse", "sourceless_replay",
        ),
        (
            _replay_settings(), {"_recover_cross_run": True},
            "version_reparse", "sourceless_replay",
        ),
        (_replay_settings(), {}, "replay", "run_profile_invalid"),
    ],
)
def test_version_reparse_rejects_every_other_selector_and_profile(
    tmp_path, monkeypatch, settings, kwargs, metadata, error
):
    pipeline, control, generic, _source = _reparse_case(
        tmp_path, monkeypatch, ["9"]
    )
    control.run["metadata"] = {"execution_mode": metadata}

    with pytest.raises(ParseWaveError, match=error):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["competition"],
            settings=settings,
            _reparse_lag=True,
            **kwargs,
        )

    assert control.reparse_limits == []
    assert generic.batch_sizes == []


def test_generic_batch_failure_reuses_claims_and_raw_without_network(tmp_path):
    pipeline, control, generic = _pipeline_with_saved_generic_pages(
        tmp_path, ["9", "12"]
    )
    generic.batch_error = RuntimeError("commit reset")
    load_calls = 0
    original_load = pipeline.raw_store.load_fetch_html

    def counted_load(logical_refresh_id):
        nonlocal load_calls
        load_calls += 1
        return original_load(logical_refresh_id)

    pipeline.raw_store.load_fetch_html = counted_load

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings("current"),
    )

    # The cohort write failed, so each page is written on its own -- on the
    # same lease and the same raw, without a second load or any network.
    assert result.claimed == result.parsed == 2
    assert load_calls == 2
    assert len(generic.pages) == 2
    assert all(
        row["status"] == "succeeded" for row in control.observations.values()
    )


def test_page_with_parser_errors_never_joins_a_cohort(tmp_path):
    """The batch writer rejects a cohort holding parser errors outright."""

    pipeline, control, generic = _pipeline_with_saved_generic_pages(
        tmp_path, ["9", "12", "13"], broken=("12",)
    )

    # The broken page fails discovery, which now retires that one target --
    # as before cohorting, what matters here is that it was written on its own.
    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings("current"),
    )
    assert result.dead_lettered == 1

    # 9 flushes when the broken page arrives, 12 goes through the single-page
    # path (so it never appears as a cohort), 13 follows on its own.
    assert generic.batch_sizes == [1, 1]
    assert len(generic.pages) == 3


def test_current_history_parse_uses_exact_source_season_and_opaque_ids(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {
            "source_section": "Domestic Leagues",
            "last_season": "Spring Edition",
            "last_season_url": (
                "https://fbref.com/en/comps/9/spring/source-owned-current"
            ),
        },
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url="https://fbref.com/en/comps/9/history/x",
        source_ids={"competition_id": "9"},
    ))
    html = """
    <table id="seasons"><tbody>
      <tr><th data-stat="season"><a href="/en/comps/9/spring/source-owned-current">Spring Edition</a></th></tr>
      <tr><th data-stat="season"><a href="/en/comps/9/2024-2025/source-owned-old">2024-2025</a></th></tr>
    </tbody></table>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    pipeline = FBrefPipeline(
        control, raw, generic_writer=FakeWriter(), fetcher_factory=lambda *_: None
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings("current"),
    )

    season_targets = [
        row for row in control.frontier.values()
        if row["page_kind"] == "season"
    ]
    assert result.seeded == 1
    assert len(season_targets) == 1
    assert season_targets[0]["source_ids"]["season_id"] == "spring"
    assert season_targets[0]["canonical_url"].endswith(
        "/spring/source-owned-current"
    )
    assert {entry.is_current for entry in control.seasons} == {True, False}


def test_advertised_current_missing_from_history_is_installed_from_exact_href(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    advertised_url = "https://fbref.com/en/comps/6/WCQ----UEFA-M-Stats"
    index_evidence = _fake_current_season_index(
        "6", "2026", advertised_url
    )
    control.registry["6"] = {
        "competition_id": "6",
        "canonical_url": "https://fbref.com/en/comps/6/history/x",
        "name": "FIFA World Cup Qualification — UEFA",
        "gender": "male",
        "classification": "other:national_team",
        "metadata": {
            "source_section": "National Team Qualification",
            "last_season": "2026",
            "last_season_url": advertised_url,
            "advertised_current_season_id": "2026",
            "current_season_index": index_evidence,
        },
        "last_snapshot_id": index_evidence["snapshot_id"],
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url="https://fbref.com/en/comps/6/history/x",
        source_ids={"competition_id": "6"},
    ))
    html = """
    <table id="seasons"><tbody>
      <tr><th data-stat="season"><a
        href="/en/comps/6/2022/2022-WCQ----UEFA-M-Stats"
      >2022 FIFA World Cup Qualification — UEFA</a></th></tr>
      <tr><th data-stat="season"><a
        href="/en/comps/6/2018/2018-WCQ----UEFA-M-Stats"
      >2018 FIFA World Cup Qualification — UEFA</a></th></tr>
    </tbody></table>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]

    result = FBrefPipeline(
        control, raw, generic_writer=FakeWriter()
    ).parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings("current"),
    )

    current = [entry for entry in control.seasons if entry.is_current]
    season_targets = [
        row for row in control.frontier.values()
        if row["page_kind"] == "season"
    ]
    assert result.seeded == 1
    assert [(entry.season_id, entry.canonical_url) for entry in current] == [(
        "2026", "https://fbref.com/en/comps/6/WCQ----UEFA-M-Stats"
    )]
    assert [row["source_ids"]["season_id"] for row in season_targets] == [
        "2026"
    ]
    assert {
        entry.season_id for entry in control.seasons if not entry.is_current
    } == {"2018", "2022"}
    history_snapshot = control.snapshots[-1]
    install = history_snapshot["metadata"]["current_season_install"]
    assert install["index"] == control.registry["6"]["metadata"][
        "current_season_index"
    ]
    assert install["history_raw"]["manifest_key"] == raw.fetch_manifest_key(
        record.logical_refresh_id
    )
    assert install["history_raw"]["attempt_id"] == record.attempt_id
    assert install["history_raw"]["content_hash"] == record.content_hash
    assert all(
        entry.metadata["current_season_install"] == install
        for entry in control.seasons
    )
    assert all(
        edge["metadata"]["current_season_install"] == install
        for edge in control.provenance
        if edge["parent_target_id"] == record.target_id
    )


def test_comp678_installs_advertised_2024_when_history_starts_at_2021(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    advertised_url = (
        "https://fbref.com/en/comps/678/UEFA-Euro-qualification-Stats"
    )
    index_evidence = _fake_current_season_index(
        "678", "2024", advertised_url
    )
    control.registry["678"] = {
        "competition_id": "678",
        "canonical_url": "https://fbref.com/en/comps/678/history/x",
        "name": "UEFA European Championship Qualifying",
        "gender": "male",
        "classification": "other:national_team",
        "metadata": {
            "source_section": "National Team Qualification",
            "last_season": "2024",
            "last_season_url": advertised_url,
            "advertised_current_season_id": "2024",
            "current_season_index": index_evidence,
        },
        "last_snapshot_id": index_evidence["snapshot_id"],
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url="https://fbref.com/en/comps/678/history/x",
        source_ids={"competition_id": "678"},
    ))
    html = """
    <table id="seasons"><tbody>
      <tr><th data-stat="season"><a
        href="/en/comps/678/2021/2021-UEFA-Euro-qualification-Stats"
      >2021 UEFA Euro Qualification</a></th></tr>
      <tr><th data-stat="season"><a
        href="/en/comps/678/2016/2016-UEFA-Euro-qualification-Stats"
      >2016 UEFA Euro Qualification</a></th></tr>
    </tbody></table>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]

    result = FBrefPipeline(
        control, raw, generic_writer=FakeWriter()
    ).parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings("current"),
    )

    assert result.seeded == 1
    assert [
        (entry.season_id, entry.canonical_url)
        for entry in control.seasons if entry.is_current
    ] == [("2024", advertised_url)]
    assert [
        row["source_ids"]["season_id"]
        for row in control.frontier.values()
        if row["page_kind"] == "season"
    ] == ["2024"]
    assert {
        entry.season_id for entry in control.seasons if not entry.is_current
    } == {"2016", "2021"}


def test_same_history_with_new_index_gets_new_snapshot_and_reverts_old_current(
    tmp_path,
):
    raw = _raw_store(tmp_path)

    class ReconcilingControl(FakeControl):
        def reconcile_seasons(self, snapshot_id, competition_id, entries):
            self.seasons = [
                entry for entry in self.seasons
                if entry.competition_id != competition_id
            ] + list(entries)
            return {}

    control = ReconcilingControl(raw)
    history_url = "https://fbref.com/en/comps/6/history/x"
    advertised_url = "https://fbref.com/en/comps/6/WCQ----UEFA-M-Stats"
    index_v1 = _fake_current_season_index("6", "2026", advertised_url)
    control.registry["6"] = {
        "competition_id": "6",
        "canonical_url": history_url,
        "name": "FIFA World Cup Qualification — UEFA",
        "gender": "male",
        "classification": "other:national_team",
        "metadata": {
            "last_season": "2026",
            "last_season_url": advertised_url,
            "advertised_current_season_id": "2026",
            "current_season_index": index_v1,
        },
        "last_snapshot_id": index_v1["snapshot_id"],
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url=history_url,
        source_ids={"competition_id": "6"},
    ))
    html = """
    <table id="seasons"><tbody><tr><th data-stat="season"><a
      href="/en/comps/6/2022/2022-WCQ----UEFA-M-Stats"
    >2022 FIFA World Cup Qualification — UEFA</a></th></tr></tbody></table>
    """
    _, record = _commit_for_parse(raw, target, html)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    run_id = str(uuid.uuid4())

    pipeline._parse_competition(run_id, html, record, run_type="backfill")
    first_snapshot = control.snapshots[-1]["snapshot_id"]
    first_relations = {
        edge["relation"]
        for edge in control.provenance
        if edge["parent_target_id"] == record.target_id
    }
    assert first_relations == {
        f"page_link:season:install:{first_snapshot}"
    }
    assert [
        entry.season_id for entry in control.seasons if entry.is_current
    ] == ["2026"]

    index_v2 = {
        **_fake_current_season_index("6", "2030", advertised_url),
        "snapshot_id": str(uuid.uuid4()),
        "content_hash": "index-content-v2",
    }
    index_v2["raw"]["content_hash"] = "index-content-v2"
    control.registry["6"]["metadata"].update({
        "last_season": "2030",
        "advertised_current_season_id": "2030",
        "current_season_index": index_v2,
    })
    control.registry["6"]["last_snapshot_id"] = index_v2["snapshot_id"]

    pipeline._parse_competition(run_id, html, record, run_type="backfill")

    second_snapshot = control.snapshots[-1]["snapshot_id"]
    assert second_snapshot != first_snapshot
    assert {
        edge["relation"]
        for edge in control.provenance
        if edge["parent_target_id"] == record.target_id
    } == {
        f"page_link:season:install:{first_snapshot}",
        f"page_link:season:install:{second_snapshot}",
    }
    assert [
        entry.season_id for entry in control.seasons if entry.is_current
    ] == ["2030"]
    assert "2026" not in {entry.season_id for entry in control.seasons}

    control.registry["6"]["metadata"].update({
        "last_season": "2026",
        "advertised_current_season_id": "2026",
        "current_season_index": index_v1,
    })
    control.registry["6"]["last_snapshot_id"] = index_v1["snapshot_id"]

    pipeline._parse_competition(run_id, html, record, run_type="backfill")

    assert control.snapshots[-1]["snapshot_id"] == first_snapshot
    assert [
        entry.season_id for entry in control.seasons if entry.is_current
    ] == ["2026"]
    assert "2030" not in {entry.season_id for entry in control.seasons}
    assert len([
        edge for edge in control.provenance
        if edge["parent_target_id"] == record.target_id
    ]) == 2


def test_advertised_current_mismatch_without_href_dead_letters_the_target(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["6"] = {
        "competition_id": "6",
        "canonical_url": "https://fbref.com/en/comps/6/history/x",
        "name": "FIFA World Cup Qualification — UEFA",
        "gender": "male",
        "classification": "other:national_team",
        "metadata": {"last_season": "2026"},
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url="https://fbref.com/en/comps/6/history/x",
        source_ids={"competition_id": "6"},
    ))
    html = """
    <table id="seasons"><tbody><tr><th data-stat="season"><a
      href="/en/comps/6/2022/2022-WCQ----UEFA-M-Stats"
    >2022 FIFA World Cup Qualification — UEFA</a></th></tr></tbody></table>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]

    # Fail-closed is still fail-closed for the target: incomplete evidence
    # never seeds a season.  Only the blast radius changed -- the target is
    # retired and the wave carries on (#1317).
    result = FBrefPipeline(
        control, raw, generic_writer=FakeWriter()
    ).parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings("current"),
    )

    assert result.failures == []
    assert result.dead_lettered == 1
    assert control.frontier[record.target_id]["state"] == "quarantined"
    assert (
        "advertised current season evidence is incomplete"
        in control.frontier[record.target_id]["last_error_message"]
    )
    assert control.seasons == []


def test_advertised_current_href_without_label_fails_closed():
    competition = CompetitionRef(
        comp_id="6",
        name="FIFA World Cup Qualification — UEFA",
        format=CompetitionFormat.OTHER,
        participants=ParticipantType.NATIONAL_TEAM,
        gender=CompetitionGender.MALE,
        source_section="National Team Qualification",
        country=None,
        governing_body=None,
        tier=None,
        first_season="1998",
        last_season=None,
        history_url="https://fbref.com/en/comps/6/history/x",
        last_season_url="https://fbref.com/en/comps/6/WCQ----UEFA-M-Stats",
    )
    old = SeasonRef(
        comp_id="6",
        season_id="2022",
        label="2022 FIFA World Cup Qualification — UEFA",
        calendar_type=CalendarType.TOURNAMENT,
        season_url=(
            "https://fbref.com/en/comps/6/2022/"
            "2022-WCQ----UEFA-M-Stats"
        ),
    )

    with pytest.raises(
        ParseWaveError,
        match="advertised current season evidence is incomplete",
    ):
        pipeline_module._resolve_current_season_install(
            competition,
            [old],
            [],
        )


def test_current_season_resolver_keeps_direct_match_type_contract():
    direct_matches = get_type_hints(
        pipeline_module._resolve_current_season_install
    )["direct_matches"]

    assert get_args(direct_matches) == (MatchRef,)


def _seasonless_alias_competition_664() -> CompetitionRef:
    return CompetitionRef(
        comp_id="664",
        name="AFC Asian Cup",
        format=CompetitionFormat.CUP,
        participants=ParticipantType.NATIONAL_TEAM,
        gender=CompetitionGender.MALE,
        source_section="International Cups",
        country=None,
        governing_body="AFC",
        tier=None,
        first_season="1956",
        last_season="2024",
        history_url=(
            "https://fbref.com/en/comps/664/history/AFC-Asian-Cup-Seasons"
        ),
        last_season_url=(
            "https://fbref.com/en/comps/664/AFC-Asian-Cup-Stats"
        ),
    )


def test_resolve_current_season_uses_unique_advertised_url_before_label_id():
    season_url = "https://fbref.com/en/comps/664/AFC-Asian-Cup-Stats"
    history = [SeasonRef(
        comp_id="664",
        season_id="2023",
        label="2023",
        calendar_type=CalendarType.TOURNAMENT,
        season_url=season_url,
    )]

    seasons, current_id = pipeline_module._resolve_current_season_install(
        _seasonless_alias_competition_664(),
        history,
        [],
    )

    assert current_id == "2023"
    assert [(row.season_id, row.season_url) for row in seasons] == [
        ("2023", season_url)
    ]


def test_resolve_current_season_refuses_ambiguous_advertised_url():
    season_url = "https://fbref.com/en/comps/664/AFC-Asian-Cup-Stats"
    history = [
        SeasonRef(
            comp_id="664",
            season_id=season_id,
            label=season_id,
            calendar_type=CalendarType.TOURNAMENT,
            season_url=season_url,
        )
        for season_id in ("2023", "2019")
    ]

    with pytest.raises(
        ParseWaveError,
        match="advertised current URL matches multiple history seasons",
    ):
        pipeline_module._resolve_current_season_install(
            _seasonless_alias_competition_664(),
            history,
            [],
        )


def test_advertised_current_source_id_prevents_duplicate_long_label(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    advertised_url = (
        "https://fbref.com/en/comps/255/2026/"
        "2026-FIFA-World-Cup-Qualification-Stats"
    )
    index_evidence = _fake_current_season_index(
        "255", "2026", advertised_url
    )
    control.registry["255"] = {
        "competition_id": "255",
        "canonical_url": "https://fbref.com/en/comps/255/history/x",
        "name": "FIFA World Cup Qualification — Inter-confederation play-offs",
        "gender": "male",
        "classification": "cup:national_team",
        "metadata": {
            "last_season": "2026",
            "last_season_url": advertised_url,
            "advertised_current_season_id": "2026",
            "current_season_index": index_evidence,
        },
        "last_snapshot_id": index_evidence["snapshot_id"],
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url="https://fbref.com/en/comps/255/history/x",
        source_ids={"competition_id": "255"},
    ))
    html = """
    <html><body><main><div class="content_grid"><a
      href="/en/comps/255/2026/2026-FIFA-World-Cup-Qualification-Stats"
    >2026 FIFA World Cup Qualification — Inter-confederation play-offs</a>
    </div></main></body></html>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]

    FBrefPipeline(control, raw, generic_writer=FakeWriter()).parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings("current"),
    )

    assert [(entry.season_id, entry.is_current) for entry in control.seasons] == [
        ("2026", True)
    ]


def test_advertised_current_href_wins_when_history_only_has_direct_match():
    advertised_url = "https://fbref.com/en/comps/602/Super-Cup-Stats"
    competition = CompetitionRef(
        comp_id="602",
        name="Super Cup",
        format=CompetitionFormat.CUP,
        participants=ParticipantType.CLUB,
        gender=CompetitionGender.MALE,
        source_section="Domestic Cups",
        country="England",
        governing_body=None,
        tier=None,
        first_season="1908",
        last_season="2026",
        history_url="https://fbref.com/en/comps/602/history/Super-Cup-Seasons",
        last_season_url=advertised_url,
    )
    direct_match = MatchRef(
        match_id="abcdef12",
        comp_id="602",
        season_id="2026",
        canonical_url="https://fbref.com/en/matches/abcdef12",
    )

    seasons, current = pipeline_module._resolve_current_season_install(
        competition,
        [],
        [direct_match],
    )

    assert current == "2026"
    assert [(season.season_id, season.season_url) for season in seasons] == [
        ("2026", advertised_url)
    ]


@pytest.mark.parametrize(
    "run_type",
    ["current", "backfill"],
)
def test_single_match_competition_inventories_current_and_backfill_targets(
    tmp_path, run_type,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["602"] = {
        "competition_id": "602",
        "canonical_url": "https://fbref.com/en/comps/602/history/x",
        "name": "Super Cup",
        "gender": "male",
        "classification": "cup:club",
        "metadata": {},
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url="https://fbref.com/en/comps/602/history/x",
        source_ids={"competition_id": "602"},
    ))
    html = """
    <table id="seasons"><tbody>
      <tr><th data-stat="season">
          <a href="/en/matches/abcdef12/Super-Cup-Final">2025</a>
        </th><td data-stat="champion">Winner</td></tr>
      <tr><th data-stat="season">
          <a href="/en/matches/98765432/Old-Super-Cup-Final">2024</a>
        </th><td data-stat="champion">Old winner</td></tr>
    </tbody></table>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings(run_type),
    )

    match_targets = [
        row for row in control.frontier.values()
        if row["page_kind"] == "match"
    ]
    assert result.seeded == 2
    assert len(match_targets) == 2
    by_match_id = {
        row["source_ids"]["match_id"]: row for row in match_targets
    }
    assert by_match_id["abcdef12"]["source_ids"] == {
        "competition_id": "602",
        "season_id": "2025",
        "match_id": "abcdef12",
    }
    assert by_match_id["abcdef12"]["refresh_policy"] == (
        "current_completed_once"
    )
    assert by_match_id["98765432"]["source_ids"] == {
        "competition_id": "602",
        "season_id": "2024",
        "match_id": "98765432",
    }
    assert by_match_id["98765432"]["refresh_policy"] == "historical_once"
    assert {entry.season_id for entry in control.seasons} == {"2024", "2025"}
    assert {
        entry.season_id for entry in control.seasons if entry.is_current
    } == {"2025"}
    assert all(
        entry.metadata.get("direct_match_only") is True
        for entry in control.seasons
    )


def test_seed_filter_applies_from_competition_and_discovery_paths(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="season",
        canonical_url=(
            "https://fbref.com/en/comps/9/2025-2026/"
            "2025-2026-Premier-League-Stats"
        ),
        source_ids={"competition_id": "9", "season_id": "2025-2026"},
    ))
    html = """
    <main id="content">
      <table id="results2025-20269_overall"><tr><td data-stat="team"
        ><a href="/en/squads/abcd1234/2025-2026/Team-Stats">Squad</a></td></tr></table>
      <a href="/en/comps/9/2025-2026/schedule/PL-Scores-and-Fixtures"
        >Scores &amp; Fixtures</a>
      <a href="/en/players/1234abcd/Player">Top scorer</a>
      <a href="/en/players/1234abcd/matchlogs/2025/summary/Slug">Logs</a>
      <a href="/en/squads/abcd1234/2025-2026/matchlogs/all_comps/misc/Logs"
        >Team logs</a>
      <a href="/en/squads/abcd1234/2025-2026/Team-Stats">Squad</a>
    </main>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.upsert_frontier_target(frontier_target(target, historical=False))
    control.frontier[record.target_id].update({
        "state": "fetched",
        "last_content_hash": record.content_hash,
    })
    control.fetches.append({
        "source_run_type": "current",
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    })
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=ContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )

    pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["season"],
        settings=_settings("current"),
    )

    children = {
        key: item for key, item in control.frontier.items()
        if key != record.target_id
    }
    assert sorted(item["page_kind"] for item in children.values()) == [
        "schedule",
        "squad",
    ]
    seeded_squad = next(
        item for item in children.values() if item["page_kind"] == "squad"
    )
    assert seeded_squad["canonical_url"].endswith("/2025-2026/Team-Stats")
    assert all(
        edge["metadata"]["child_page_kind"] in {"schedule", "squad"}
        for edge in control.provenance
    )
    name, parsed, kwargs = pipeline.typed_adapter.writer.calls[0]
    assert name == "season" and parsed["standings"].frame.team_id.tolist() == ["abcd1234"]
    assert kwargs["source_target_id"] == target.target_id
    manifest = next(row for row in control.manifests if row["dataset"] == "typed:standings")
    assert (manifest["availability"], manifest["persistence_status"], manifest["row_count"]) == ("available", "succeeded", 1)


@pytest.mark.parametrize("run_type", ["current", "replay"])
def test_standalone_standings_run_through_the_same_guard_and_manifest(tmp_path, run_type):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="standings",
        canonical_url="https://fbref.com/en/comps/9/2025-2026/standings/Premier-League-Standings",
        source_ids={"competition_id": "9", "season_id": "2025-2026"},
    ))
    html = """
    <main id="content"><table id="results2025-20269_overall"><tbody>
    <tr><td data-stat="team"><a href="/en/squads/abcd1234/Team-Stats">Team</a></td></tr>
    </tbody></table></main>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.upsert_frontier_target(frontier_target(target, historical=False))
    control.frontier[target.target_id].update(state="fetched", last_content_hash=record.content_hash)
    control.fetches = [{
        "source_run_type": "current", "target_id": target.target_id,
        "page_kind": "standings", "logical_refresh_id": refresh,
    }]
    typed = FakeTypedWriter()
    pipeline = FBrefPipeline(control, raw, generic_writer=ContractWriter(), typed_adapter=FakeTypedAdapter(typed))
    source_run_id = None
    if run_type == "replay":
        source_run_id = str(uuid.uuid4())
        control.get_run = lambda _: _accepted_replay_source(source_run_id)
    pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["standings"], settings=_settings(run_type), source_run_id=source_run_id,
    )
    [(name, parsed, kwargs)] = typed.calls
    assert name == "season" and parsed["standings"].frame.team_id.tolist() == ["abcd1234"]
    assert kwargs["source_target_id"] == target.target_id
    assert kwargs["context"].source_season_id == "2025-2026"
    manifests = [row for row in control.manifests if row["dataset"].startswith("typed:")]
    assert [row["dataset"] for row in manifests] == ["typed:standings", "typed:__complete__"]
    assert all(row["persistence_status"] == "succeeded" for row in manifests)


@pytest.mark.parametrize(
    ("run_type", "seeded_season", "season_policy"),
    [
        ("current", "2025", "weekly"),
        ("backfill", "2024", "historical_once"),
    ],
)
def test_competition_history_aggregates_seasons_and_direct_matches(
    tmp_path, run_type, seeded_season, season_policy
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["602"] = {
        "competition_id": "602",
        "canonical_url": "https://fbref.com/en/comps/602/history/x",
        "name": "Super Cup",
        "gender": "male",
        "classification": "cup:club",
        "metadata": {},
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url="https://fbref.com/en/comps/602/history/x",
        source_ids={"competition_id": "602"},
    ))
    html = """
    <table id="seasons"><tbody>
      <tr><th data-stat="season"><a
        href="/en/comps/602/2025/current">2025</a></th></tr>
      <tr><th data-stat="season"><a
        href="/en/comps/602/2024/old">2024</a></th></tr>
      <tr><th data-stat="season"><a
        href="/en/matches/abcdef12/Current-Final">2025</a></th></tr>
      <tr><th data-stat="season"><a
        href="/en/matches/98765432/Old-Final">2023</a></th></tr>
    </tbody></table>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings(run_type),
    )

    assert (result.seeded, result.skipped_ineligible) == (3, 0)
    assert control.eligible_competition_calls == 1
    assert len(control.frontier_batches) == 1
    targets, provenance = control.frontier_batches[0]
    assert len(targets) == len(provenance) == 3
    season_target = next(
        target for target in targets if target.page_kind == "season"
    )
    assert season_target.source_ids["season_id"] == seeded_season
    assert season_target.refresh_policy == season_policy
    match_policies = {
        target.source_ids["match_id"]: target.refresh_policy
        for target in targets if target.page_kind == "match"
    }
    assert match_policies == {
        "abcdef12": "current_completed_once",
        "98765432": "historical_once",
    }
    assert control.events.count("scope_reconcile") == 1
    assert control.events.index("frontier_batch:end") < control.events.index(
        "scope_reconcile"
    )


def test_card_grid_competition_passes_generic_then_semantic_contract(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["255"] = {
        "competition_id": "255",
        "canonical_url": "https://fbref.com/en/comps/255/history/x",
        "name": "Inter-confederation play-offs",
        "gender": "male",
        "classification": "cup:national_team",
        "metadata": {
            "last_season": "2026",
            "last_season_url": (
                "https://fbref.com/en/comps/255/2026/2026-Play-offs-Stats"
            ),
        },
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url="https://fbref.com/en/comps/255/history/x",
        source_ids={"competition_id": "255"},
    ))
    html = """
    <html><body><main><div class="content_grid">
      <a href="/en/comps/255/2026/2026-Play-offs-Stats">2026</a>
    </div></main></body></html>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    writer = ContractWriter()
    pipeline = FBrefPipeline(control, raw, generic_writer=writer)

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["competition"],
        settings=_settings("current"),
    )

    assert result.parsed == 1
    assert writer.pages[0][0].tables == ()
    seasons = [
        row for row in control.frontier.values()
        if row["page_kind"] == "season"
    ]
    assert len(seasons) == 1
    assert seasons[0]["source_ids"]["season_id"] == "2026"


def test_empty_semantic_table_reaches_pipeline_writer_without_contract_error(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="match",
        canonical_url="https://fbref.com/en/matches/abcdef12/source",
        source_ids={"match_id": "abcdef12"},
    ))
    _, record = _commit_for_parse(
        raw,
        target,
        """
        <table id="shots_all"><thead><tr>
          <th data-stat="player">Player</th>
        </tr></thead><tbody></tbody></table>
        """,
    )
    writer = ContractWriter()
    pipeline = FBrefPipeline(control, raw, generic_writer=writer)

    page = pipeline._persist_generic(str(uuid.uuid4()), """
        <table id="shots_all"><thead><tr>
          <th data-stat="player">Player</th>
        </tr></thead><tbody></tbody></table>
        """, record)

    assert page.errors == ()
    assert page.tables[0].availability.value == "empty"


def test_single_match_season_zero_table_shape_reaches_not_applicable_semantics(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["122"] = {
        "competition_id": "122",
        "canonical_url": "https://fbref.com/en/comps/122/history/x",
        "name": "UEFA Super Cup",
        "gender": "male",
        "classification": "cup:club",
        "metadata": {"last_season": "2013-2014"},
    }
    target = page_target_from_link(
        DiscoveredPageLink(
            page_kind="season",
            canonical_url=(
                "https://fbref.com/en/comps/122/2013-2014/2013-UEFA-Super-Cup-Stats"
            ),
            source_ids={
                "competition_id": "122",
                "season_id": "2013-2014",
            },
        )
    )
    html = """
    <div id="content"><h1>2013 UEFA Super Cup Stats</h1>
      <a href="/en/comps/122/history/UEFA-Super-Cup-Seasons">Seasons</a>
    </div>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    writer = ContractWriter()
    typed_writer = FakeTypedWriter()
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=writer,
        typed_adapter=FakeTypedAdapter(typed_writer),
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["season"],
        settings=_settings("current"),
    )

    assert result.parsed == 1
    assert writer.pages[0][0].errors == ()
    assert writer.pages[0][0].tables == ()
    assert len(typed_writer.calls) == 1


SEASON_STATS_KEEPERS_URL = (
    "https://fbref.com/en/comps/657/keepers/"
    "Africa-Cup-of-Nations-qualification-Stats"
)
# Byte-shape of the real capture that has been killing recover_raw_before_fetch
# since 16.09 (fbref:season_stats:657:2027:keepers, content_hash e9cfdc24…):
# a full 200 response for a stat route the edition has not populated yet.
TABLELESS_SEASON_STATS_HTML = """
<html><head>
  <link rel="canonical" href="{url}" />
  <meta property="og:url" content="{url}">
</head><body>
  <div id="meta"><h1>2027 Africa Cup of Nations qualification Goalkeeper Stats</h1></div>
</body></html>
""".format(url=SEASON_STATS_KEEPERS_URL)


def _keepers_season_stats_target():
    return page_target_from_link(
        DiscoveredPageLink(
            page_kind="season_stats",
            canonical_url=SEASON_STATS_KEEPERS_URL,
            source_ids={
                "competition_id": "657",
                "season_id": "2027",
                "stat_route": "keepers",
            },
        )
    )


def test_season_stats_zero_table_page_with_proven_identity_parses_empty(
    tmp_path,
):
    # Mirror of the season-page case above for the stat routes: both the
    # generic and the typed gate accept the page on the same evidence, so it
    # must not fall over on TypedBronzeError one step after clearing generic.
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = _keepers_season_stats_target()
    refresh, record = _commit_for_parse(
        raw, target, TABLELESS_SEASON_STATS_HTML
    )
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    writer = ContractWriter()
    typed_writer = FakeTypedWriter()
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=writer,
        typed_adapter=FakeTypedAdapter(typed_writer),
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["season_stats"],
        settings=_settings("current"),
    )

    assert result.parsed == 1
    assert result.failures == []
    assert writer.pages[0][0].errors == ()
    assert writer.pages[0][0].tables == ()
    assert len(typed_writer.calls) == 1
    assert control.frontier[record.target_id]["state"] == "fetched"


def test_zero_table_source_shell_is_dead_lettered_before_typed_promotion(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = page_target_from_link(
        DiscoveredPageLink(
            page_kind="season",
            canonical_url=(
                "https://fbref.com/en/comps/122/2013-2014/2013-UEFA-Super-Cup-Stats"
            ),
            source_ids={
                "competition_id": "122",
                "season_id": "2013-2014",
            },
        )
    )
    html = "<html><body><p>temporary source shell</p></body></html>"
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    generic_writer = ContractWriter()
    typed_writer = FakeTypedWriter()
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=generic_writer,
        typed_adapter=FakeTypedAdapter(typed_writer),
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["season"],
        settings=_settings("current"),
    )

    assert generic_writer.pages[0][0].tables == ()
    assert typed_writer.calls == []
    # A shell that cannot prove its own identity is still refused typed
    # promotion.  What changed (#1317) is who pays: the target is dead-lettered
    # and the wave finishes, instead of the whole lane dying on this one page.
    assert result.failures == []
    assert result.dead_lettered == 1
    quarantined = control.frontier[record.target_id]
    assert quarantined["state"] == "quarantined"
    assert quarantined["last_error_message"].startswith("dead_letter:")


def _redirected_season_wave(
    tmp_path, *, canonical_url, season_id, schedule_href, historical
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["11"] = {
        "competition_id": "11",
        "canonical_url": "https://fbref.com/en/comps/11/history/x",
        "name": "Serie A",
        "gender": "male",
        "classification": "league:domestic",
        "metadata": {},
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="season",
        canonical_url=canonical_url,
        source_ids={"competition_id": "11", "season_id": season_id},
    ))
    html = f"""
    <main id="content">
      <table id="results2026-2027111_overall"><tr><td>x</td></tr></table>
      <a href="{schedule_href}">Scores &amp; Fixtures</a>
    </main>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.upsert_frontier_target(
        frontier_target(target, historical=historical)
    )
    control.frontier[record.target_id].update({
        "state": "fetched",
        "last_content_hash": record.content_hash,
    })
    control.fetches.append({
        "source_run_type": "backfill" if historical else "current",
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    })
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=ContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )
    return control, pipeline, record


def test_archived_season_redirected_to_current_is_retired(tmp_path):
    control, pipeline, record = _redirected_season_wave(
        tmp_path,
        canonical_url=(
            "https://fbref.com/en/comps/11/2025-2026/"
            "2025-2026-Serie-A-M-Stats"
        ),
        season_id="2025-2026",
        schedule_href=(
            "/en/comps/11/schedule/Serie-A-M-Scores-and-Fixtures"
        ),
        historical=True,
    )

    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["season"],
        settings=_settings("backfill"),
    )

    assert result.failures == []
    assert result.contract_quarantined == 1
    rejected = control.frontier[record.target_id]
    assert rejected["state"] == "quarantined"
    assert rejected["last_error_class"] == "ParseContractQuarantined"
    assert rejected["last_error_message"] == "schedule_season_mismatch"


def test_historical_bare_season_redirected_to_current_is_retired(tmp_path):
    """Registry rollover must outrank a seasonless historical URL shape."""

    schedule_url = (
        "https://fbref.com/en/comps/11/schedule/"
        "Serie-A-M-Scores-and-Fixtures"
    )
    control, pipeline, record = _redirected_season_wave(
        tmp_path,
        canonical_url="https://fbref.com/en/comps/11/Serie-A-M-Stats",
        season_id="2025-2026",
        schedule_href=schedule_url,
        historical=True,
    )
    current_schedule = page_target_from_link(DiscoveredPageLink(
        page_kind="schedule",
        canonical_url=schedule_url,
        source_ids={"competition_id": "11", "season_id": "2026-2027"},
    ))
    control.upsert_frontier_target(
        frontier_target(current_schedule, historical=False)
    )
    original_upsert = control.upsert_frontier_target

    def reject_canonical_collision(target):
        for target_id, existing in control.frontier.items():
            if (
                target_id != target.target_id
                and existing.get("canonical_url") == target.canonical_url
            ):
                raise StateConflict(
                    f"Canonical URL already belongs to {target_id}"
                )
        return original_upsert(target)

    control.upsert_frontier_target = reject_canonical_collision

    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["season"],
        settings=_settings("backfill"),
    )

    assert result.failures == []
    assert result.contract_quarantined == 1
    rejected = control.frontier[record.target_id]
    assert rejected["state"] == "quarantined"
    assert rejected["last_error_message"] == "schedule_season_mismatch"


def test_current_season_mismatch_dead_letters_the_target(tmp_path):
    control, pipeline, record = _redirected_season_wave(
        tmp_path,
        canonical_url="https://fbref.com/en/comps/11/Serie-A-M-Stats",
        season_id="2026-2027",
        schedule_href=(
            "/en/comps/11/2025-2026/schedule/2025-2026-Serie-A-M-Scores-and-Fixtures"
        ),
        historical=False,
    )

    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["season"],
        settings=_settings("current"),
    )

    assert result.failures == []
    assert result.dead_lettered == 1
    assert control.frontier[record.target_id]["state"] == "quarantined"


def _schedule_less_season_wave(tmp_path):
    """Cohort of the production shape plus a healthy season page.

    A dead league's archived edition (NASL 2017) publishes squad tables but no
    Scores & Fixtures link at all, which no retry can change.
    """

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    for competition_id, name in (("76", "NASL"), ("122", "UEFA Super Cup")):
        control.registry[competition_id] = {
            "competition_id": competition_id,
            "canonical_url": (
                f"https://fbref.com/en/comps/{competition_id}/history/x"
            ),
            "name": name,
            "gender": "male",
            "classification": "cup:club",
            "metadata": {},
        }
    rejected = page_target_from_link(
        DiscoveredPageLink(
            page_kind="season",
            canonical_url="https://fbref.com/en/comps/76/2017/2017-NASL-Stats",
            source_ids={"competition_id": "76", "season_id": "2017"},
        )
    )
    healthy = page_target_from_link(
        DiscoveredPageLink(
            page_kind="season",
            canonical_url=(
                "https://fbref.com/en/comps/122/2013-2014/2013-UEFA-Super-Cup-Stats"
            ),
            source_ids={"competition_id": "122", "season_id": "2013-2014"},
        )
    )
    pages = [
        (rejected, """
        <div id="content"><h1>2017 NASL Stats</h1>
          <a href="/en/comps/76/history/NASL-Seasons">Seasons</a>
          <table id="stats_squads_standard_for">
            <thead><tr><th data-stat="team">Squad</th></tr></thead>
            <tbody><tr><td data-stat="team">New York Cosmos</td></tr></tbody>
          </table>
        </div>
        """),
        (healthy, """
        <div id="content"><h1>2013 UEFA Super Cup Stats</h1>
          <a href="/en/comps/122/history/UEFA-Super-Cup-Seasons">Seasons</a>
        </div>
        """),
    ]
    records = {}
    for target, html in pages:
        refresh, record = _commit_for_parse(raw, target, html)
        records[target.target_id] = record
        control.frontier[record.target_id] = {
            "target_id": record.target_id,
            "page_kind": record.page_kind,
            "source_ids": dict(record.source_ids),
            "state": "fetched",
            "last_content_hash": record.content_hash,
        }
        control.fetches.append({
            "target_id": record.target_id,
            "page_kind": record.page_kind,
            "logical_refresh_id": refresh,
        })
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=ContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )
    return control, pipeline, rejected.target_id, healthy.target_id


def test_schedule_less_season_page_is_retired_without_failing_its_cohort(
    tmp_path,
):
    control, pipeline, rejected_id, healthy_id = _schedule_less_season_wave(
        tmp_path
    )

    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["season"],
        settings=_settings("current"),
    )

    assert result.failures == []
    assert result.contract_quarantined == 1
    # The healthy sibling in the same cohort is not held hostage.
    assert result.parsed == 1
    assert control.frontier[healthy_id]["state"] == "fetched"
    rejected = control.frontier[rejected_id]
    assert rejected["state"] == "quarantined"
    assert rejected["last_error_class"] == "ParseContractQuarantined"
    assert rejected["last_error_message"] == "schedule_link_missing"
    assert rejected["next_fetch_at"] is None


def test_contract_quarantine_drops_the_target_from_the_recovery_cohort(
    tmp_path,
):
    control, pipeline, rejected_id, _ = _schedule_less_season_wave(tmp_path)

    first = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["season"],
        settings=_settings("current"),
    )
    second = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["season"],
        settings=_settings("current"),
    )

    assert first.cohort_size == 2
    # Without the retirement the same raw is re-selected by every later run,
    # which is what blocked the daily DAG behind three archived seasons.
    assert second.cohort_size == 0
    assert control.frontier[rejected_id]["state"] == "quarantined"


def test_retired_head_does_not_hide_later_run_fetch(tmp_path):
    control, pipeline, _, healthy_id = _schedule_less_season_wave(tmp_path)
    settings = replace(_settings("backfill"), shard_size=1)
    run_id = str(uuid.uuid4())

    first = pipeline.parse_wave(
        run_id, page_kinds=["season"], settings=settings
    )
    second = pipeline.parse_wave(
        run_id, page_kinds=["season"], settings=settings
    )

    assert first.contract_quarantined == 1
    assert second.cohort_size == 1
    assert second.parsed == 1
    assert any(
        key[0] == control.fetches[1]["logical_refresh_id"]
        and observed["status"] == "succeeded"
        for key, observed in control.observations.items()
    )
    assert control.frontier[healthy_id]["state"] == "fetched"


def test_unretired_contract_rejection_still_fails_the_wave(tmp_path):
    control, pipeline, rejected_id, _ = _schedule_less_season_wave(tmp_path)
    # A target that raced into a lease cannot be retired, and claiming progress
    # that did not shrink the cohort would spin the recovery drain forever.
    control.quarantine_contract_rejected_target = (
        lambda target_id, *, content_hash, reason: False
    )

    with pytest.raises(ParseWaveError, match="Season source contract failed"):
        pipeline.recover_unprocessed_wave(
            str(uuid.uuid4()),
            page_kinds=["season"],
            settings=_settings("current"),
        )

    assert control.frontier[rejected_id]["state"] == "fetched"


def test_schedule_less_page_without_source_identity_is_dead_lettered(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="season",
        canonical_url="https://fbref.com/en/comps/76/2017/2017-NASL-Stats",
        source_ids={"competition_id": "76", "season_id": "2017"},
    ))
    # Tables but no competition-history backlink: a truncated or challenged
    # capture looks exactly like this, and fresher bytes can still parse.
    html = """
    <div id="content"><h1>2017 NASL Stats</h1>
      <table id="stats_squads_standard_for">
        <thead><tr><th data-stat="team">Squad</th></tr></thead>
        <tbody><tr><td data-stat="team">New York Cosmos</td></tr></tbody>
      </table>
    </div>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=ContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )

    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["season"],
        settings=_settings("current"),
    )

    assert result.failures == []
    assert result.dead_lettered == 1
    quarantined = control.frontier[record.target_id]
    assert quarantined["state"] == "quarantined"
    assert quarantined["last_error_message"].startswith("dead_letter:")


def test_superseded_raw_of_a_rejecting_page_is_skipped_not_retired(tmp_path):
    control, pipeline, rejected_id, _ = _schedule_less_season_wave(tmp_path)
    # A newer fetch already replaced these bytes.  The content guard classifies
    # the observation as stale before the contract is ever consulted, so the
    # verdict is never formed against superseded evidence.
    control.frontier[rejected_id]["last_content_hash"] = "a" * 64

    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["season"],
        settings=_settings("current"),
    )

    assert result.failures == []
    assert result.contract_quarantined == 0
    assert result.stale_typed_observations_skipped == 1
    assert control.frontier[rejected_id]["state"] == "fetched"


def test_mass_contract_rejection_fails_the_wave_instead_of_shrinking_scope():
    from scrapers.fbref.pipeline import _is_mass_contract_rejection

    # A few unusable archived editions: routine, the wave carries on.
    assert not _is_mass_contract_rejection(
        WaveResult(cohort_size=25, contract_quarantined=3)
    )
    # Retirements dominate a live cohort: the source moved, not the pages.
    assert _is_mass_contract_rejection(
        WaveResult(cohort_size=25, contract_quarantined=25)
    )
    # Dominant but still small stays routine, so a short backlog can drain.
    assert not _is_mass_contract_rejection(
        WaveResult(cohort_size=5, contract_quarantined=5)
    )
    # Many retirements that do not dominate stay routine too.
    assert not _is_mass_contract_rejection(
        WaveResult(cohort_size=25, contract_quarantined=10)
    )
    # Both verdicts shrink the scope, so the guard weighs their sum: neither
    # counter alone crosses the threshold here, together they do.
    assert _is_mass_contract_rejection(
        WaveResult(cohort_size=10, contract_quarantined=3, dead_lettered=4)
    )
    assert not _is_mass_contract_rejection(
        WaveResult(cohort_size=25, contract_quarantined=3, dead_lettered=2)
    )


def test_wave_result_publishes_the_counter_the_recovery_drain_reads(tmp_path):
    # The drain reads this key off as_dict(); the DAG-side test mocks the dict,
    # so bind the name here.
    assert "contract_quarantined" in WaveResult().as_dict()
    assert "dead_lettered" in WaveResult().as_dict()


def test_non_contract_parse_failure_still_fails_the_whole_wave(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="season",
        canonical_url="https://fbref.com/en/comps/76/2017/2017-NASL-Stats",
        source_ids={"competition_id": "76", "season_id": "2017"},
    ))
    refresh, record = _commit_for_parse(raw, target, "<html></html>")
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": "fbref:season:76:9999",
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    pipeline = FBrefPipeline(control, raw, generic_writer=ContractWriter())

    with pytest.raises(ParseWaveError, match="target mismatch"):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["season"],
            settings=_settings("current"),
        )

    assert control.frontier[record.target_id]["state"] == "fetched"


class BronzePageContractWriter(FakeWriter):
    """Reject page.errors with the exact verdict the real writer raises."""

    def persist_page(self, page, **kwargs):
        if page.errors:
            raise GenericPersistenceError(
                f"Page {page.target_id} contained parser errors: {page.errors[:3]}"
            )
        return super().persist_page(page, **kwargs)


def _archive_shell(canonical_url, *, identity=True, body=""):
    """Reproduce the source's own table-free page, head and all.

    The real 1938 Austria response carries the identity triple this shape must
    prove: ``link rel=canonical``, ``og:url``, and an ``#meta`` heading.  With
    ``identity=False`` the same table-free body arrives as a bare shell -- what a
    foreign 200 page looks like.
    """

    head = (
        f'<link rel="canonical" href="{canonical_url}"/>'
        f'<meta property="og:url" content="{canonical_url}">'
        '<div id="meta"><h1><span>1938 Austria Stats</span></h1></div>'
        if identity
        else ""
    )
    return f'<html><head>{head}</head><body>{body}</body></html>'


def _tableless_squad_wave(tmp_path, *, historical, identity=True):
    """Cohort of the production shape plus a healthy squad page.

    FBref answers the 1938 Austria squad URL with a full 200 page carrying no
    table at all: the team withdrew from that World Cup, so the season has
    nothing to tabulate and no retry can change it.
    """

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    rejected = page_target_from_link(DiscoveredPageLink(
        page_kind="squad",
        canonical_url=(
            "https://fbref.com/en/squads/d5121f10/1938/Austria-Men-Stats"
        ),
        source_ids={"squad_id": "d5121f10", "season_id": "1938"},
    ))
    healthy = page_target_from_link(DiscoveredPageLink(
        page_kind="squad",
        canonical_url=(
            "https://fbref.com/en/squads/d5121f10/1954/Austria-Men-Stats"
        ),
        source_ids={"squad_id": "d5121f10", "season_id": "1954"},
    ))
    pages = [
        (rejected, _archive_shell(
            rejected.canonical_url,
            identity=identity,
            body=(
                "<div id=\"content\"><p>Round of 16 (June 4, 1938): "
                "Sweden advance to Quarter-finals.</p></div>"
            ),
        )),
        (healthy, """
        <div id="content"><h1>1954 Austria Men Stats</h1>
          <table id="stats_standard_combined">
            <thead><tr><th data-stat="player">Player</th></tr></thead>
            <tbody><tr><td data-stat="player">Ernst Ocwirk</td></tr></tbody>
          </table>
        </div>
        """),
    ]
    for target, html in pages:
        refresh, record = _commit_for_parse(raw, target, html)
        control.upsert_frontier_target(
            frontier_target(target, historical=historical)
        )
        control.frontier[record.target_id].update(
            state="fetched", last_content_hash=record.content_hash
        )
        control.fetches.append({
            "target_id": record.target_id,
            "page_kind": record.page_kind,
            "logical_refresh_id": refresh,
        })
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=BronzePageContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )
    return control, pipeline, rejected.target_id, healthy.target_id


def test_tableless_archived_squad_is_retired_without_failing_its_cohort(
    tmp_path,
):
    control, pipeline, rejected_id, healthy_id = _tableless_squad_wave(
        tmp_path, historical=True
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["squad"],
        settings=_settings("backfill"),
    )

    assert result.failures == []
    assert result.contract_quarantined == 1
    # One archived shell must not hold the rest of the campaign hostage: this
    # is what stopped the history lane on 2026-08-13.
    assert result.parsed == 1
    assert control.frontier[healthy_id]["state"] == "fetched"
    rejected = control.frontier[rejected_id]
    assert rejected["state"] == "quarantined"
    assert rejected["last_error_class"] == "ParseContractQuarantined"
    assert rejected["last_error_message"] == "page_contract:no_tables"
    assert rejected["next_fetch_at"] is None


def _malformed_archived_matchlog_wave(
    tmp_path,
    *,
    canonical_url=(
        "https://fbref.com/en/players//matchlogs/2016-2017/misc/Yan-Kaye-Match-Logs"
    ),
    season_id="2016-2017",
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="matchlog",
        canonical_url=canonical_url,
        source_ids={
            "player_id": "matchlogs",
            "matchlog_season_id": season_id,
            "matchlog_discriminator": f"{season_id}/misc",
        },
    ))
    refresh, record = _commit_for_parse(raw, target, "<html></html>")
    control.upsert_frontier_target(frontier_target(target, historical=True))
    control.frontier[record.target_id].update(
        state="fetched", last_content_hash=record.content_hash
    )
    control.fetches.append({
        "source_run_type": "backfill",
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    })
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=BronzePageContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )
    return control, pipeline, record


def test_malformed_archived_matchlog_is_retired_during_recovery(tmp_path):
    control, pipeline, record = _malformed_archived_matchlog_wave(tmp_path)

    first = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["matchlog"],
        settings=_settings("backfill"),
    )
    second = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["matchlog"],
        settings=_settings("backfill"),
    )

    assert first.failures == []
    assert first.contract_quarantined == 1
    assert second.cohort_size == 0
    rejected = control.frontier[record.target_id]
    assert rejected["state"] == "quarantined"
    assert rejected["last_error_class"] == "ParseContractQuarantined"
    assert rejected["last_error_message"] == "invalid_matchlog_route"


def test_exact_malformed_matchlog_is_dead_lettered_outside_recovery(tmp_path):
    control, pipeline, record = _malformed_archived_matchlog_wave(tmp_path)

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["matchlog"],
        settings=_settings("backfill"),
    )

    # Outside recovery the invalid-route exemption does not apply, so this is
    # not a contract quarantine -- it is the generic dead letter, which keeps
    # the reason and the review date in last_error_message.
    assert result.contract_quarantined == 0
    assert result.failures == []
    assert result.dead_lettered == 1
    quarantined = control.frontier[record.target_id]
    assert quarantined["state"] == "quarantined"
    assert quarantined["last_error_message"].startswith("dead_letter:")


def test_other_malformed_matchlog_is_dead_lettered_during_recovery(tmp_path):
    control, pipeline, record = _malformed_archived_matchlog_wave(
        tmp_path,
        canonical_url=(
            "https://fbref.com/en/players//matchlogs/2015-2016/misc/"
            "Other-Player-Match-Logs"
        ),
        season_id="2015-2016",
    )

    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["matchlog"],
        settings=_settings("backfill"),
    )

    assert result.contract_quarantined == 0
    assert result.failures == []
    assert result.dead_lettered == 1
    quarantined = control.frontier[record.target_id]
    assert quarantined["state"] == "quarantined"
    assert quarantined["last_error_message"].startswith("dead_letter:")


def test_tableless_live_squad_page_is_dead_lettered(tmp_path):
    control, pipeline, rejected_id, _ = _tableless_squad_wave(
        tmp_path, historical=False
    )

    # On a recurring target a table-free page is how source drift announces
    # itself: it still never passes as a valid page.  It is now dead-lettered
    # (reversible, budgeted, counted) instead of ending the wave (#1317).
    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["squad"],
        settings=_settings("current"),
    )

    assert result.contract_quarantined == 0
    assert result.failures == []
    assert result.dead_lettered == 1
    quarantined = control.frontier[rejected_id]
    assert quarantined["state"] == "quarantined"
    assert quarantined["last_error_message"].startswith("dead_letter:")


def test_parser_crash_on_an_archived_page_is_never_isolated(tmp_path):
    control, pipeline, rejected_id, _ = _tableless_squad_wave(
        tmp_path, historical=True
    )
    record = pipeline.raw_store.read_fetch_record(
        control.fetches[0]["logical_refresh_id"]
    )
    html, _ = pipeline.raw_store.load_fetch_html(
        control.fetches[0]["logical_refresh_id"]
    )
    crashed = PageDocument(
        target_id=rejected_id,
        page_kind="squad",
        content_hash=record.content_hash,
        parser_version=PAGE_DOCUMENT_VERSION,
        tables=(),
        errors=("content[0]:ValueError:broken colspan",),
    )

    # A table our own parser choked on is a bug of ours, not a source shape.
    assert pipeline._historical_contract_rejection(
        html, record, crashed
    ) is None


def test_tableless_shell_without_page_identity_is_dead_lettered(tmp_path):
    control, pipeline, rejected_id, _ = _tableless_squad_wave(
        tmp_path, historical=True, identity=False
    )

    # Absence of tables is still not evidence of an archived page, so this is
    # never the terminal contract quarantine.  The dead letter is reversible
    # and carries the reason, so fresher bytes can still be retried by hand.
    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["squad"],
        settings=_settings("backfill"),
    )

    assert result.contract_quarantined == 0
    assert result.failures == []
    assert result.dead_lettered == 1
    quarantined = control.frontier[rejected_id]
    assert quarantined["state"] == "quarantined"
    assert quarantined["last_error_message"].startswith("dead_letter:")


def test_tableless_archived_schedule_page_is_dead_lettered(tmp_path):
    """A spine page is retired too, and the run reports what it cost.

    A schedule page is the only source of its season's match targets, so this
    verdict costs the subtree until the target is returned by hand.  The price
    is bounded by the per-wave dead-letter budget and visible in the counter
    (решение 5 плана 21.09).
    """

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="schedule",
        canonical_url=(
            "https://fbref.com/en/comps/1/1938/schedule/1938-WC-Scores"
        ),
        source_ids={"competition_id": "1", "season_id": "1938"},
    ))
    refresh, record = _commit_for_parse(
        raw, target, _archive_shell(target.canonical_url, body="<p>1938</p>")
    )
    control.upsert_frontier_target(frontier_target(target, historical=True))
    control.frontier[record.target_id].update(
        state="fetched", last_content_hash=record.content_hash
    )
    control.fetches.append({
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    })
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=BronzePageContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["schedule"],
        settings=_settings("backfill"),
    )

    assert result.contract_quarantined == 0
    assert result.failures == []
    assert result.dead_lettered == 1
    quarantined = control.frontier[record.target_id]
    assert quarantined["state"] == "quarantined"
    assert quarantined["last_error_message"].startswith("dead_letter:")


def _tableless_single_target_wave(tmp_path, *, page_kind, canonical_url,
                                  source_ids):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = page_target_from_link(DiscoveredPageLink(
        page_kind=page_kind,
        canonical_url=canonical_url,
        source_ids=source_ids,
    ))
    refresh, record = _commit_for_parse(
        raw, target, _archive_shell(target.canonical_url, body="<p>x</p>")
    )
    control.upsert_frontier_target(frontier_target(target, historical=True))
    control.frontier[record.target_id].update(
        state="fetched", last_content_hash=record.content_hash
    )
    control.fetches.append({
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    })
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=BronzePageContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )
    return control, pipeline, record.target_id


def test_seasonless_squad_url_is_the_live_row_and_is_dead_lettered(tmp_path):
    """A club's undated page is the row the current-season lane refreshes.

    It is never the terminal contract quarantine, but it is dead-lettered like
    any other record that cannot be used, and returned by hand from there.
    """

    control, pipeline, target_id = _tableless_single_target_wave(
        tmp_path,
        page_kind="squad",
        canonical_url="https://fbref.com/en/squads/d5121f10/Austria-Men-Stats",
        source_ids={"squad_id": "d5121f10"},
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["squad"],
        settings=_settings("backfill"),
    )

    assert result.contract_quarantined == 0
    assert result.failures == []
    assert result.dead_lettered == 1
    quarantined = control.frontier[target_id]
    assert quarantined["state"] == "quarantined"
    assert quarantined["last_error_message"].startswith("dead_letter:")


def test_player_target_is_dead_lettered_by_the_archive(tmp_path):
    """One player row serves every season and both lanes.

    The archive never grants it the terminal contract quarantine; a dead
    letter is reversible, so the shared row can be brought back.
    """

    control, pipeline, target_id = _tableless_single_target_wave(
        tmp_path,
        page_kind="player",
        canonical_url=(
            "https://fbref.com/en/players/406c5597/all_comps/"
            "Naime-Said-Mchindra-Stats---All-Competitions"
        ),
        source_ids={"player_id": "406c5597"},
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["player"],
        settings=_settings("backfill"),
    )

    assert result.contract_quarantined == 0
    assert result.failures == []
    assert result.dead_lettered == 1
    quarantined = control.frontier[target_id]
    assert quarantined["state"] == "quarantined"
    assert quarantined["last_error_message"].startswith("dead_letter:")


def test_retired_target_leaves_the_cohort_of_its_own_run(tmp_path):
    control, pipeline, rejected_id, _ = _tableless_squad_wave(
        tmp_path, historical=True
    )
    run_id = str(uuid.uuid4())

    first = pipeline.parse_wave(
        run_id, page_kinds=["squad"], settings=_settings("backfill")
    )
    second = pipeline.parse_wave(
        run_id, page_kinds=["squad"], settings=_settings("backfill")
    )

    assert first.contract_quarantined == 1
    # Ordinary SQL selection excludes already-quarantined targets before LIMIT.
    # _without_retired_targets() remains the post-selection race fence when a
    # target is quarantined concurrently with selection.
    assert second.cohort_size == 0
    assert second.contract_quarantined == 0
    assert second.failures == []


def test_replay_may_still_reparse_a_retired_target(tmp_path):
    """A fixed parser reaches retired bytes; only the run's own cohort is guarded."""

    control, pipeline, rejected_id, _ = _tableless_squad_wave(
        tmp_path, historical=True
    )
    pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["squad"], settings=_settings("backfill")
    )
    assert control.frontier[rejected_id]["state"] == "quarantined"

    source_run_id = str(uuid.uuid4())
    control.get_run = lambda _: _accepted_replay_source(source_run_id)
    replay = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["squad"],
        source_run_id=source_run_id,
        settings=_settings("replay"),
    )

    assert replay.cohort_size == 1


def test_duplicate_display_label_selects_one_canonical_current_edition(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["612"] = {
        "competition_id": "612",
        "canonical_url": "https://fbref.com/en/comps/612/history/x",
        "name": "Supercoppa",
        "gender": "male",
        "classification": "cup:club",
        "metadata": {
            "last_season": "2025",
            "last_season_url": (
                "https://fbref.com/en/comps/612/2025/current"
            ),
        },
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url="https://fbref.com/en/comps/612/history/x",
        source_ids={"competition_id": "612"},
    ))
    html = """
    <table id="seasons"><tbody>
      <tr><th data-stat="season"><a href="/en/comps/612/2024-2025/old">2025</a></th></tr>
      <tr><th data-stat="season"><a href="/en/comps/612/2025/current">2025</a></th></tr>
    </tbody></table>
    """
    _, record = _commit_for_parse(raw, target, html)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    seeded, skipped = pipeline._parse_competition(
        str(uuid.uuid4()), html, record, run_type="current"
    )

    assert skipped == 0
    assert seeded == 1
    current = [entry for entry in control.seasons if entry.is_current]
    assert [entry.season_id for entry in current] == ["2025"]
    display_aliases = [
        alias for alias, _ in control.season_aliases.values()
        if alias.alias_kind == "label" and alias.alias == "2025"
    ]
    assert [alias.season_id for alias in display_aliases] == ["2025"]
    current_targets = [
        row for row in control.frontier.values()
        if row["page_kind"] == "season"
    ]
    assert len(current_targets) == 1
    assert current_targets[0]["source_ids"]["season_id"] == "2025"


@pytest.mark.parametrize(
    ("competition_id", "source_url", "observed_location"),
    [
        (
            "33",
            "https://fbref.com/en/comps/33/2-Bundesliga-Stats",
            "https://fbref.com/en/comps/33/2/",
        ),
        (
            "59",
            "https://fbref.com/en/comps/59/3-Liga-Stats",
            "https://fbref.com/en/comps/59/3/",
        ),
    ],
)
def test_registry_redirect_mapping_is_exact_and_preserves_season_identity(
    competition_id,
    source_url,
    observed_location,
):
    source = SeasonRef(
        comp_id=competition_id,
        season_id="2026-2027",
        label="2026-2027",
        calendar_type=CalendarType.SPLIT_YEAR,
        season_url=source_url,
    )

    installed = _season_with_registry_redirect(source)

    assert source.season_url == source_url
    assert installed.season_id == "2026-2027"
    assert observed_location.endswith("/")
    assert installed.season_url == observed_location.rstrip("/")
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="season",
        canonical_url=source_url,
        source_ids={
            "competition_id": competition_id,
            "season_id": "2026-2027",
        },
    ))
    assert target.target_id == (
        f"fbref:season:{competition_id}:2026-2027"
    )
    assert target.canonical_url == installed.season_url


@pytest.mark.parametrize(
    ("competition_id", "season_id", "source_url"),
    [
        (
            "33",
            "2025-2026",
            "https://fbref.com/en/comps/33/2-Bundesliga-Stats",
        ),
        (
            "33",
            "2026-2027",
            "https://fbref.com/en/comps/33/2026-2027/2-Bundesliga-Stats",
        ),
        (
            "59",
            "2027-2028",
            "https://fbref.com/en/comps/59/3-Liga-Stats",
        ),
        (
            "58",
            "2026-2027",
            "https://fbref.com/en/comps/58/3-Liga-Stats",
        ),
    ],
)
def test_registry_redirect_mapping_leaves_near_misses_unchanged(
    competition_id,
    season_id,
    source_url,
):
    source = SeasonRef(
        comp_id=competition_id,
        season_id=season_id,
        label=season_id,
        calendar_type=CalendarType.OPAQUE,
        season_url=source_url,
    )

    assert _season_with_registry_redirect(source) is source
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="season",
        canonical_url=source_url,
        source_ids={
            "competition_id": competition_id,
            "season_id": season_id,
        },
    ))
    assert target.canonical_url == source_url


@pytest.mark.parametrize(
    ("competition_id", "source_url", "observed_location"),
    [
        (
            "33",
            "/en/comps/33/2-Bundesliga-Stats",
            "https://fbref.com/en/comps/33/2/",
        ),
        (
            "59",
            "/en/comps/59/3-Liga-Stats",
            "https://fbref.com/en/comps/59/3/",
        ),
    ],
)
def test_redirect_alias_mapping_reaches_registry_and_frontier(
    tmp_path,
    competition_id,
    source_url,
    observed_location,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry[competition_id] = {
        "competition_id": competition_id,
        "canonical_url": (
            f"https://fbref.com/en/comps/{competition_id}/history/source"
        ),
        "name": "Redirected current season",
        "gender": "male",
        "classification": "league:club",
        "metadata": {
            "last_season": "2026-2027",
            "last_season_url": f"https://fbref.com{source_url}",
        },
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url=control.registry[competition_id]["canonical_url"],
        source_ids={"competition_id": competition_id},
    ))
    html = f"""
    <table id="seasons"><tbody><tr>
      <th data-stat="season"><a href="{source_url}">2026-2027</a></th>
    </tr></tbody></table>
    """
    _, record = _commit_for_parse(raw, target, html)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    seeded, skipped = pipeline._parse_competition(
        str(uuid.uuid4()), html, record, run_type="current"
    )

    target_id = f"fbref:season:{competition_id}:2026-2027"
    canonical_destination = observed_location.rstrip("/")
    assert (seeded, skipped) == (1, 0)
    assert [entry.canonical_url for entry in control.seasons] == [
        canonical_destination
    ]
    assert control.frontier[target_id]["canonical_url"] == canonical_destination


def test_non_conflicting_display_label_remains_resolvable(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {
            "last_season": "2025",
            "last_season_url": (
                "https://fbref.com/en/comps/9/2024-2025/x"
            ),
        },
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url="https://fbref.com/en/comps/9/history/x",
        source_ids={"competition_id": "9"},
    ))
    html = """
    <table id="seasons"><tbody>
      <tr><th data-stat="season"><a href="/en/comps/9/2024-2025/x">2025</a></th></tr>
    </tbody></table>
    """
    _, record = _commit_for_parse(raw, target, html)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    seeded, skipped = pipeline._parse_competition(
        str(uuid.uuid4()), html, record, run_type="current"
    )

    assert (seeded, skipped) == (1, 0)
    source_alias, _ = control.season_aliases[(
        "fbref", "9", "2024-2025"
    )]
    display_alias, _ = control.season_aliases[("fbref", "9", "2025")]
    assert source_alias.season_id == "2024-2025"
    assert source_alias.alias_kind == "source"
    assert display_alias.season_id == "2024-2025"
    assert display_alias.alias_kind == "label"


def test_source_season_ids_win_over_shifted_display_labels(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["719"] = {
        "competition_id": "719",
        "canonical_url": "https://fbref.com/en/comps/719/history/x",
        "name": "FIFA Club World Cup",
        "gender": "male",
        "classification": "cup:club",
        "metadata": {
            "last_season": "2025",
            "last_season_url": "https://fbref.com/en/comps/719/2025/x",
        },
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="competition",
        canonical_url="https://fbref.com/en/comps/719/history/x",
        source_ids={"competition_id": "719"},
    ))
    html = """
    <table id="seasons"><tbody>
      <tr><th data-stat="season"><a href="/en/comps/719/2019/x">2019</a></th></tr>
      <tr><th data-stat="season"><a href="/en/comps/719/2020/x">2021</a></th></tr>
      <tr><th data-stat="season"><a href="/en/comps/719/2021/x">2022</a></th></tr>
      <tr><th data-stat="season"><a href="/en/comps/719/2022/x">2023</a></th></tr>
      <tr><th data-stat="season"><a href="/en/comps/719/2023/x">2023</a></th></tr>
      <tr><th data-stat="season"><a href="/en/comps/719/2025/x">2025</a></th></tr>
    </tbody></table>
    """
    _, record = _commit_for_parse(raw, target, html)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    seeded, skipped = pipeline._parse_competition(
        str(uuid.uuid4()), html, record, run_type="current"
    )

    assert skipped == 0
    assert seeded == 1
    current = [entry for entry in control.seasons if entry.is_current]
    assert [entry.season_id for entry in current] == ["2025"]
    resolved = {
        alias.alias: alias.season_id
        for alias, _ in control.season_aliases.values()
    }
    assert resolved == {
        "2019": "2019",
        "2020": "2020",
        "2021": "2021",
        "2022": "2022",
        "2023": "2023",
        "2025": "2025",
    }
    alias_2021, _ = control.season_aliases[("fbref", "719", "2021")]
    alias_2022, _ = control.season_aliases[("fbref", "719", "2022")]
    assert alias_2021.alias_kind == "source"
    assert alias_2022.alias_kind == "source"
    assert not any(
        alias.alias_kind == "label" and alias.alias in {"2021", "2022"}
        for alias, _ in control.season_alias_calls
    )


def _strict_acceptance_summary(control, run_id):
    target_id = "fbref:competition_index:all"
    target_ids = [target_id]
    cohort_hash = hashlib.sha256(
        json.dumps(
            target_ids, ensure_ascii=True, separators=(",", ":")
        ).encode("ascii")
    ).hexdigest()
    raw_audit = {
        "schema_version": "fbref-raw-audit-anchor-v1",
        "status": "passed",
        "run_type": "current",
        "audited_control_run_id": run_id,
        "processing_control_run_id": run_id,
        "successful_attempt_count": 1,
        "audited_attempt_count": 1,
        "zero_delta_required": False,
    }
    cohort = {
        "schema_version": "fbref-acceptance-cohort-v1",
        "status": "frozen",
        "scope": "current",
        "cohort_size": 1,
        "cohort_sha256": cohort_hash,
        "target_ids": target_ids,
        "required_page_kinds": ["competition_index"],
        "required_routes": [],
        "coverage_slots": {"competition_index": target_id},
    }
    control.run.update(
        run_type="current",
        status="running",
        request_limit=100,
        byte_limit=50 * 1024 * 1024,
        requests_used=1,
        bytes_used=128,
        metadata={
            "execution_mode": "acceptance_nonpublishing",
            "acceptance_profile": True,
            "acceptance_scope": "current",
            "shard_size": 25,
            "publication_eligible": False,
            "bootstrap_only": False,
            "raw_audit": raw_audit,
            "acceptance_cohort": cohort,
        },
    )
    summary = control.get_run_summary(run_id)
    summary.update(
        control.run,
        target_counts={"succeeded": 1},
        dataset_validation_counts={"succeeded": 2, "skipped": 1},
        unvalidated_target_count=0,
        unprocessed_raw_count=0,
        budget_exceeded=False,
        traffic_totals={
            "network_attempts": 1,
            "warm_http_successes": 1,
            "warm_http_success_rate": 1.0,
            "unclassified_failures": 0,
            "unclassified_failure_rate": 0.0,
            "duplicate_fetch_violations": 0,
        },
        table_availability={
            "available": 1,
            "empty": 1,
            "restricted": 1,
            "not_applicable": 1,
        },
        cohort_page_kind_counts={"competition_index": 1},
        cohort_route_counts={"competition_index": 1},
        session_metrics={"max_bootstraps_per_session": 1},
    )
    control.acceptance_evidence = {
        "summary": summary,
        "targets": [
            {
                "target_id": target_id,
                "status": "succeeded",
                "page_kind": "competition_index",
                "source_ids": {"competition_index": "all"},
                "http_status": 200,
                "raw_manifest_key": "raw/manifest.json",
                "content_hash": "a" * 64,
                "evidence_class": None,
            }
        ],
        "datasets": [
            {
                "target_id": target_id,
                "dataset": "__page__",
                "availability": "empty",
                "parse_status": "succeeded",
                "persistence_status": "succeeded",
                "validation_status": "succeeded",
                "row_count": 0,
                "empty_reason": "verified_zero_table_page",
            }
        ],
    }
    return summary


def test_strict_acceptance_passes_explicit_absence_and_ignores_global_backlog(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.uuid4())
    summary = _strict_acceptance_summary(control, run_id)
    summary.update(
        unknown_gender_registry_count=99,
        female_downstream_targets=99,
        global_unprocessed_raw_sla_overdue_count=99,
        crawlable_frontier_scope_counts={"female_gender": 99},
        sentinel_coverage={},
    )
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    pipeline.validate_and_finish(run_id, acceptance=True)

    assert "bronze_acceptance_anchored" in control.events
    assert "finish:True" in control.events
    marker = control.run["metadata"]["bronze_acceptance"]
    assert marker["strict_gates"]["warm_http_success_rate"] == 1.0


@pytest.mark.parametrize(
    ("source_run_id", "network_attempts", "error"),
    [
        (None, 0, None),
        (None, 1, "replay_generated_proxy_traffic"),
        ("22222222-2222-4222-8222-222222222222", 0, "version_reparse_source_run_id_forbidden"),
    ],
)
def test_version_reparse_validates_without_a_source_run(
    tmp_path, source_run_id, network_attempts, error
):
    """#1332: no source run to check, but still zero network."""

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.uuid4())
    summary = _strict_acceptance_summary(control, run_id)
    summary.update(
        run_type="replay",
        request_limit=0,
        byte_limit=0,
        requests_used=0,
        bytes_used=0,
        target_counts={},
        metadata={"execution_mode": "version_reparse", "shard_size": 25},
        traffic_totals={**summary["traffic_totals"],
                        "network_attempts": network_attempts},
    )
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    if error is None:
        pipeline.validate_and_finish(run_id)
        assert "finish:True" in control.events
        return
    with pytest.raises(RunValidationError, match=error):
        pipeline.validate_and_finish(run_id, replay_source_run_id=source_run_id)
    assert "finish:True" not in control.events


@pytest.mark.parametrize(
    ("requests_used", "bytes_used"),
    [
        (4096, 128),
        (1, 2048 * 1024 * 1024),
    ],
)
def test_production_reaching_either_safety_circuit_fails_validation(
    tmp_path, requests_used, bytes_used
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.uuid4())
    summary = _strict_acceptance_summary(control, run_id)
    summary.update(
        run_type="current",
        request_limit=4096,
        byte_limit=2048 * 1024 * 1024,
        requests_used=requests_used,
        bytes_used=bytes_used,
    )
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(RunValidationError, match="production_safety_circuit_reached"):
        pipeline.validate_and_finish(run_id, publication_eligible=False)

    assert "finish:True" not in control.events


@pytest.mark.parametrize(
    ("mutation", "error"),
    [
        (
            lambda summary, evidence: summary.update(
                target_counts={"succeeded": 0, "skipped": 1}
            ),
            "cohort_targets_not_succeeded",
        ),
        (
            lambda summary, evidence: summary["traffic_totals"].update(
                warm_http_successes=0, warm_http_success_rate=0.0
            ),
            "warm_http_successes=0!=1",
        ),
        (
            lambda summary, evidence: summary["traffic_totals"].update(
                unclassified_failures=1
            ),
            "unclassified_failures=1",
        ),
        (
            lambda summary, evidence: summary["traffic_totals"].update(
                duplicate_fetch_violations=1
            ),
            "duplicate_fetch_violations=1",
        ),
        (
            lambda summary, evidence: summary.update(budget_exceeded=True),
            "budget_exceeded=true",
        ),
        (
            lambda summary, evidence: summary.update(
                table_availability={"unknown": 1}
            ),
            "unsafe_table_availability",
        ),
        (
            lambda summary, evidence: evidence["datasets"][0].update(
                empty_reason=None
            ),
            "acceptance_dataset_evidence_invalid",
        ),
    ],
)
def test_strict_acceptance_fails_closed_on_every_strict_gate(
    tmp_path, mutation, error
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.uuid4())
    summary = _strict_acceptance_summary(control, run_id)
    mutation(summary, control.acceptance_evidence)
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(RunValidationError, match=error):
        pipeline.validate_and_finish(run_id, acceptance=True)

    assert "bronze_acceptance_anchored" not in control.events
    assert "finish:True" not in control.events


def test_strict_acceptance_requires_generic_completion_for_each_target(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.uuid4())
    summary = _strict_acceptance_summary(control, run_id)
    second_target_id = "fbref:competition:9"
    target_ids = [
        "fbref:competition_index:all",
        second_target_id,
    ]
    cohort = summary["metadata"]["acceptance_cohort"]
    cohort.update(
        cohort_size=2,
        cohort_sha256=hashlib.sha256(
            json.dumps(
                target_ids, ensure_ascii=True, separators=(",", ":")
            ).encode("ascii")
        ).hexdigest(),
        target_ids=target_ids,
        required_page_kinds=["competition_index", "competition"],
        coverage_slots={
            "competition_index": target_ids[0],
            "competition": second_target_id,
        },
    )
    summary.update(
        target_counts={"succeeded": 2},
        cohort_page_kind_counts={
            "competition_index": 1,
            "competition": 1,
        },
        cohort_route_counts={"competition_index": 1, "competition": 1},
    )
    summary["metadata"]["raw_audit"].update(
        successful_attempt_count=2,
        audited_attempt_count=2,
    )
    summary["traffic_totals"].update(
        network_attempts=2,
        warm_http_successes=2,
    )
    control.acceptance_evidence["targets"].append(
        {
            "target_id": second_target_id,
            "status": "succeeded",
            "page_kind": "competition",
            "source_ids": {"competition_id": "9"},
            "http_status": 200,
            "raw_manifest_key": "raw/competition-manifest.json",
            "content_hash": "b" * 64,
            "evidence_class": None,
        }
    )
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(
        RunValidationError,
        match=f"acceptance_page_completion_missing={second_target_id}",
    ):
        pipeline.validate_and_finish(run_id, acceptance=True)

    assert "bronze_acceptance_anchored" not in control.events
    assert "finish:True" not in control.events


def test_strict_acceptance_rejects_stale_marker_without_typed_completion(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.uuid4())
    summary = _strict_acceptance_summary(control, run_id)
    target_id = "fbref:competition_index:all"
    cohort = summary["metadata"]["acceptance_cohort"]
    cohort.update(
        required_page_kinds=["schedule"],
        coverage_slots={"schedule": target_id},
    )
    summary.update(
        cohort_page_kind_counts={"schedule": 1},
        cohort_route_counts={"schedule": 1},
    )
    target = control.acceptance_evidence["targets"][0]
    target.update(
        page_kind="schedule",
        source_ids={"competition_id": "9", "season_id": "2025-2026"},
    )
    control.acceptance_evidence["datasets"].append(
        {
            "target_id": target_id,
            "dataset": "typed:__stale_observation__",
            "availability": "duplicate",
            "parse_status": "succeeded",
            "persistence_status": "skipped",
            "validation_status": "skipped",
            "row_count": 0,
            "empty_reason": None,
        }
    )
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(
        RunValidationError,
        match=f"acceptance_typed_completion_missing={target_id}",
    ):
        pipeline.validate_and_finish(run_id, acceptance=True)

    assert "bronze_acceptance_anchored" not in control.events
    assert "finish:True" not in control.events


def test_validation_fails_closed_on_partial_target_state(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.get_run_summary = lambda _, **__: {
        **control.run,
        "budget_exceeded": False,
        "target_counts": {"succeeded": 1, "retry": 1},
        "dataset_validation_counts": {"succeeded": 1},
    }
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(RunValidationError, match="incomplete_targets"):
        pipeline.validate_and_finish(str(uuid.uuid4()))
    assert "finish:False" not in control.events


def test_validation_treats_failed_targets_as_returned_to_queue(tmp_path):
    """Mirror of the wave gate for #1102: a terminally failed target is the
    frontier's problem now, not this run's — validation must not brand the
    resumed run incomplete over it. Traffic gates still police run quality."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    base_summary = control.get_run_summary(str(uuid.uuid4()))
    control.get_run_summary = lambda _, **__: {
        **base_summary,
        "target_counts": {"succeeded": 1, "failed": 1},
        "traffic_totals": {"warm_http_success_rate": 1.0},
    }
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    pipeline.validate_and_finish(str(uuid.uuid4()))

    assert "finish:True" in control.events


def test_a_quarantine_alongside_recorded_pages_still_finishes_green(tmp_path):
    """A retired page must not cost the run that collected everything else.

    A contract quarantine is a verdict about the SOURCE's published shape —
    the page will not become parseable by refetching it — so the pages the
    same wave did record are the run's real output.  Reddening the gate over
    it produced the 15-16.08 streaks of up to 12 red runs with work recorded,
    each one buying a fresh cooldown and a fresh paid bootstrap (backlog A4).

    The two halves are pinned separately elsewhere — the wave reports a
    quarantine without a failure, and validation tolerates a terminally failed
    target — but nothing tied them together at the gate, which is the level
    the driver actually reads.
    """

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    base_summary = control.get_run_summary(str(uuid.uuid4()))
    control.get_run_summary = lambda _, **__: {
        **base_summary,
        # The 15-16.08 shape exactly: a cohort that mostly landed, one target
        # retired by the source's own shape and one that terminally failed.
        "target_counts": {"succeeded": 24, "failed": 1},
        "traffic_totals": {"warm_http_success_rate": 1.0},
    }
    control.frontier["fbref:season:11:2025-2026"] = {
        "state": "retry",
        "last_content_hash": "deadbeef",
    }
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    assert control.quarantine_contract_rejected_target(
        "fbref:season:11:2025-2026",
        content_hash="deadbeef",
        reason="schedule_season_mismatch",
    )
    pipeline.validate_and_finish(str(uuid.uuid4()))

    assert (
        control.frontier["fbref:season:11:2025-2026"]["state"] == "quarantined"
    )
    assert "finish:True" in control.events


def test_lone_validate_clear_reanimates_before_finishing_green(tmp_path):
    """Clearing only the validate task never re-runs the waves; when the
    gates pass on a 'failed' run, validation itself must reanimate before
    finish_run, or the resume dies on StateConflict (#1102)."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.run["status"] = "failed"
    captured = {}

    def start_run(run_id, **kwargs):
        control.events.append("start_run")
        captured.update(kwargs)
        control.run["status"] = "running"

    control.start_run = start_run
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    pipeline.validate_and_finish(str(uuid.uuid4()))

    assert "start_run" in control.events
    assert "finish:True" in control.events
    # The run is finishing right now — reopened 'retry' targets would linger
    # in a succeeded run forever.
    assert captured == {"reopen_targets": False}


def test_run_live_waves_reanimates_a_failed_run_before_the_first_wave(
    tmp_path,
):
    """``airflow tasks clear -t run_live_waves`` re-runs only this task,
    never initialize_run, so the waves themselves must reanimate the aborted
    control run (#1102)."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.run["status"] = "failed"

    def start_run(run_id):
        control.events.append("start_run")
        control.run["status"] = "running"

    control.start_run = start_run
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    pipeline.fetch_wave = lambda *a, **k: WaveResult()
    pipeline.parse_wave = lambda *a, **k: WaveResult()

    pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="resume-live",
        page_kinds=["competition_index"],
        settings=_settings(),
    )

    assert "start_run" in control.events


def test_persistent_aborted_run_is_rejected_before_reanimation_or_fetch(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = PersistentFakeControl(raw)
    control.run["status"] = "failed"

    def reject_inexact(_run_id):
        control.events.append("persistent_preflight")
        raise StateConflict("aborted persistent session")

    control.assert_persistent_metering_reconciled = reject_inexact
    control.start_run = lambda _run_id: (_ for _ in ()).throw(
        AssertionError("an inexact persistent run must not be reanimated")
    )
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    pipeline.fetch_wave = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        AssertionError("an inexact persistent run must not fetch")
    )

    with pytest.raises(StateConflict, match="aborted persistent session"):
        pipeline.run_live_waves(
            str(uuid.uuid4()),
            worker_id="resume-persistent",
            page_kinds=["competition_index"],
            settings=_persistent_settings(),
        )

    assert control.events[-1] == "persistent_preflight"


def test_run_live_waves_does_not_touch_a_healthy_run(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.run["status"] = "running"

    def start_run(run_id):
        raise AssertionError("healthy runs must not be restarted mid-flight")

    control.start_run = start_run
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    pipeline.fetch_wave = lambda *a, **k: WaveResult()
    pipeline.parse_wave = lambda *a, **k: WaveResult()

    pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="resume-live",
        page_kinds=["competition_index"],
        settings=_settings(),
    )


def test_validation_accepts_complete_eligible_sentinel_coverage(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    pipeline.validate_and_finish(str(uuid.uuid4()))

    assert "finish:True" in control.events


def test_canary_validation_does_not_require_global_publication_freshness(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary["publication_scope_freshness"] = {
        "total_targets": 4,
        "fresh_targets": 0,
        "stale_targets": 4,
        "all_within_sla": False,
    }
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    pipeline.validate_and_finish(str(uuid.uuid4()), publication_eligible=False)

    assert "finish:True" in control.events


@pytest.mark.parametrize(
    ("mutation", "expected_error"),
    [
        ({"frontier_gender_total": 2, "frontier_gender_classified": 1}, "frontier_gender_classification_incomplete"),
        ({"unprocessed_raw_count": 2}, "unprocessed_raw_count=2"),
        (
            {"dataset_validation_counts": {"failed": 1}},
            "failed_dataset_manifests=1",
        ),
        ({"unvalidated_target_count": 1}, "unvalidated_target_count=1"),
        (
            {"lane_unprocessed_raw_sla_overdue_count": 2},
            "lane_unprocessed_raw_sla_overdue_count=2",
        ),
        (
            {"unknown_gender_registry_count": 1},
            "unknown_gender_registry_count=1",
        ),
        (
            {
                "crawlable_frontier_scope_counts": {
                    "eligible_male": 1,
                    "female_gender": 3,
                }
            },
            "crawlable_out_of_scope_targets",
        ),
    ],
)
def test_validation_enforces_production_scope_and_recovery_gates(
    tmp_path, mutation, expected_error,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary.update(mutation)
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(RunValidationError, match=expected_error):
        pipeline.validate_and_finish(str(uuid.uuid4()))

    assert "finish:False" not in control.events


@pytest.mark.parametrize(
    ("freshness_key", "label"),
    [
        ("current_scope_freshness", "current_scope"),
        ("publication_scope_freshness", "publication_scope"),
    ],
)
def test_validate_and_finish_reports_stale_scope_as_debt_not_error(
    tmp_path, freshness_key, label,
):
    # #1324: a stale frontier is scope debt, not this run's failure.
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary[freshness_key] = {
        "total_targets": 4,
        "fresh_targets": 3,
        "stale_targets": 1,
        "all_within_sla": False,
    }
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.validate_and_finish(str(uuid.uuid4()))

    assert result["warnings"] == {f"scope_debt:{label}_stale_targets": 1}
    assert "finish:True" in control.events


def test_validate_and_finish_still_fails_an_empty_publication_scope(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary["publication_scope_freshness"] = {
        "total_targets": 0,
        "stale_targets": 0,
        "all_within_sla": True,
    }
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(
        RunValidationError, match="publication_scope_freshness_empty"
    ):
        pipeline.validate_and_finish(str(uuid.uuid4()))

    assert "finish:True" not in control.events


def test_validation_reports_but_does_not_gate_other_lane_overdue_raw(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary.update({
        "unprocessed_raw_count": 0,
        "lane_unprocessed_raw_count": 0,
        "lane_unprocessed_raw_sla_overdue_count": 0,
        "global_unprocessed_raw_count": 3,
        "global_unprocessed_raw_sla_overdue_count": 3,
    })
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.validate_and_finish(str(uuid.uuid4()))

    assert result["global_unprocessed_raw_count"] == 3
    assert result["global_unprocessed_raw_sla_overdue_count"] == 3
    assert "finish:True" in control.events


def test_validation_fails_closed_without_lane_overdue_metric(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary.pop("lane_unprocessed_raw_sla_overdue_count")
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(
        RunValidationError,
        match="lane_unprocessed_raw_sla_overdue_count_missing",
    ):
        pipeline.validate_and_finish(str(uuid.uuid4()))

    assert "finish:True" not in control.events


def test_validation_rejects_a_browser_driven_page_by_page_session(tmp_path):
    """The invariant is one clearance per session, every page then riding the
    warm HTTP path: a regression that drove the browser per page shows one
    bootstrap attempt per page."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary["session_metrics"] = {"max_bootstraps_per_session": 25}
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(
        RunValidationError,
        match="browser_bootstrap_exceeded_per_session",
    ):
        pipeline.validate_and_finish(str(uuid.uuid4()))

    assert "finish:False" not in control.events


def test_validation_accepts_a_clearance_re_solved_on_a_fresh_proxy(tmp_path):
    """A stalled exit IP costs a second solve, which the run reserved and the
    transport bounds. Demanding a single attempt failed a production run whose
    only sin was surviving a bad proxy."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary["session_metrics"] = {"max_bootstraps_per_session": 2}
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    pipeline.validate_and_finish(str(uuid.uuid4()))

    assert "finish:True" in control.events


def test_validation_reconciles_persistent_meter_before_finishing(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary["metadata"] = {
        **dict(summary.get("metadata") or {}),
        "persistent_http_session": True,
    }
    control.get_run_summary = lambda _, **__: summary
    control.assert_persistent_metering_reconciled = (
        lambda run_id: control.events.append(f"persistent_reconciled:{run_id}")
    )
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    run_id = str(uuid.uuid4())

    pipeline.validate_and_finish(run_id)

    assert control.events.index(f"persistent_reconciled:{run_id}") < (
        control.events.index("finish:True")
    )


def _ordinary_validation_summary(control, **traffic):
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary.update(
        target_counts={"succeeded": 19},
        promotion_pending_match_count=0,
        traffic_totals={
            "network_attempts": 20,
            "warm_http_successes": 19,
            "warm_http_success_rate": 0.95,
            "unclassified_failures": 0,
            "unclassified_failure_rate": 0.0,
            "duplicate_fetch_violations": 0,
            **traffic,
        },
        session_metrics={"max_bootstraps_per_session": 1},
    )
    return summary


def test_productive_run_warns_on_partial_warm_http_success(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(
        control,
        warm_http_success_rate=0.9494,
    )
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.validate_and_finish(str(uuid.uuid4()))

    assert result["warnings"]["warm_http_success_rate"] == pytest.approx(
        0.9494
    )
    assert "finish:True" in control.events


@pytest.mark.parametrize("success_rate", [0.5, 0.949999])
def test_productive_run_warns_at_partial_success_boundaries(
    tmp_path, success_rate
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(
        control,
        warm_http_success_rate=success_rate,
    )
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.validate_and_finish(str(uuid.uuid4()))

    assert result["warnings"]["warm_http_success_rate"] == pytest.approx(
        success_rate
    )


def test_ninety_five_percent_warm_success_needs_no_warning(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(control)
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.validate_and_finish(str(uuid.uuid4()))

    assert "warnings" not in result


@pytest.mark.parametrize(
    ("metric", "value"),
    [("requests_reserved", 1), ("bytes_reserved", 1)],
)
def test_clean_productive_run_hard_fails_open_reservations(
    tmp_path, metric, value
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(
        control,
        warm_http_successes=20,
        warm_http_success_rate=1.0,
    )
    summary[metric] = value
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(RunValidationError, match=rf"{metric}={value}"):
        pipeline.validate_and_finish(str(uuid.uuid4()))


def test_partial_warm_success_with_unresolved_claim_is_hard(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(
        control,
        warm_http_success_rate=0.9494,
    )
    summary["target_counts"]["leased"] = 1
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(
        RunValidationError,
        match="partial_warm_http_success_without_recoverable_progress",
    ):
        pipeline.validate_and_finish(str(uuid.uuid4()))


def test_zero_warm_success_after_attempts_is_a_hard_failure(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(
        control,
        warm_http_successes=0,
        warm_http_success_rate=0.0,
    )
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(RunValidationError, match="zero warm HTTP successes"):
        pipeline.validate_and_finish(str(uuid.uuid4()))


def test_warm_success_below_half_is_a_hard_failure(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(
        control,
        warm_http_success_rate=0.499999,
    )
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(RunValidationError, match="warm_http_success_rate"):
        pipeline.validate_and_finish(str(uuid.uuid4()))


def test_claimed_work_without_durable_progress_is_a_hard_failure(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(control)
    summary["target_counts"] = {"failed": 20}
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(RunValidationError, match="no_durable_progress"):
        pipeline.validate_and_finish(str(uuid.uuid4()))


def test_failed_cohort_without_network_still_has_no_durable_progress(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(
        control,
        network_attempts=0,
        warm_http_successes=0,
        warm_http_success_rate=None,
    )
    summary["target_counts"] = {"failed": 1}
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(RunValidationError, match="no_durable_progress"):
        pipeline.validate_and_finish(str(uuid.uuid4()))


def test_truly_empty_zero_network_run_is_valid_no_work(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(
        control,
        network_attempts=0,
        warm_http_successes=0,
        warm_http_success_rate=None,
    )
    summary["target_counts"] = {}
    summary["dataset_validation_counts"] = {}
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.validate_and_finish(str(uuid.uuid4()))

    assert "finish:True" in control.events
    assert "warnings" not in result


def test_any_unclassified_failure_remains_hard(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(
        control,
        unclassified_failures=1,
        unclassified_failure_rate=0.0001,
    )
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(RunValidationError, match="unclassified_failures=1"):
        pipeline.validate_and_finish(str(uuid.uuid4()))


def test_productive_current_run_warns_on_recoverable_promotion_backlog(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(control)
    summary["promotion_pending_match_count"] = 26
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.validate_and_finish(str(uuid.uuid4()))

    assert result["warnings"]["promotion_pending_match_count"] == 26
    assert "finish:True" in control.events


def test_unproductive_current_run_blocks_promotion_backlog(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = _ordinary_validation_summary(control)
    summary["target_counts"] = {"failed": 20}
    summary["promotion_pending_match_count"] = 26
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(
        RunValidationError, match="promotion_pending_match_count=26"
    ):
        pipeline.validate_and_finish(str(uuid.uuid4()))


def test_current_publication_warns_on_productive_pending_match_backlog(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary["promotion_pending_match_count"] = 26
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.validate_and_finish(str(uuid.uuid4()))

    assert result["warnings"]["promotion_pending_match_count"] == 26
    assert "finish:True" in control.events


@pytest.mark.parametrize(
    ("run_type", "publication_eligible"),
    [("current", False), ("backfill", True)],
)
def test_nonpublishing_or_noncurrent_run_reports_but_does_not_gate_global_pending(
    tmp_path, run_type, publication_eligible
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.run["run_type"] = run_type
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary["promotion_pending_match_count"] = 26
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    pipeline.validate_and_finish(
        str(uuid.uuid4()),
        publication_eligible=publication_eligible,
    )

    assert "finish:True" in control.events


def test_nonpublishing_run_is_not_gated_by_a_stale_publication_scope(tmp_path):
    """T11: чужая протухшая витрина не может провалить непубликующий ран."""

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.run["run_type"] = "backfill"
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary["publication_scope_freshness"] = {
        "total_targets": 11_649,
        "stale_targets": 482,
        "never_fetched_targets": 0,
        "all_within_sla": False,
    }
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    pipeline.validate_and_finish(str(uuid.uuid4()), publication_eligible=False)

    assert "finish:True" in control.events

    # #1324: on a publishing run the same staleness is reported as scope
    # debt, not enforced.
    result = pipeline.validate_and_finish(
        str(uuid.uuid4()), publication_eligible=True
    )
    assert result["warnings"] == {
        "scope_debt:publication_scope_stale_targets": 482
    }


def test_validation_rejects_missing_sentinel_coverage(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary["sentinel_coverage"].pop("World Cup")
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(RunValidationError, match="sentinel_coverage_missing"):
        pipeline.validate_and_finish(str(uuid.uuid4()))

    assert "finish:False" not in control.events


def test_validation_rejects_ineligible_sentinel_coverage(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary["sentinel_coverage"]["Premier League"]["eligibility"] = (
        "skipped_female"
    )
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(
        RunValidationError, match="sentinel_coverage_ineligible"
    ):
        pipeline.validate_and_finish(str(uuid.uuid4()))

    assert "finish:False" not in control.events


def test_backfill_seeds_exact_next_historical_registry_url(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    from scrapers.fbref.control.models import SeasonRegistryEntry

    control.seasons = [
        SeasonRegistryEntry(
            competition_id="8",
            season_id="edition-42",
            canonical_url=(
                "https://fbref.com/en/comps/8/edition-42/source-owned"
            ),
            label="Edition 42",
            is_current=False,
        )
    ]
    pipeline = FBrefPipeline(
        control, raw, generic_writer=FakeWriter(), clock=lambda: NOW
    )

    result = pipeline.seed_historical_seasons(
        run_id=str(uuid.uuid4()), settings=_settings("backfill"), limit=4
    )

    assert result == {"seeded": 1, "auto_resume": True}
    seeded = next(iter(control.frontier.values()))
    assert seeded["canonical_url"].endswith("/edition-42/source-owned")
    assert seeded["refresh_policy"] == "historical_once"
    assert control.events[-2:] == ["scope_reconcile", "explicit_cohort:1"]


def test_backfill_auto_resume_does_not_requeue_completed_historical_season(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    from scrapers.fbref.control.models import SeasonRegistryEntry

    completed = SeasonRegistryEntry(
        competition_id="8",
        season_id="edition-41",
        canonical_url="https://fbref.com/en/comps/8/edition-41/old",
        label="Edition 41",
        is_current=False,
    )
    pending = SeasonRegistryEntry(
        competition_id="8",
        season_id="edition-42",
        canonical_url="https://fbref.com/en/comps/8/edition-42/next",
        label="Edition 42",
        is_current=False,
    )
    control.seasons = [completed, pending]
    completed_target = season_page_target(
        completed.competition_id,
        completed.season_id,
        completed.canonical_url,
    )
    control.frontier[completed_target.target_id] = {
        "target_id": completed_target.target_id,
        "page_kind": "season",
        "canonical_url": completed_target.canonical_url,
        "source_ids": dict(completed_target.source_ids),
        "refresh_policy": "historical_once",
        "state": "fetched",
        "next_fetch_at": None,
    }
    pipeline = FBrefPipeline(
        control, raw, generic_writer=FakeWriter(), clock=lambda: NOW
    )

    result = pipeline.seed_historical_seasons(
        run_id=str(uuid.uuid4()), settings=_settings("backfill"), limit=1
    )

    assert result == {"seeded": 1, "auto_resume": True}
    assert control.frontier[completed_target.target_id]["state"] == "fetched"
    assert "fbref:season:8:edition-42" in control.frontier
    assert control.events[-1] == "explicit_cohort:1"


def test_backfill_seed_never_exceeds_worst_case_budget_capacity(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    from scrapers.fbref.control.models import SeasonRegistryEntry

    control.seasons = [
        SeasonRegistryEntry(
            competition_id="8",
            season_id=f"edition-{number}",
            canonical_url=f"https://fbref.com/en/comps/8/edition-{number}/x",
            label=f"Edition {number}",
            is_current=False,
        )
        for number in range(5)
    ]
    settings = _settings("backfill")
    pipeline = FBrefPipeline(
        control, raw, generic_writer=FakeWriter(), clock=lambda: NOW
    )

    result = pipeline.seed_historical_seasons(
        run_id=str(uuid.uuid4()), settings=settings, limit=8
    )

    expected_capacity = (
        settings.request_limit - settings.bootstrap_request_reservation
    ) // settings.target_request_reservation
    assert expected_capacity == 2
    assert result["seeded"] == expected_capacity
    assert control.events[-1] == f"explicit_cohort:{expected_capacity}"


def test_new_stateful_parser_replay_rebuilds_latest_raw_offline(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    html = """
    <h2>Domestic Leagues</h2><table id="comps"><tbody>
      <tr><td data-stat="gender">M</td><th><a href="/en/comps/9/history/x">Premier League</a></th></tr>
    </tbody></table>
    """
    refresh, record = _commit_for_parse(raw, competition_index_target(), html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.observations[(
        refresh,
        PAGE_DOCUMENT_VERSION,
        TYPED_BRONZE_PARSER_VERSION,
        "fbref-discovery-parser-v5",
    )] = {"status": "succeeded"}
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    source_run_id = str(uuid.uuid4())
    control.get_run = lambda _: _accepted_replay_source(source_run_id)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        source_run_id=source_run_id,
        page_kinds=["competition_index"],
        settings=_settings("replay"),
    )

    assert result.parsed == 1
    assert result.seeded == 1
    assert set(control.registry) == {"9"}
    assert any(
        item.get("page_kind") == "competition"
        for item in control.frontier.values()
    )
    assert (
        refresh,
        PAGE_DOCUMENT_VERSION,
        TYPED_BRONZE_PARSER_VERSION,
        DISCOVERY_PARSER_VERSION,
    ) in control.observations
    assert any(event.startswith("replay:") for event in control.events)


@pytest.mark.parametrize(
    ("source_run", "error"),
    [
        (None, "replay_source_run_not_found"),
        (
            {"run_type": "replay", "status": "succeeded"},
            "replay_source_run_type_forbidden",
        ),
        (
            {"run_type": "current", "status": "pending"},
            "replay_source_run_not_succeeded=pending",
        ),
        (
            {"run_type": "backfill", "status": "running"},
            "replay_source_run_not_succeeded=running",
        ),
    ],
)
def test_replay_parse_rejects_invalid_or_live_source_run(
    tmp_path, source_run, error
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.get_run = lambda _: source_run
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(ParseWaveError, match=error):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            source_run_id=str(uuid.uuid4()),
            page_kinds=["match"],
            settings=_settings("replay"),
        )

    assert not any(event.startswith("replay:") for event in control.events)


@pytest.mark.parametrize("status", ["failed", "cancelled"])
def test_replay_parse_rejects_unsuccessful_source_run(tmp_path, status):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.get_run = lambda _: {"run_type": "current", "status": status}
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(
        ParseWaveError, match=f"replay_source_run_not_succeeded={status}"
    ):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            source_run_id=str(uuid.uuid4()),
            page_kinds=["match"],
            settings=_settings("replay"),
        )

    assert not any(event.startswith("replay:") for event in control.events)


def _accepted_replay_source(source_run_id, *, run_type="current"):
    return {
        "run_type": run_type,
        "status": "succeeded",
        "request_limit": 4096,
        "byte_limit": 2048 * 1024 * 1024,
        "metadata": {
            "execution_mode": "publishing",
            "bootstrap_only": False,
            "publication_eligible": True,
            "raw_audit": {
                "schema_version": "fbref-raw-audit-anchor-v1",
                "status": "passed",
                "run_type": run_type,
                "audited_control_run_id": source_run_id,
                "processing_control_run_id": source_run_id,
                "successful_attempt_count": 1,
                "audited_attempt_count": 1,
                "zero_delta_required": False,
            }
        },
    }


def _accepted_nonpublishing_source(source_run_id):
    target_ids = ["fbref:competition_index:all"]
    cohort_hash = hashlib.sha256(
        json.dumps(
            target_ids, ensure_ascii=True, separators=(",", ":")
        ).encode("ascii")
    ).hexdigest()
    cohort = {
        "schema_version": "fbref-acceptance-cohort-v1",
        "status": "frozen",
        "scope": "current",
        "cohort_size": 1,
        "cohort_sha256": cohort_hash,
        "target_ids": target_ids,
        "required_page_kinds": ["competition_index"],
        "required_routes": [],
        "coverage_slots": {"competition_index": target_ids[0]},
    }
    return {
        "run_type": "current",
        "status": "succeeded",
        "request_limit": 100,
        "byte_limit": 50 * 1024 * 1024,
        "metadata": {
            "execution_mode": "acceptance_nonpublishing",
            "acceptance_profile": True,
            "acceptance_scope": "current",
            "shard_size": 25,
            "bootstrap_only": False,
            "publication_eligible": False,
            "acceptance_cohort": cohort,
            "raw_audit": {
                "schema_version": "fbref-raw-audit-anchor-v1",
                "status": "passed",
                "run_type": "current",
                "audited_control_run_id": source_run_id,
                "processing_control_run_id": source_run_id,
                "successful_attempt_count": 1,
                "audited_attempt_count": 1,
                "zero_delta_required": False,
            },
            "bronze_acceptance": {
                "schema_version": "fbref-bronze-acceptance-v1",
                "status": "passed",
                "processing_control_run_id": source_run_id,
                "scope": "current",
                "cohort_size": 1,
                "cohort_sha256": cohort_hash,
                "page_kind_counts": {"competition_index": 1},
                "route_counts": {"competition_index": 1},
                "strict_gates": {"all_cohort_targets_succeeded": True},
            },
        },
    }


@pytest.mark.parametrize(
    ("mutate", "error"),
    [
        (
            lambda run: run.update(request_limit=100),
            "replay_source_run_not_production_profile",
        ),
        (
            lambda run: run["metadata"].pop("raw_audit"),
            "replay_source_raw_audit_missing",
        ),
        (
            lambda run: run["metadata"].update(
                publication_eligible=False,
                execution_mode="bootstrap_only",
                bootstrap_only=True,
            ),
            "replay_source_run_not_publication_eligible",
        ),
        (
            lambda run: run["metadata"]["raw_audit"].update(
                status="failed"
            ),
            "replay_source_raw_audit_not_accepted",
        ),
    ],
)
def test_replay_parse_rejects_unaccepted_source_evidence(
    tmp_path, mutate, error
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    source_run_id = str(uuid.uuid4())
    source_run = _accepted_replay_source(source_run_id)
    mutate(source_run)
    control.get_run = lambda _: source_run
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(ParseWaveError, match=error):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            source_run_id=source_run_id,
            page_kinds=["match"],
            settings=_settings("replay"),
        )


def test_replay_accepts_legacy_audited_production_source_without_mode_metadata(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    source_run_id = str(uuid.uuid4())
    source_run = _accepted_replay_source(source_run_id)
    source_run["metadata"].pop("execution_mode")
    source_run["metadata"].pop("bootstrap_only")
    source_run["metadata"].pop("publication_eligible")
    control.get_run = lambda _: source_run
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    assert pipeline._replay_source_error(source_run_id) is None


def test_replay_validation_rejects_missing_source_run(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.run["run_type"] = "replay"
    control.get_run = lambda _: None
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    with pytest.raises(RunValidationError, match="replay_source_run_not_found"):
        pipeline.validate_and_finish(
            str(uuid.uuid4()), replay_source_run_id=str(uuid.uuid4())
        )

    assert "finish:False" not in control.events


def test_replay_validation_accepts_audited_production_source_run(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.run["run_type"] = "replay"
    source_run_id = str(uuid.uuid4())
    control.get_run = lambda _: _accepted_replay_source(
        source_run_id, run_type="backfill"
    )
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    pipeline.validate_and_finish(
        str(uuid.uuid4()), replay_source_run_id=source_run_id
    )

    assert "finish:True" in control.events


def test_acceptance_replay_accepts_only_separate_strict_nonpublishing_source(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    source_run_id = str(uuid.uuid4())
    replay_run_id = str(uuid.uuid4())
    source = _accepted_nonpublishing_source(source_run_id)
    metrics_core = {
        "schema_version": "fbref-pipeline-run-metrics-v1",
        "control_run_id": replay_run_id,
        "schema": "acceptance_seq",
        "mode": "sequential",
        "elapsed_seconds": 1.0,
        "match_count": 1,
        "match_keys_sha256": "a" * 64,
        "statement_counts": {"execute": 1, "execute_committing": 0},
    }
    metrics = {
        **metrics_core,
        "artifact_sha256": hashlib.sha256(
            json.dumps(
                metrics_core, sort_keys=True, separators=(",", ":")
            ).encode()
        ).hexdigest(),
    }
    replay_summary = control.get_run_summary(replay_run_id)
    replay_summary.update(
        run_type="replay",
        status="running",
        request_limit=0,
        byte_limit=0,
        requests_used=0,
        bytes_used=0,
        target_counts={},
        dataset_validation_counts={},
        unvalidated_target_count=0,
        unprocessed_raw_count=0,
        budget_exceeded=False,
        traffic_totals={
            "network_attempts": 0,
            "warm_http_successes": 0,
            "warm_http_success_rate": None,
            "unclassified_failures": 0,
            "unclassified_failure_rate": 0.0,
            "duplicate_fetch_violations": 0,
        },
        session_metrics={"max_bootstraps_per_session": 0},
        metadata={
            "execution_mode": "acceptance_replay_nonpublishing",
            "acceptance_replay": True,
            "acceptance_replay_source_run_id": source_run_id,
            "publication_eligible": False,
            "bootstrap_only": False,
            "pipeline_run_metrics": metrics,
            "raw_audit": {
                "schema_version": "fbref-raw-audit-anchor-v1",
                "status": "passed",
                "run_type": "replay",
                "audited_control_run_id": source_run_id,
                "processing_control_run_id": replay_run_id,
                "successful_attempt_count": 1,
                "audited_attempt_count": 1,
                "zero_delta_required": True,
                "artifact_sha256": "b" * 64,
            },
        },
    )
    control.run = replay_summary
    control.get_run = lambda run_id: (
        source if str(run_id) == source_run_id else replay_summary
    )
    control.get_run_summary = lambda run_id, **__: (
        source if str(run_id) == source_run_id else replay_summary
    )
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    assert pipeline._replay_source_error(source_run_id) == (
        "replay_source_run_not_production_profile"
    )
    assert pipeline._acceptance_replay_source_error(source_run_id) is None
    pipeline.validate_and_finish(
        replay_run_id,
        replay_source_run_id=source_run_id,
        acceptance=True,
        acceptance_replay=True,
    )

    assert "bronze_acceptance_replay_anchored" in control.events
    marker = control.run["metadata"]["bronze_acceptance_replay"]
    assert marker["strict_gates"][
        "pipeline_metrics_artifact_sha256"
    ] == metrics["artifact_sha256"]
    assert "finish:True" in control.events


def test_acceptance_replay_reprocesses_already_observed_source_matches(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    html = gzip.decompress(MATCH_FIXTURE.read_bytes()).decode("utf-8")
    for match_id in ("0701e218", "1701e218"):
        target = PageTarget(
            source="fbref",
            page_kind="match",
            target_id=f"fbref:match:{match_id}",
            canonical_url=f"https://fbref.com/en/matches/{match_id}/x",
            source_ids={
                "competition_id": "9",
                "season_id": "2025-2026",
                "match_id": match_id,
            },
        )
        refresh, record = _commit_for_parse(raw, target, html)
        control.fetches.append(
            {
                "target_id": record.target_id,
                "page_kind": record.page_kind,
                "logical_refresh_id": refresh,
                "content_hash": record.content_hash,
            }
        )
        control.observations[
            (
                refresh,
                PAGE_DOCUMENT_VERSION,
                TYPED_BRONZE_PARSER_VERSION,
                DISCOVERY_PARSER_VERSION,
            )
        ] = {"status": "succeeded"}
    source_run_id = str(uuid.uuid4())
    source = _accepted_nonpublishing_source(source_run_id)
    source_target_ids = [item["target_id"] for item in control.fetches]
    source_cohort_sha256 = hashlib.sha256(
        json.dumps(
            source_target_ids,
            ensure_ascii=True,
            separators=(",", ":"),
        ).encode("ascii")
    ).hexdigest()
    source["metadata"]["acceptance_cohort"].update(
        cohort_size=2,
        cohort_sha256=source_cohort_sha256,
        target_ids=source_target_ids,
        required_page_kinds=["match"],
        coverage_slots={
            "match_full": source_target_ids[0],
            "match_sparse": source_target_ids[1],
        },
    )
    source["metadata"]["bronze_acceptance"].update(
        cohort_size=2,
        cohort_sha256=source_cohort_sha256,
        page_kind_counts={"match": 2},
    )
    control.get_run = lambda run_id: (
        source if str(run_id) == source_run_id else control.run
    )
    generic = FakeWriter()
    typed = FakeTypedWriter()
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=generic,
        typed_adapter=FakeTypedAdapter(typed),
        fetcher_factory=lambda *_args: (_ for _ in ()).throw(
            AssertionError("acceptance replay must remain zero-network")
        ),
    )
    sequential_run_id = str(uuid.uuid4())
    batch_run_id = str(uuid.uuid4())

    pipeline.batch_persist_enabled = False
    sequential = pipeline.replay_acceptance_matches(
        sequential_run_id,
        source_run_id=source_run_id,
        settings=PipelineSettings.acceptance_replay(shard_size=25),
    )
    pipeline.batch_persist_enabled = True
    batch = pipeline.replay_acceptance_matches(
        batch_run_id,
        source_run_id=source_run_id,
        settings=PipelineSettings.acceptance_replay(shard_size=25),
    )

    assert sequential.cohort_size == sequential.parsed == 2
    assert batch.cohort_size == batch.parsed == 2
    assert control.observation_claim_calls == []
    assert control.manifests == []
    assert [item.mode for item in control.replay_control_runs] == [
        "sequential",
        "batch",
    ]
    assert [len(item.guards) for item in control.replay_control_runs] == [2, 2]
    assert [len(item.completed) for item in control.replay_control_runs] == [
        2,
        2,
    ]
    assert [
        [target["evidence_class"] for target in replay.targets]
        for replay in control.replay_control_runs
    ] == [["full_match", "sparse_match"]] * 2
    for replay in control.replay_control_runs:
        datasets = {item["dataset"] for item in replay.manifests}
        assert "__page__" in datasets
        assert "typed:__complete__" in datasets
        assert {f"typed:{name}" for name in MATCH_DATASET_TABLES} <= datasets
    assert [item[1]["run_id"] for item in generic.pages] == [
        sequential_run_id,
        sequential_run_id,
        batch_run_id,
        batch_run_id,
    ]
    assert [item[2]["run_id"] for item in typed.calls] == [
        sequential_run_id,
        sequential_run_id,
        batch_run_id,
        batch_run_id,
    ]
    assert generic.batch_sizes == [2]
    assert typed.batch_sizes == [2]


@pytest.mark.parametrize("latest", [False, True, None])
@pytest.mark.parametrize("run_type", ["current", "replay"])
def test_typed_promotion_is_guarded_for_live_and_replay(
    tmp_path, latest, run_type
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="schedule",
        canonical_url="https://fbref.com/en/comps/9/2025-2026/schedule/x",
        source_ids={"competition_id": "9", "season_id": "2025-2026"},
    ))
    html = """
    <table id="sched_all"><thead><tr>
      <th data-stat="date">Date</th><th data-stat="home_team">Home</th>
      <th data-stat="away_team">Away</th><th data-stat="score">Score</th>
      <th data-stat="match_report">Report</th>
    </tr></thead><tbody><tr>
      <th data-stat="date">2026-01-01</th>
      <td data-stat="home_team">A</td><td data-stat="away_team">B</td>
      <td data-stat="score">1–0</td>
      <td data-stat="match_report"><a href="/en/matches/abcdef12/x">Report</a></td>
    </tr></tbody></table>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[target.target_id] = {
        "target_id": target.target_id,
        "page_kind": target.page_kind,
        "canonical_url": target.canonical_url,
        "source_ids": dict(target.source_ids),
        "refresh_policy": "six_hourly",
        "state": "leased" if latest is None else "fetched",
        "last_content_hash": (
            record.content_hash
            if latest is not False
            else "newer-content-hash"
        ),
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    typed_writer = FakeTypedWriter(events=control.events)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        typed_adapter=FakeTypedAdapter(typed_writer),
    )
    source_run_id = None
    if run_type == "replay":
        source_run_id = str(uuid.uuid4())
        control.get_run = lambda _: _accepted_replay_source(source_run_id)

    if latest is None:
        with pytest.raises(ParseWaveError, match="TypedPromotionDeferred"):
            pipeline.parse_wave(
                str(uuid.uuid4()),
                source_run_id=source_run_id,
                page_kinds=["schedule"],
                settings=_settings(run_type),
            )
        assert not any(
            item["dataset"] in {
                "typed:__stale_observation__",
                "typed:__complete__",
            }
            for item in control.manifests
        )
        assert f"content_guard:{target.target_id}" in control.events
        return

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        source_run_id=source_run_id,
        page_kinds=["schedule"],
        settings=_settings(run_type),
    )

    if latest:
        assert result.typed_promoted == 1
        assert result.stale_typed_observations_skipped == 0
        assert [call[0] for call in typed_writer.calls] == ["schedule"]
        typed_datasets = [
            item["dataset"]
            for item in control.manifests
            if item["dataset"].startswith("typed:")
        ]
        assert typed_datasets[-1] == "typed:__complete__"
        assert typed_datasets.index("typed:schedule") < typed_datasets.index(
            "typed:__complete__"
        )
        if run_type == "current":
            guard = control.events.index(f"content_guard:{target.target_id}")
            typed = control.events.index("typed_write:schedule")
            stateful = next(
                index
                for index, event in enumerate(control.events)
                if event.startswith("frontier_upsert:fbref:match:")
            )
            complete = control.events.index(
                f"observation_complete:{target.target_id}"
            )
            unlocked = control.events.index(
                f"content_guard_exit:{target.target_id}"
            )
            assert guard < typed < stateful < complete < unlocked
    else:
        assert result.typed_promoted == 0
        assert result.stale_typed_observations_skipped == 1
        assert typed_writer.calls == []
        marker = next(
            item for item in control.manifests
            if item["dataset"] == "typed:__stale_observation__"
        )
        assert marker["persistence_status"] == "skipped"
        typed_datasets = [
            item["dataset"]
            for item in control.manifests
            if item["dataset"].startswith("typed:")
        ]
        assert typed_datasets[-1:] == ["typed:__stale_observation__"]
        key = (
            refresh,
            PAGE_DOCUMENT_VERSION,
            TYPED_BRONZE_PARSER_VERSION,
            DISCOVERY_PARSER_VERSION,
        )
        assert control.observations[key]["typed_status"] == "skipped"
    assert f"content_guard:{target.target_id}" in control.events


def test_same_hash_new_observation_and_a_b_a_each_promote_typed_once(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="schedule",
        canonical_url="https://fbref.com/en/comps/9/2025-2026/schedule/x",
        source_ids={"competition_id": "9", "season_id": "2025-2026"},
    ))
    html_a = """
    <table id="sched_all"><thead><tr>
      <th data-stat="date">Date</th><th data-stat="home_team">Home</th>
      <th data-stat="away_team">Away</th><th data-stat="score">Score</th>
    </tr></thead><tbody><tr><th data-stat="date">2026-01-01</th>
      <td data-stat="home_team">A</td><td data-stat="away_team">B</td>
      <td data-stat="score">1-0</td></tr></tbody></table>
    """
    html_b = html_a.replace("1-0", "2-0")
    observations = [
        _commit_for_parse(raw, target, html_a),
        _commit_for_parse(raw, target, html_a),
        _commit_for_parse(raw, target, html_b),
        _commit_for_parse(raw, target, html_a),
    ]
    assert observations[0][1].content_hash == observations[1][1].content_hash
    assert observations[0][1].content_hash == observations[3][1].content_hash
    typed_writer = FakeTypedWriter()
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        typed_adapter=FakeTypedAdapter(typed_writer),
    )

    for refresh, record in observations:
        control.frontier[target.target_id] = {
            "target_id": target.target_id,
            "state": "fetched",
            "last_content_hash": record.content_hash,
        }
        control.fetches = [{
            "target_id": record.target_id,
            "page_kind": record.page_kind,
            "logical_refresh_id": refresh,
            "content_hash": record.content_hash,
        }]
        result = pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["schedule"],
            settings=_settings("current"),
        )
        assert result.parsed == 1

        repeated = pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["schedule"],
            settings=_settings("current"),
        )
        assert repeated.parsed == 0

    assert [item[0] for item in typed_writer.calls] == ["schedule"] * 4
    assert len(control.observations) == 4


def test_typed_page_without_source_context_fails_observation(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    target = PageTarget(
        source="fbref",
        page_kind="match",
        target_id="fbref:match:abcdef12",
        canonical_url="https://fbref.com/en/matches/abcdef12/x",
        source_ids={"match_id": "abcdef12"},
    )
    refresh, record = _commit_for_parse(
        raw, target, '<table id="sched_all"></table>'
    )
    control.frontier[target.target_id] = {
        "target_id": target.target_id,
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
        "content_hash": record.content_hash,
    }]
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["match"],
        settings=_settings("current"),
    )
    assert result.dead_lettered == 1

    key = (
        refresh,
        PAGE_DOCUMENT_VERSION,
        TYPED_BRONZE_PARSER_VERSION,
        DISCOVERY_PARSER_VERSION,
    )
    assert control.observations[key]["status"] == "failed"
    assert not any(
        item["dataset"] == "typed:__complete__"
        for item in control.manifests
    )


def test_player_navigation_seeds_neither_match_nor_matchlog(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    target = PageTarget(
        source="fbref",
        page_kind="player",
        target_id="fbref:player:1234abcd",
        canonical_url="https://fbref.com/en/players/1234abcd/Player",
        source_ids={"player_id": "1234abcd"},
    )
    html = """
    <html><head>
      <link rel="canonical"
        href="https://fbref.com/en/players/1234abcd/Player">
      <meta property="og:url"
        content="https://fbref.com/en/players/1234abcd/Player">
      <meta property="og:type" content="Athlete">
    </head><body><div id="meta"><h1>Player</h1></div><main>
      <a href="/en/matches/aaaaaaaa/wrong-context">Navigation match</a>
      <a href="/en/players/1234abcd/matchlogs/">Logs root</a>
      <a href="/en/players/1234abcd/matchlogs/2025/summary/First-Slug">Logs</a>
      <a href="/en/players/1234abcd/matchlogs/2025/summary/Second-Slug">Duplicate</a>
    </main></body></html>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[target.target_id] = {
        "target_id": target.target_id,
        "page_kind": target.page_kind,
        "canonical_url": target.canonical_url,
        "source_ids": dict(target.source_ids),
        "refresh_policy": "monthly",
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
        "content_hash": record.content_hash,
    }]
    control.provenance.append({
        "parent_target_id": "fbref:squad:parent",
        "child_target_id": target.target_id,
        "relation": "page_link:player",
        "carried_competition_id": "9",
        "carried_season_id": "2025-2026",
        "parent_content_hash": "parent-hash",
        "parser_version": DISCOVERY_PARSER_VERSION,
        "logical_refresh_id": str(uuid.uuid4()),
        "metadata": {},
    })
    pipeline = FBrefPipeline(control, raw, generic_writer=ContractWriter())

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["player"],
        settings=_settings("current"),
    )

    children = [
        item for key, item in control.frontier.items()
        if key != target.target_id
    ]
    assert result.seeded == 0
    assert [item["page_kind"] for item in children] == []
    assert [
        edge for edge in control.provenance
        if edge["parent_target_id"] == target.target_id
    ] == []


@pytest.mark.parametrize("typed_fails", [False, True])
def test_page_completion_marker_is_after_typed_schedule_persistence(
    tmp_path, typed_fails
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="schedule",
        canonical_url="https://fbref.com/en/comps/9/2025-2026/schedule/x",
        source_ids={"competition_id": "9", "season_id": "2025-2026"},
    ))
    html = """
    <table id="sched_all">
      <thead><tr><th data-stat="date">Date</th>
        <th data-stat="home_team">Home</th><th data-stat="away_team">Away</th>
        <th data-stat="score">Score</th><th data-stat="match_report">Report</th>
      </tr></thead><tbody><tr>
        <th data-stat="date">2026-01-01</th>
        <td data-stat="home_team">A</td><td data-stat="away_team">B</td>
        <td data-stat="score">1–0</td>
        <td data-stat="match_report"><a href="/en/matches/abcdef12/x">Report</a></td>
      </tr></tbody>
    </table>
    """
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[target.target_id] = {
        "target_id": target.target_id,
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    typed_writer = FakeTypedWriter(fail=typed_fails)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        typed_adapter=FakeTypedAdapter(typed_writer),
    )

    if typed_fails:
        failed = pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["schedule"],
            settings=_settings(),
        )
        assert failed.dead_lettered == 1
        page_marker = [
            item for item in control.manifests if item["dataset"] == "__page__"
        ][-1]
        assert page_marker["validation_status"] == "failed"
        assert not any(
            item["dataset"] == "typed:__complete__"
            for item in control.manifests
        )
    else:
        result = pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["schedule"],
            settings=_settings(),
        )
        assert result.parsed == 1
        assert typed_writer.calls[0][0] == "schedule"
        assert control.manifests[-1]["dataset"] == "__page__"
        assert control.manifests[-1]["validation_status"] == "succeeded"
        typed_manifest = next(
            item for item in control.manifests
            if item["dataset"] == "typed:schedule"
        )
        assert typed_manifest["persistence_status"] == "succeeded"
        datasets = [item["dataset"] for item in control.manifests]
        assert datasets.index("typed:schedule") < datasets.index(
            "typed:__complete__"
        ) < datasets.index("__page__")
        assert control.events.count("scope_reconcile") == 1


@pytest.mark.parametrize("typed_fails", [False, True])
def test_empty_typed_schedule_is_persisted_as_zero_row_replacement(
    tmp_path, typed_fails
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    target = page_target_from_link(DiscoveredPageLink(
        page_kind="schedule",
        canonical_url=(
            "https://fbref.com/en/comps/9/2025-2026/schedule/x"
        ),
        source_ids={"competition_id": "9", "season_id": "2025-2026"},
    ))
    refresh, record = _commit_for_parse(
        raw,
        target,
        '<table id="sched_all"><tbody></tbody></table>',
    )
    control.frontier[target.target_id] = {
        "target_id": target.target_id,
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    typed_writer = FakeTypedWriter(fail=typed_fails)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        typed_adapter=FakeTypedAdapter(typed_writer),
    )

    if typed_fails:
        failed = pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["schedule"],
            settings=_settings(),
        )
        assert failed.dead_lettered == 1
    else:
        pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["schedule"],
            settings=_settings(),
        )

    assert typed_writer.calls[0][0] == "schedule"
    assert typed_writer.calls[0][1].status.value == "empty"
    manifest = next(
        item
        for item in control.manifests
        if item["dataset"] == "typed:schedule"
    )
    assert manifest["row_count"] == 0
    assert manifest["persistence_status"] == (
        "failed" if typed_fails else "succeeded"
    )
    assert manifest["validation_status"] == (
        "failed" if typed_fails else "succeeded"
    )


@pytest.mark.unit
def test_initialize_run_reaps_leases_left_by_dead_workers(tmp_path):
    """A killed worker's fenced leases must not strand its targets forever:
    claim_targets only reaps the current run's leases, so the run start is the
    single place a global reap can happen."""

    class LeaseReapingControl(FakeControl):
        def __init__(self, raw_store):
            super().__init__(raw_store)
            self.reaped = 0
            self.created_kwargs = None

        def migrate(self):
            self.events.append("migrate")

        def reap_expired_leases(self):
            self.events.append("reap")
            self.reaped += 1
            return 3

        def create_run(self, run_type, **kwargs):
            self.events.append("create_run")
            self.created_kwargs = kwargs

        def start_run(self, run_id):
            self.events.append("start_run")

    raw = _raw_store(tmp_path)
    control = LeaseReapingControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    run_id = pipeline.initialize_run(
        airflow_run_id="scheduled__2026-07-12T06:00:00+00:00",
        dag_id="dag_ingest_fbref",
        settings=_settings(),
        execution_metadata={
            "execution_mode": "bootstrap_only",
            "bootstrap_only": True,
            "publication_eligible": False,
        },
    )

    assert control.reaped == 1
    assert control.events.index("reap") < control.events.index("create_run")
    assert control.created_kwargs["metadata"]["execution_mode"] == (
        "bootstrap_only"
    )
    assert control.created_kwargs["metadata"]["bootstrap_only"] is True
    assert control.created_kwargs["metadata"]["publication_eligible"] is False
    assert uuid.UUID(run_id)


def test_acceptance_initialization_and_seed_anchor_exact_nonpublishing_profile(
    tmp_path,
):
    class AcceptanceControl(FakeControl):
        def migrate(self):
            self.events.append("migrate")

        def reap_expired_leases(self):
            return 0

        def create_run(self, run_type, **kwargs):
            self.run = {
                "run_type": run_type,
                "status": "pending",
                "request_limit": kwargs["request_limit"],
                "byte_limit": kwargs["byte_limit"],
                "requests_used": 0,
                "bytes_used": 0,
                "metadata": dict(kwargs["metadata"]),
            }

        def start_run(self, run_id):
            self.run["status"] = "running"

    raw = _raw_store(tmp_path)
    control = AcceptanceControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    settings = PipelineSettings.acceptance(scope="current")
    run_id = pipeline.initialize_acceptance_run(
        airflow_run_id="manual__acceptance",
        dag_id="dag_accept_fbref_bronze",
        settings=settings,
        execution_metadata={"candidate_sha": "abc123"},
    )
    target_ids = ["fbref:competition_index:all", "fbref:competition:9"]

    result = pipeline.seed_acceptance_cohort(
        run_id,
        target_ids,
        settings=settings,
        required_page_kinds=["competition_index", "competition"],
        coverage_slots={
            "competition_index": target_ids[0],
            "competition": target_ids[1],
        },
    )

    assert control.run["metadata"]["execution_mode"] == (
        "acceptance_nonpublishing"
    )
    assert control.run["metadata"]["publication_eligible"] is False
    assert control.run["metadata"]["acceptance_profile"] is True
    assert result["target_ids"] == target_ids
    assert result["cohort_size"] == 2
    assert len(result["cohort_sha256"]) == 64
    assert control.run["metadata"]["acceptance_cohort"]["target_ids"] == (
        target_ids
    )


class FakeClearanceRejectedFetcher:
    """A poisoned warm session that always rejects its target."""

    def __init__(
        self,
        events,
        *,
        error_class="http_status",
        http_status=403,
        browser_requests=1,
    ):
        self.events = events
        self.calls = 0
        self.error_class = error_class
        self.http_status = http_status
        self.browser_requests = browser_requests

    def __enter__(self):
        self.events.append("fetcher_enter")
        return self

    def __exit__(self, *args):
        self.events.append("fetcher_exit")

    def ensure_clearance(self):
        self.events.append("browser")
        return True

    def fetch(self, url, **kwargs):
        self.calls += 1
        self.events.append("http")
        raise FetchError(
            "FBref warm session was rejected",
            error_class=self.error_class,
            http_status=self.http_status,
            wire_bytes=200,
            browser_document_bytes=500,
            browser_asset_bytes=100,
            browser_requests=self.browser_requests,
            browser_bootstrap_attempts=1,
            target_requests=1,
            http_status_history=(
                () if self.http_status is None else (self.http_status,)
            ),
            latency_ms=100,
        )


@pytest.mark.parametrize(
    ("error_class", "http_status"),
    [
        ("http_status", 403),
        ("raw_contract_cloudflare_challenge", 200),
        ("warm_session_connection", None),
    ],
)
def test_a_rejected_clearance_is_burned_instead_of_failing_every_target(
    tmp_path, error_class, http_status
):
    """Cloudflare can stop honouring a clearance mid-wave (its exit IP falls out
    of favour). Reusing the dead session 403s every remaining target — one bad
    exit IP burned a whole production wave. The wave must re-solve on a fresh
    proxy instead."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.run.update(request_limit=100, byte_limit=50 * 1024 * 1024)
    run_id = str(uuid.UUID(int=1))

    def lease(number, target_id, page_kind, canonical_url, source_ids):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=30 + number)),
            run_id=run_id,
            target_id=target_id,
            logical_refresh_id=str(uuid.UUID(int=40 + number)),
            canonical_url=canonical_url,
            page_kind=page_kind,
            source_ids=source_ids,
            claim_token=str(uuid.UUID(int=50 + number)),
            lease_epoch=1,
            attempt_number=1,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    first = lease(
        1,
        "fbref:competition:9",
        "competition",
        "https://fbref.com/en/comps/9/history/Premier-League-Seasons",
        {"competition_id": "9"},
    )
    second = lease(
        2,
        "fbref:competition:12",
        "competition",
        "https://fbref.com/en/comps/12/history/La-Liga-Seasons",
        {"competition_id": "12"},
    )
    retry_one = TargetLease(
        **{
            **first.__dict__,
            "attempt_id": str(uuid.UUID(int=61)),
            "claim_token": str(uuid.UUID(int=62)),
            "lease_epoch": 2,
            "attempt_number": 2,
        }
    )
    retry_two = TargetLease(
        **{
            **first.__dict__,
            "attempt_id": str(uuid.UUID(int=63)),
            "claim_token": str(uuid.UUID(int=64)),
            "lease_epoch": 3,
            "attempt_number": 3,
        }
    )
    claims = iter(([first, second], [retry_one], [retry_two]))
    control.claim_targets = lambda *args, **kwargs: next(claims)
    factories = 0

    def factory(*_):
        nonlocal factories
        factories += 1
        if factories <= 2:
            return FakeClearanceRejectedFetcher(
                control.events,
                error_class=error_class,
                http_status=http_status,
            )
        return FakeFetcher(control.events, b"<html>ok</html>")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=factory,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["competition"],
        settings=PipelineSettings(
            run_type="current",
            request_limit=100,
            byte_limit=50 * 1024 * 1024,
            shard_size=4,
            request_reservation_bytes=4 * 1024 * 1024,
            domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
        ),
    )

    # The exact first logical refresh is retried twice before the untouched
    # second target; neither page is falsely failed by the dead sessions.
    assert control.events.count("session_open") == 3
    assert control.events.count("fetcher_exit") == 3
    assert result.failures == []
    assert result.requeued_dead_clearance == 2
    assert result.fetched == 2
    assert [call[0].logical_refresh_id for call in control.failed] == [
        first.logical_refresh_id,
        first.logical_refresh_id,
    ]
    assert all(call[1]["session_retry"] for call in control.failed)


def test_hard_transport_policy_stops_wave_without_new_session_or_lease(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.UUID(int=1))

    def lease(number):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=30 + number)),
            run_id=run_id,
            target_id=f"fbref:competition:{number}",
            logical_refresh_id=str(uuid.UUID(int=40 + number)),
            canonical_url=(
                f"https://fbref.com/en/comps/{number}/history/x-Seasons"
            ),
            page_kind="competition",
            source_ids={"competition_id": str(number)},
            claim_token=str(uuid.UUID(int=50 + number)),
            lease_epoch=1,
            attempt_number=1,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    first, untouched = lease(9), lease(12)
    claim_calls = []

    def claim(*args, **kwargs):
        claim_calls.append((args, kwargs))
        return [first, untouched]

    control.claim_targets = claim
    factories = []

    def factory(*_):
        factories.append(True)
        return FakeClearanceRejectedFetcher(
            control.events,
            error_class="hard_transport_policy",
            http_status=None,
        )

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=factory,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    with pytest.raises(FetchWaveError, match="hard_transport_policy"):
        pipeline.fetch_wave(
            run_id,
            worker_id="worker-1",
            page_kinds=["competition"],
            settings=_settings(),
        )

    assert len(claim_calls) == 1
    assert len(factories) == 1
    assert control.events.count("fetcher_enter") == 1
    assert control.events.count("fetcher_exit") == 1
    assert "session_retry" not in control.events
    assert f"requeue:{untouched.target_id}" in control.events
    assert [item[0].target_id for item in control.failed] == [first.target_id]
    assert control.failed[0][1]["error_class"] == "hard_transport_policy"


def test_unknown_paid_counter_stops_wave_and_requeues_untouched_target(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.UUID(int=1))

    def lease(number):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=70 + number)),
            run_id=run_id,
            target_id=f"fbref:competition:{number}",
            logical_refresh_id=str(uuid.UUID(int=80 + number)),
            canonical_url=(
                f"https://fbref.com/en/comps/{number}/history/x-Seasons"
            ),
            page_kind="competition",
            source_ids={"competition_id": str(number)},
            claim_token=str(uuid.UUID(int=90 + number)),
            lease_epoch=1,
            attempt_number=1,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    current, untouched = lease(9), lease(12)
    control.claim_targets = lambda *args, **kwargs: [current, untouched]

    class CounterUncertainFetcher:
        def __init__(self):
            self.fetch_calls = 0
            self.reset_calls = 0

        def __enter__(self):
            control.events.append("fetcher_enter")
            return self

        def __exit__(self, *args):
            control.events.append("fetcher_exit")

        def ensure_clearance(self):
            control.events.append("browser")
            return True

        def fetch(self, *args, **kwargs):
            self.fetch_calls += 1
            control.events.append("http")
            raise FetchError(
                "FBref paid transport accounting is uncertain; "
                "counter=drain unavailable; final_close=close unavailable; "
                "target_error=http_status: target status=503",
                error_class="hard_transport_policy",
                http_status=503,
                wire_bytes=303,
                browser_document_bytes=500,
                browser_asset_bytes=100,
                browser_requests=3,
                browser_bootstrap_attempts=2,
                browser_unobserved_bytes=400,
                provider_billed_bytes=None,
                target_requests=2,
                http_status_history=(500, 503),
                latency_ms=321,
            )

        def reset_clearance(self):
            self.reset_calls += 1

    fetcher = CounterUncertainFetcher()
    factory_calls = []

    def factory(*args):
        factory_calls.append(args)
        return fetcher

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=factory,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    with pytest.raises(FetchWaveError, match="hard_transport_policy"):
        pipeline.fetch_wave(
            run_id,
            worker_id="worker-1",
            page_kinds=["competition"],
            settings=_settings(),
        )

    assert len(factory_calls) == 1
    assert fetcher.fetch_calls == 1
    assert fetcher.reset_calls == 0
    assert control.events.count("session_open") == 1
    assert "session_retry" not in control.events
    assert control.settlements[0][1] == {
        "requests_used": 5,
        "bytes_used": 1303,
    }
    assert control.session_metrics[0][1]["provider_billed_bytes"] is None
    assert control.session_metrics[0][1]["http_requests"] == 2
    assert [item[0].target_id for item in control.failed] == [
        current.target_id
    ]
    failure = control.failed[0][1]
    assert failure["error_class"] == "hard_transport_policy"
    assert failure["provider_billed_bytes"] is None
    assert failure["wire_bytes"] == 303
    assert "drain unavailable" in failure["error_message"]
    assert "close unavailable" in failure["error_message"]
    assert "target status=503" in failure["error_message"]
    assert f"requeue:{untouched.target_id}" in control.events


@pytest.mark.parametrize(
    ("error_class", "http_status"),
    [
        ("http_status", 403),
        ("raw_contract_cloudflare_challenge", 200),
        ("warm_session_connection", None),
        ("warm_session_timeout", None),
    ],
)
def test_session_poison_is_classified_for_retry(error_class, http_status):
    error = FetchError(
        "poisoned warm session",
        error_class=error_class,
        http_status=http_status,
    )

    assert _session_failure(error) is True


def test_unknown_http_exception_remains_target_scoped():
    error = FetchError("decoder exploded", error_class="http_exception")

    assert _session_failure(error) is False


def test_hard_transport_policy_is_never_a_refreshable_session_failure():
    error = FetchError("hard stop", error_class="hard_transport_policy")

    assert _session_failure(error) is False


def test_live_run_result_publishes_deadline_reached():
    result = LiveRunResult()

    assert result.deadline_reached is False
    assert result.as_dict()["deadline_reached"] is False

    result.deadline_reached = True

    assert result.as_dict()["deadline_reached"] is True


def test_live_waves_stop_at_the_deadline_with_a_partial_aggregate(tmp_path):
    """The budget is wall-clock, so a slow batch cannot outrun the task timeout."""

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    # The clock jumps past the deadline while the first batch is running, so
    # the second batch is never claimed and no paid lease is spent on it.
    ticks = iter((1000.0, 1000.0 + 19801.0))
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        monotonic=lambda: next(ticks),
    )
    fetch_calls = 0

    def fetch_wave(*_args, **_kwargs):
        nonlocal fetch_calls
        fetch_calls += 1
        return WaveResult(claimed=1, fetched=1)

    pipeline.fetch_wave = fetch_wave
    pipeline.parse_wave = lambda *_args, **_kwargs: WaveResult(
        cohort_size=1, parsed=1
    )

    result = pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="current-live",
        page_kinds=["match"],
        settings=_settings(),
        max_batches=14,
        deadline_monotonic=1000.0 + 19800.0,
    )

    assert fetch_calls == 1
    assert result.batches == 1
    assert result.deadline_reached is True
    # A budget stop is not an empty frontier: the remaining targets are still
    # due, and the freshness gate must not be told the lane is closed.
    assert result.frontier_closed is False


@pytest.mark.parametrize("third_start,expected_batches", [
    # 03.11: two 1.6 h batches, a 4.5 h deadline; the third would not fit.
    (2 * 5760.0, 2),
    # The rest still holds the slowest batch, so the third one starts.
    (16200.0 - 5760.0, 3),
])
def test_live_waves_skip_a_batch_the_rest_of_the_deadline_cannot_hold(
    tmp_path, third_start, expected_batches,
):
    """#2151: a batch begun before the deadline ran past the 6 h task."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    ticks = iter((0.0, 5760.0, third_start, 16200.0))
    pipeline = FBrefPipeline(
        control, raw, generic_writer=FakeWriter(),
        monotonic=lambda: next(ticks),
    )
    pipeline.fetch_wave = lambda *_a, **_k: WaveResult(claimed=1, fetched=1)
    pipeline.parse_wave = lambda *_a, **_k: WaveResult(cohort_size=1, parsed=1)

    result = pipeline.run_live_waves(
        str(uuid.uuid4()), worker_id="current-live", page_kinds=["match"],
        settings=_settings(), max_batches=14, deadline_monotonic=16200.0,
    )

    assert result.batches == expected_batches
    assert result.deadline_reached is True
    assert result.frontier_closed is False


def test_live_waves_without_a_deadline_are_unchanged(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    monotonic_calls = 0

    def monotonic():
        nonlocal monotonic_calls
        monotonic_calls += 1
        return 0.0

    pipeline = FBrefPipeline(
        control, raw, generic_writer=FakeWriter(), monotonic=monotonic
    )
    fetch_results = iter((WaveResult(claimed=1, fetched=1), WaveResult()))
    parse_results = iter((WaveResult(cohort_size=1, parsed=1), WaveResult()))
    pipeline.fetch_wave = lambda *_args, **_kwargs: next(fetch_results)
    pipeline.parse_wave = lambda *_args, **_kwargs: next(parse_results)

    result = pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="current-live",
        page_kinds=["match"],
        settings=_settings(),
        max_batches=14,
    )

    assert result.batches == 2
    assert result.frontier_closed is True
    assert result.deadline_reached is False
    # The clock is never consulted when no budget was given.
    assert monotonic_calls == 0


def test_live_waves_report_every_finished_batch_to_the_callback(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    fetch_results = iter((WaveResult(claimed=1, fetched=1), WaveResult()))
    parse_results = iter((WaveResult(cohort_size=1, parsed=1), WaveResult()))
    pipeline.fetch_wave = lambda *_args, **_kwargs: next(fetch_results)
    pipeline.parse_wave = lambda *_args, **_kwargs: next(parse_results)
    documents = []

    result = pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="current-live",
        page_kinds=["match"],
        settings=_settings(),
        max_batches=14,
        on_batch=documents.append,
    )

    assert [document["batches"] for document in documents] == [1, 2]
    assert documents[0]["fetch"]["fetched"] == 1
    # The callback fires as soon as a batch is merged, before the loop decides
    # the frontier is closed, so the last progress document is the aggregate
    # minus that final verdict.  That is the point: a killed runner leaves the
    # work it finished, not a claim about how the run ended.
    assert result.frontier_closed is True
    assert documents[-1]["frontier_closed"] is False
    assert documents[-1]["fetch"] == result.as_dict()["fetch"]
    assert documents[-1]["parse"] == result.as_dict()["parse"]


def test_a_failing_batch_callback_never_kills_the_wave(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    fetch_results = iter((WaveResult(claimed=1, fetched=1), WaveResult()))
    parse_results = iter((WaveResult(cohort_size=1, parsed=1), WaveResult()))
    pipeline.fetch_wave = lambda *_args, **_kwargs: next(fetch_results)
    pipeline.parse_wave = lambda *_args, **_kwargs: next(parse_results)

    def on_batch(_document):
        raise RuntimeError("the pipe is closed")

    result = pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="current-live",
        page_kinds=["match"],
        settings=_settings(),
        max_batches=14,
        on_batch=on_batch,
    )

    assert result.batches == 2
    assert result.frontier_closed is True


def test_live_runner_reuses_one_fetch_session_and_parses_after_each_raw_batch(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    events = []
    sessions = []
    fetch_results = iter((WaveResult(claimed=1, fetched=1), WaveResult()))
    parse_results = iter((WaveResult(cohort_size=1, parsed=1), WaveResult()))

    def fake_fetch(*args, _live_session, **kwargs):
        sessions.append(_live_session)
        events.append("fetch")
        _live_session.fetcher = object()
        _live_session.needs_clearance = False
        return next(fetch_results)

    def fake_parse(*args, **kwargs):
        events.append("parse")
        return next(parse_results)

    pipeline.fetch_wave = fake_fetch
    pipeline.parse_wave = fake_parse

    result = pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="current-live",
        page_kinds=["competition_index"],
        settings=_settings(),
        max_batches=80,
    )

    assert events == ["fetch", "parse", "fetch", "parse"]
    assert sessions[0] is sessions[1]
    assert result.batches == 2
    assert result.frontier_closed is True
    assert result.fetch.fetched == 1
    assert result.parse.parsed == 1


def test_current_live_run_reconciles_scope_once_after_all_waves(tmp_path):
    """Current claims remain scope-checked while global repair is deferred."""

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    events = []
    fetch_results = iter((WaveResult(claimed=1), WaveResult()))
    parse_results = iter((WaveResult(cohort_size=1, parsed=1), WaveResult()))

    def fetch_wave(*_args, **_kwargs):
        events.append("fetch")
        return next(fetch_results)

    def parse_wave(*_args, **_kwargs):
        events.append("parse")
        # This is the same request a real parser makes after it seeds scope.
        pipeline._reconcile_frontier_scope()
        return next(parse_results)

    pipeline.fetch_wave = fetch_wave
    pipeline.parse_wave = parse_wave
    def reconcile_frontier_scope(**_kwargs):
        events.append("scope_reconcile")
        return {"reopened": 1}

    control.reconcile_frontier_scope = reconcile_frontier_scope

    result = pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="current-live",
        page_kinds=["competition"],
        settings=_settings("current"),
        max_batches=2,
    )

    # The final repair reopened a target after the last zero-claim wave.
    assert result.frontier_closed is False
    assert events == ["fetch", "parse", "fetch", "parse", "scope_reconcile"]


def test_history_live_run_defers_scope_reconciliation_across_batches(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    events = []
    fetch_results = iter((WaveResult(claimed=1), WaveResult()))

    pipeline.fetch_wave = lambda *_args, **_kwargs: next(fetch_results)

    def parse_wave(*_args, **_kwargs):
        pipeline._reconcile_frontier_scope()
        return WaveResult(cohort_size=1, parsed=1)

    pipeline.parse_wave = parse_wave
    control.reconcile_frontier_scope = lambda **_kwargs: events.append(
        "scope_reconcile"
    )

    pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="history-live",
        page_kinds=["season"],
        settings=_settings("backfill"),
        max_batches=2,
    )

    assert events == ["scope_reconcile"]


def test_failed_current_live_run_still_reconciles_deferred_scope(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    events = []
    fetch_calls = 0

    def fetch_wave(*_args, **_kwargs):
        nonlocal fetch_calls
        fetch_calls += 1
        if fetch_calls == 2:
            raise FetchWaveError("second wave failed")
        return WaveResult(claimed=1)

    def parse_wave(*_args, **_kwargs):
        pipeline._reconcile_frontier_scope()
        return WaveResult(cohort_size=1, parsed=1)

    pipeline.fetch_wave = fetch_wave
    pipeline.parse_wave = parse_wave
    control.reconcile_frontier_scope = lambda **_kwargs: events.append(
        "scope_reconcile"
    )

    with pytest.raises(FetchWaveError, match="second wave failed"):
        pipeline.run_live_waves(
            str(uuid.uuid4()),
            worker_id="current-live",
            page_kinds=["competition"],
            settings=_settings("current"),
            max_batches=2,
        )

    assert events == ["scope_reconcile"]


def test_current_final_scope_reconcile_precedes_persistent_settlement(tmp_path):
    raw = _raw_store(tmp_path)
    control = PersistentFakeControl(raw)
    control.run["bytes_used"] = 120
    control.run["bytes_reserved"] = 10
    control._tail_reserved = 10
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    fetch_results = iter((WaveResult(claimed=1), WaveResult()))
    parse_calls = 0

    def fetch_wave(*_args, _live_session, **_kwargs):
        fetcher = PersistentFakeFetcher(control.events)
        fetcher.session_id = "deferred-current-session"
        _live_session.fetcher = fetcher
        _live_session.session_id = "deferred-current-session"
        _live_session.state = "active"
        _live_session.tail_reserved = True
        return next(fetch_results)

    def parse_wave(*_args, **_kwargs):
        nonlocal parse_calls
        parse_calls += 1
        if parse_calls == 1:
            pipeline._reconcile_frontier_scope()
            return WaveResult(cohort_size=1, parsed=1)
        return WaveResult()

    pipeline.fetch_wave = fetch_wave
    pipeline.parse_wave = parse_wave

    def reconcile_frontier_scope(**_kwargs):
        control.events.append("scope_reconcile")
        return {"reopened": 1}

    control.reconcile_frontier_scope = reconcile_frontier_scope

    pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="current-live",
        page_kinds=["competition"],
        settings=_persistent_settings(),
        max_batches=2,
    )

    expected = (
        "scope_reconcile",
        "provider_finalize",
        "tail_settle",
        "session_close",
        "persistent_reconcile",
    )
    positions = [control.events.index(event) for event in expected]
    assert positions == sorted(positions)


def test_nested_current_scope_deferral_cannot_report_false_closure(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    events = []
    fetch_results = iter((WaveResult(claimed=1), WaveResult()))
    parse_results = iter((WaveResult(cohort_size=1, parsed=1), WaveResult()))

    pipeline.fetch_wave = lambda *_args, **_kwargs: next(fetch_results)

    def parse_wave(*_args, **_kwargs):
        pipeline._reconcile_frontier_scope()
        return next(parse_results)

    pipeline.parse_wave = parse_wave

    def reconcile_frontier_scope(**_kwargs):
        events.append("scope_reconcile")
        return {"reopened": 1}

    control.reconcile_frontier_scope = reconcile_frontier_scope

    with pipeline._deferred_scope_reconcile():
        result = pipeline.run_live_waves(
            str(uuid.uuid4()),
            worker_id="current-live",
            page_kinds=["competition"],
            settings=_settings("current"),
            max_batches=2,
        )
        assert result.frontier_closed is False
        assert events == []

    assert events == ["scope_reconcile"]


def test_nested_current_deferral_keeps_true_closure_without_pending_repair(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    pipeline.fetch_wave = lambda *_args, **_kwargs: WaveResult()
    pipeline.parse_wave = lambda *_args, **_kwargs: WaveResult()

    with pipeline._deferred_scope_reconcile():
        result = pipeline.run_live_waves(
            str(uuid.uuid4()),
            worker_id="current-live",
            page_kinds=["competition"],
            settings=_settings("current"),
            max_batches=1,
        )

    assert result.frontier_closed is True


def test_live_runner_closes_near_deadline_session_before_offline_parse(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = PersistentFakeControl(raw)
    control.run["bytes_used"] = 120
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    class NearDeadlineFetcher:
        persistent_http_session = True

        def persistent_session_rollover_due(self, *, within_seconds=0):
            control.events.append(("deadline_probe", within_seconds))
            return within_seconds >= 600

        def finalize_metered_session(self):
            control.events.append("provider_finalize")
            return PersistentMeteredSessionReceipt(
                session_id="session-near-deadline",
                meter="proxy_filter_provider_path_v2",
                baseline_provider_bytes=0,
                page_provider_bytes=120,
                authoritative_provider_bytes=130,
                tail_provider_bytes=10,
            )

        def reset_clearance(self):
            control.events.append("rollover_reset")

    def fake_fetch(*_args, _live_session, **_kwargs):
        _live_session.fetcher = NearDeadlineFetcher()
        _live_session.session_id = "session-near-deadline"
        _live_session.needs_clearance = False
        _live_session.state = "active"
        _live_session.tail_reserved = True
        return WaveResult(claimed=1, fetched=1, budget_exhausted=True)

    def fake_parse(*_args, **_kwargs):
        control.events.append("offline_parse")
        return WaveResult(cohort_size=1, parsed=1)

    pipeline.fetch_wave = fake_fetch
    pipeline.parse_wave = fake_parse

    pipeline.run_live_waves(
        str(uuid.UUID(int=1)),
        worker_id="current-live",
        page_kinds=["competition_index"],
        settings=_persistent_settings(),
        max_batches=1,
    )

    assert ("deadline_probe", 600) in control.events
    assert control.events.index("provider_finalize") < control.events.index(
        "offline_parse"
    )
    assert control.events.index("session_close") < control.events.index(
        "offline_parse"
    )


@pytest.mark.parametrize("invalid", [False, True, 0, 81, 1.5, "1.5"])
def test_live_runner_accepts_only_strict_one_to_eighty_batches(
    tmp_path, invalid
):
    pipeline = FBrefPipeline(
        FakeControl(_raw_store(tmp_path)),
        _raw_store(tmp_path),
        generic_writer=FakeWriter(),
    )
    side_effects = []
    pipeline.control.get_run = lambda *_args, **_kwargs: side_effects.append(
        "get_run"
    )

    with pytest.raises(
        ValueError,
        match=r"max_batches must be (?:an integer|between 1 and 80)",
    ):
        pipeline.run_live_waves(
            str(uuid.uuid4()),
            worker_id="current-live",
            page_kinds=["match"],
            settings=_settings(),
            max_batches=invalid,
        )
    assert side_effects == []


@pytest.mark.parametrize("max_batches", [1, 80, "1", "80"])
def test_live_runner_accepts_int_and_templated_int_string(
    tmp_path, max_batches
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    pipeline.fetch_wave = lambda *_args, **_kwargs: WaveResult()
    pipeline.parse_wave = lambda *_args, **_kwargs: WaveResult()

    result = pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="current-live",
        page_kinds=["match"],
        settings=_settings(),
        max_batches=max_batches,
    )

    assert result.batches == 1


def test_productive_refreshes_do_not_accumulate_into_session_exhaustion(
    tmp_path,
):
    """A fresh session that serves a valid page is healthy. Its later expiry
    must not count together with earlier, independently productive sessions."""
    raw = _raw_store(tmp_path)
    control = BudgetAwareFakeControl(raw)
    control.run.update(
        request_limit=200,
        byte_limit=100 * 1024 * 1024,
    )
    run_id = str(uuid.UUID(int=1))

    def make_lease(number, epoch=1):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=2000 + number * 10 + epoch)),
            run_id=run_id,
            target_id=f"fbref:competition:{number}",
            logical_refresh_id=str(uuid.UUID(int=3000 + number)),
            canonical_url=(
                f"https://fbref.com/en/comps/{number}/history/x-Seasons"
            ),
            page_kind="competition",
            source_ids={"competition_id": str(number)},
            claim_token=str(uuid.UUID(int=4000 + number * 10 + epoch)),
            lease_epoch=epoch,
            attempt_number=epoch,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    initial = [make_lease(number) for number in (9, 12, 13, 14, 15)]
    retries = [make_lease(number, 2) for number in (12, 13, 14)]
    claims = iter((initial, *([retry] for retry in retries)))
    control.claim_targets = lambda *args, **kwargs: next(claims)

    class ProductiveThenRejectedFetcher:
        def __init__(self):
            self.session_number = 1
            self.session_fetches = 0
            self.reset_calls = 0

        def __enter__(self):
            control.events.append("fetcher_enter")
            return self

        def __exit__(self, *args):
            control.events.append("fetcher_exit")

        def ensure_clearance(self):
            control.events.append("browser")
            return True

        def reset_clearance(self):
            self.reset_calls += 1
            self.session_number += 1
            self.session_fetches = 0

        def fetch(self, url, **kwargs):
            self.session_fetches += 1
            control.events.append("http")
            if self.session_number <= 3 and self.session_fetches == 2:
                raise FetchError(
                    "FBref warm session was rejected after a valid page",
                    error_class="http_status",
                    http_status=403,
                    wire_bytes=200,
                    target_requests=1,
                    http_status_history=(403,),
                    latency_ms=100,
                )
            body = b"<html>ok</html>"
            browser_requests = 20 if self.session_fetches == 1 else 0
            return FetchResponse(
                url=url,
                status_code=200,
                body=body,
                headers={"etag": '"v1"'},
                latency_ms=10,
                http_wire_bytes=len(body) + 120,
                decoded_html_bytes=len(body),
                http_requests=1,
                http_status_history=(200,),
                browser_document_bytes=(500 if browser_requests else 0),
                browser_asset_bytes=(100 if browser_requests else 0),
                browser_requests=browser_requests,
                browser_bootstrap_attempts=(1 if browser_requests else 0),
            )

    fetcher = ProductiveThenRejectedFetcher()
    factory_calls = []

    def factory(*args):
        factory_calls.append(args)
        return fetcher

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=factory,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["competition"],
        settings=PipelineSettings(
            run_type="current",
            request_limit=200,
            byte_limit=100 * 1024 * 1024,
            shard_size=5,
            request_reservation_bytes=4 * 1024 * 1024,
            domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
        ),
    )

    assert len(factory_calls) == 1
    assert fetcher.session_number == 4
    assert fetcher.reset_calls == 3
    assert control.events.count("session_open") == 4
    assert [item[1]["requests"] for item in control.reservations] == [
        82,
        2,
        82,
        2,
        82,
        2,
        82,
        2,
    ]
    assert control.run["requests_used"] == 88
    assert control.run["requests_reserved"] == 0
    assert result.requests == 88
    assert result.fetched == 5
    assert result.requeued_dead_clearance == 3
    assert result.requeued_session_exhaustion == 0
    assert result.budget_exhausted is False
    assert result.failures == []
    assert len(control.failed) == 3
    assert all(item[1]["session_retry"] for item in control.failed)


def test_parse_wave_holds_publication_fence_through_external_writes(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    events = []
    guarded = False

    @contextmanager
    def guard(run_id, *, source="fbref"):
        nonlocal guarded
        assert source == "fbref"
        events.append(f"guard:{run_id}:enter")
        guarded = True
        try:
            yield {"owner_run_id": run_id, "active": True}
        finally:
            guarded = False
            events.append(f"guard:{run_id}:exit")

    def persist(run_id, **_kwargs):
        assert guarded is True
        events.append(f"persist:{run_id}")
        return WaveResult(parsed=1)

    control.guard_publication_lock = guard
    pipeline._parse_wave_under_publication_guard = persist
    run_id = str(uuid.uuid4())

    result = pipeline.parse_wave(
        run_id,
        page_kinds=["match"],
        settings=_settings(),
    )

    assert result.parsed == 1
    assert events == [
        f"guard:{run_id}:enter",
        f"persist:{run_id}",
        f"guard:{run_id}:exit",
    ]


def test_1501_pages_roll_over_into_multiple_exact_persistent_sessions():
    events = []

    class Fetcher:
        persistent_http_session = True

        def __init__(self):
            self.now = 0.0
            self.total = 0
            self.baseline = 0
            self.pages = 0
            self.deadline = 0.0
            self.session_id = None

        def begin_metered_session(self, session_id):
            self.session_id = session_id
            self.baseline = self.total
            self.pages = 0
            self.deadline = self.now + PERSISTENT_SESSION_MAX_AGE_SECONDS
            events.append(("begin", session_id))
            return self.baseline

        def persistent_session_rollover_due(self, *, within_seconds=0):
            assert within_seconds >= 0
            return self.now >= self.deadline

        def record_page(self):
            self.total += 10
            self.pages += 1
            self.now += 6.1

        def finalize_metered_session(self):
            self.total += 1
            return PersistentMeteredSessionReceipt(
                session_id=self.session_id,
                meter="proxy_filter_provider_path_v2",
                baseline_provider_bytes=self.baseline,
                page_provider_bytes=self.pages * 10,
                authoritative_provider_bytes=self.pages * 10 + 1,
                tail_provider_bytes=1,
            )

        def reset_clearance(self):
            events.append(("reset", self.session_id))

    class Control:
        def __init__(self):
            self.receipts = []

        def reserve_clearance_session_tail(self, *_args, **_kwargs):
            return None

        def settle_clearance_session_tail(self, session_id, receipt):
            assert receipt.session_id == session_id
            self.receipts.append(receipt)
            return {"terminal": False}

        def close_clearance_session(self, session_id, *, status):
            events.append(("close", session_id, status))

    fetcher = Fetcher()
    control = Control()
    live = _LiveFetchSession(fetcher=fetcher, persistent_enabled=True)

    for page in range(1501):
        if page == 0 or live.rollover_if_due(control):
            session_id = f"session-{len(control.receipts) + 1}"
            live.attach_control_session(session_id)
            live.begin_persistent(control, run_id="run-1", tail_bytes=100)
        fetcher.record_page()
    live.finalize(control, status="closed")

    assert len(control.receipts) == 2
    assert sum(item.page_provider_bytes for item in control.receipts) == 15010
    assert sum(item.tail_provider_bytes for item in control.receipts) == 2
    first_close = events.index(("close", "session-1", "closed"))
    second_begin = events.index(("begin", "session-2"))
    assert first_close < second_begin


def test_session_refresh_exhaustion_requeues_untouched_without_false_failures(
    tmp_path,
):
    """The wave ends only on evidence about the source, not about one page.

    A single target that uses up its re-solves is deferred and the wave keeps
    working (see the stubborn-page test below).  What ends the wave is
    MAX_CLEARANCE_EXHAUSTED_TARGETS of them back to back with no page fetched
    in between -- then the pages it never touched go back untouched.
    """
    raw = _raw_store(tmp_path)
    control = BudgetAwareFakeControl(raw)
    control.run.update(
        request_limit=1600,
        byte_limit=400 * 1024 * 1024,
    )
    run_id = str(uuid.UUID(int=1))

    def make_lease(number, epoch=1):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=7000 + number * 10 + epoch)),
            run_id=run_id,
            target_id=f"fbref:competition:{number}",
            logical_refresh_id=str(uuid.UUID(int=8000 + number)),
            canonical_url=(
                f"https://fbref.com/en/comps/{number}/history/x-Seasons"
            ),
            page_kind="competition",
            source_ids={"competition_id": str(number)},
            claim_token=str(uuid.UUID(int=9000 + number * 10 + epoch)),
            lease_epoch=epoch,
            attempt_number=epoch,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    rejected = [
        make_lease(number)
        for number in (9, 12, 13, 15, 16)
    ]
    untouched = make_lease(14)
    first = rejected[0]
    claims = iter(
        (
            [*rejected, untouched],
            *(
                [make_lease(number, epoch)]
                for number in (9, 12, 13, 15, 16)
                for epoch in range(
                    2, MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 2
                )
            ),
        )
    )
    control.claim_targets = lambda *args, **kwargs: next(claims)
    factories = 0

    def factory(*_):
        nonlocal factories
        factories += 1
        return FakeClearanceRejectedFetcher(
            control.events,
            browser_requests=20,
        )

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=factory,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    with pytest.raises(
        FetchWaveError,
        match=(
            "clearance_session_refreshes_exhausted="
            f"{MAX_CONSECUTIVE_CLEARANCE_REFRESHES}"
        ),
    ):
        pipeline.fetch_wave(
            run_id,
            worker_id="worker-1",
            page_kinds=["competition"],
            settings=PipelineSettings(
                run_type="current",
                request_limit=1600,
                byte_limit=400 * 1024 * 1024,
                shard_size=4,
                request_reservation_bytes=4 * 1024 * 1024,
                domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
            ),
        )

    # Every re-solve per exhausted target, and the wave stops only at the
    # MAX_CLEARANCE_EXHAUSTED_TARGETS-th such target -- the rejected attempts
    # scale with the tolerance, never a browser per remaining page.
    assert control.run["requests_reserved"] == 0
    assert len(control.failed) == (MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 1) * (
        MAX_CLEARANCE_EXHAUSTED_TARGETS
    )
    assert (
        sum(
            1
            for lease, _ in control.failed
            if lease.logical_refresh_id == first.logical_refresh_id
        )
        == MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 1
    )
    assert control.events.count(f"requeue:{untouched.target_id}") == 1
    assert not any(
        lease.target_id == untouched.target_id
        for lease, _ in control.failed
    )


def test_one_stubborn_page_is_deferred_instead_of_discarding_the_wave(
    tmp_path,
):
    """Live 17.08: 71 targets met a 403, 58 of them came back on the first
    re-solve -- the fresh clearance is good, the page is not.  Four used up
    their re-solves, and each one discarded the whole wave it was in, so the
    pages already fetched never reached publication.  A target that cannot be
    had is a target-level failure: defer it with backoff and keep fetching.
    """

    raw = _raw_store(tmp_path)
    control = BudgetAwareFakeControl(raw)
    control.run.update(
        request_limit=400,
        byte_limit=100 * 1024 * 1024,
    )
    run_id = str(uuid.UUID(int=1))

    def make_lease(number, epoch=1):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=5000 + number * 10 + epoch)),
            run_id=run_id,
            target_id=f"fbref:competition:{number}",
            logical_refresh_id=str(uuid.UUID(int=6000 + number)),
            canonical_url=(
                f"https://fbref.com/en/comps/{number}/history/x-Seasons"
            ),
            page_kind="competition",
            source_ids={"competition_id": str(number)},
            claim_token=str(uuid.UUID(int=6500 + number * 10 + epoch)),
            lease_epoch=epoch,
            attempt_number=epoch,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    stubborn = make_lease(9)
    claims = iter(
        (
            [stubborn, make_lease(12), make_lease(13)],
            *(
                [make_lease(9, epoch)]
                for epoch in range(
                    2, MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 2
                )
            ),
        )
    )
    control.claim_targets = lambda *args, **kwargs: next(claims)

    class StubbornPageFetcher:
        """403s one URL on every clearance, serves every other page."""

        def __init__(self):
            self.session_fetches = 0
            self.reset_calls = 0

        def __enter__(self):
            control.events.append("fetcher_enter")
            return self

        def __exit__(self, *args):
            control.events.append("fetcher_exit")

        def ensure_clearance(self):
            control.events.append("browser")
            self.session_fetches = 0
            return True

        def reset_clearance(self):
            self.reset_calls += 1

        def fetch(self, url, **kwargs):
            self.session_fetches += 1
            control.events.append("http")
            if "/comps/9/" in url:
                raise FetchError(
                    "FBref warm session was rejected",
                    error_class="http_status",
                    http_status=403,
                    wire_bytes=200,
                    browser_document_bytes=500,
                    browser_asset_bytes=100,
                    browser_requests=20,
                    browser_bootstrap_attempts=1,
                    target_requests=1,
                    http_status_history=(403,),
                    latency_ms=100,
                )
            body = b"<html>ok</html>"
            browser_requests = 20 if self.session_fetches == 1 else 0
            return FetchResponse(
                url=url,
                status_code=200,
                body=body,
                headers={"etag": '"v1"'},
                latency_ms=10,
                http_wire_bytes=len(body) + 120,
                decoded_html_bytes=len(body),
                http_requests=1,
                http_status_history=(200,),
                browser_document_bytes=(500 if browser_requests else 0),
                browser_asset_bytes=(100 if browser_requests else 0),
                browser_requests=browser_requests,
                browser_bootstrap_attempts=(1 if browser_requests else 0),
            )

    fetcher = StubbornPageFetcher()
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *args: fetcher,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["competition"],
        settings=PipelineSettings(
            run_type="current",
            request_limit=400,
            byte_limit=100 * 1024 * 1024,
            shard_size=4,
            request_reservation_bytes=4 * 1024 * 1024,
            domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
        ),
    )

    # The pages behind the stubborn one are the whole point: they were fetched
    # and the wave carries no failure, so its run can still publish.
    assert result.fetched == 2
    assert result.failures == []
    assert result.deferred_dead_clearance == 1
    assert result.deferred_session_failures == 1
    assert result.requeued_session_exhaustion == 0
    assert result.budget_exhausted is False

    stubborn_failures = [
        kwargs
        for lease, kwargs in control.failed
        if lease.target_id == stubborn.target_id
    ]
    assert len(stubborn_failures) == MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 1
    # Every refresh before the last keeps the target in this run; the last
    # returns it with backoff instead of buying it another paid session here.
    assert [
        kwargs.get("session_retry", False) for kwargs in stubborn_failures
    ] == [True] * MAX_CONSECUTIVE_CLEARANCE_REFRESHES + [False]
    # requeue=True is what drops the target from this run: it closes the run
    # target as 'skipped', which claim_targets will not take again.  It also
    # clears retry_after, so no delay may be claimed here -- pinned by
    # test_requeued_failure_clears_backoff_and_skips_this_runs_target.
    assert stubborn_failures[-1]["requeue"] is True
    assert stubborn_failures[-1]["permanent"] is False
    assert (
        stubborn_failures[-1]["retry_delay_seconds"]
        == CLEARANCE_EXHAUSTED_RETRY_DELAY_SECONDS
        == 0
    )
    # The wave never asks for the deferred target again: the claim iterator is
    # exhausted, so a third claim would raise StopIteration instead.
    assert next(claims, None) is None
    assert not any(
        lease.target_id != stubborn.target_id for lease, _ in control.failed
    )


def test_recovery_on_third_refresh_keeps_the_wave_productive(tmp_path):
    """Since 19.11 the residential exits mix clean and Cloudflare-looped IPs:
    one drawn exit may reject a clearance that only the next exit accepts.
    A target that needs a third re-solve (past the old limit of two) must
    still fetch, and a cohort of such targets must publish, not die."""

    raw = _raw_store(tmp_path)
    control = BudgetAwareFakeControl(raw)
    control.run.update(
        request_limit=1600,
        byte_limit=400 * 1024 * 1024,
    )
    run_id = str(uuid.UUID(int=1))

    def make_lease(number, epoch=1):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=7600 + number * 10 + epoch)),
            run_id=run_id,
            target_id=f"fbref:competition:{number}",
            logical_refresh_id=str(uuid.UUID(int=8600 + number)),
            canonical_url=(
                f"https://fbref.com/en/comps/{number}/history/x-Seasons"
            ),
            page_kind="competition",
            source_ids={"competition_id": str(number)},
            claim_token=str(uuid.UUID(int=9600 + number * 10 + epoch)),
            lease_epoch=epoch,
            attempt_number=epoch,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    numbers = (9, 12, 13)
    claims = iter(
        (
            [make_lease(number) for number in numbers],
            *(
                [make_lease(number, epoch)]
                for number in numbers
                for epoch in (2, 3, 4)
            ),
        )
    )
    control.claim_targets = lambda *args, **kwargs: next(claims)

    class ThirdRefreshRecoversFetcher:
        """Clearance fails twice per URL, then the page is served."""

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def ensure_clearance(self):
            return True

        def reset_clearance(self):
            return None

        def __init__(self):
            self.attempts = {}

        def fetch(self, url, **kwargs):
            count = self.attempts.get(url, 0)
            self.attempts[url] = count + 1
            if count < 3:
                raise FetchError(
                    "FBref clearance was not granted",
                    error_class="clearance_failed",
                    wire_bytes=200,
                    browser_document_bytes=500,
                    browser_asset_bytes=100,
                    browser_requests=20,
                    browser_bootstrap_attempts=1,
                    target_requests=1,
                    latency_ms=100,
                )
            body = b"<html>ok</html>"
            return FetchResponse(
                url=url,
                status_code=200,
                body=body,
                headers={"etag": '"v1"'},
                latency_ms=10,
                http_wire_bytes=len(body) + 120,
                decoded_html_bytes=len(body),
                http_requests=1,
                http_status_history=(200,),
                browser_document_bytes=0,
                browser_asset_bytes=0,
                browser_requests=0,
                browser_bootstrap_attempts=0,
            )

    fetcher = ThirdRefreshRecoversFetcher()
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *args: fetcher,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["competition"],
        settings=PipelineSettings(
            run_type="current",
            request_limit=1600,
            byte_limit=400 * 1024 * 1024,
            shard_size=4,
            request_reservation_bytes=4 * 1024 * 1024,
            domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
        ),
    )

    # Every target exhausted the old two-refresh limit and recovered on the
    # third; on the previous constants this cohort died with
    # clearance_session_refreshes_exhausted and fetched nothing.
    assert result.fetched == 3
    assert result.failures == []
    assert result.deferred_session_failures == 0
    assert result.requeued_session_exhaustion == 0
    # Only the intermediate failed attempts are recorded (three per target);
    # no target ends the wave failed or deferred.
    assert len(control.failed) == 3 * 3


@pytest.mark.parametrize("request_limit", [100, 119])
def test_dead_clearance_at_budget_boundary_stops_cleanly(
    tmp_path, request_limit
):
    """The live canary had 50 good pages, then a third 403 with only two
    requests left. That is a clean budget boundary, not permission to open a
    fourth browser and not a false refresh-exhaustion failure."""

    raw = _raw_store(tmp_path)
    control = BudgetAwareFakeControl(raw)
    control.run.update(
        request_limit=request_limit,
        requests_used=35,
        byte_limit=100 * 1024 * 1024,
    )
    run_id = str(uuid.UUID(int=1))

    def make_lease(attempt, target, refresh, epoch):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=attempt)),
            run_id=run_id,
            target_id=target,
            logical_refresh_id=str(uuid.UUID(int=refresh)),
            canonical_url="https://fbref.com/en/comps/9/history/x-Seasons",
            page_kind="competition",
            source_ids={"competition_id": "9"},
            claim_token=str(uuid.UUID(int=attempt + 100)),
            lease_epoch=epoch,
            attempt_number=epoch,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    first = make_lease(171, "fbref:competition:9", 181, 1)
    untouched = make_lease(172, "fbref:competition:12", 182, 1)
    retry_one = make_lease(173, first.target_id, 181, 2)
    retry_two = make_lease(174, first.target_id, 181, 3)
    claims = iter(([first, untouched], [retry_one], [retry_two]))
    control.claim_targets = lambda *args, **kwargs: next(claims)
    factories = 0

    def factory(*_):
        nonlocal factories
        factories += 1
        return FakeClearanceRejectedFetcher(
            control.events,
            browser_requests=20,
        )

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=factory,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["competition"],
        settings=PipelineSettings(
            run_type="current",
            request_limit=request_limit,
            byte_limit=100 * 1024 * 1024,
            shard_size=4,
            request_reservation_bytes=4 * 1024 * 1024,
            domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
        ),
    )

    assert factories == 3
    assert control.run["requests_used"] == 98
    assert control.run["requests_reserved"] == 0
    assert len(control.reservations) == 3
    assert result.failures == []
    assert result.budget_exhausted is True
    assert result.requeued_at_budget == 2
    assert result.requeued_session_exhaustion == 0
    assert result.requeued_dead_clearance == 3
    assert len(control.failed) == 3
    assert control.failed[-1][1]["requeue"] is True
    assert all(
        lease.logical_refresh_id == first.logical_refresh_id
        for lease, _ in control.failed
    )
    assert control.events.count(f"requeue:{untouched.target_id}") == 1


def test_a_late_re_solve_reserves_the_rotations_it_can_still_afford():
    """A daily run reserves four proxy rotations for a clearance, but a solve
    measures ~19 requests. Demanding all four before a mid-run re-solve ended
    every run with ~40 % of its request budget unspent (#1129)."""

    daily = PipelineSettings(
        run_type="current",
        request_limit=200,
        byte_limit=100 * 1024 * 1024,
        shard_size=25,
    )
    assert daily.bootstrap_request_reservation == 80

    plenty = 90 * 1024 * 1024
    assert affordable_clearance_reservation(
        daily, request_remaining=200, byte_remaining=plenty
    ) == (80, 16 * 1024 * 1024)
    # 78 left: the old guard needed 82 and stopped the run right here.
    assert affordable_clearance_reservation(
        daily, request_remaining=78, byte_remaining=plenty
    ) == (60, 12 * 1024 * 1024)
    assert affordable_clearance_reservation(
        daily, request_remaining=25, byte_remaining=plenty
    ) == (20, 4 * 1024 * 1024)
    # One solve plus one target is the floor; below it the ceiling is real.
    assert (
        affordable_clearance_reservation(
            daily, request_remaining=21, byte_remaining=plenty
        )
        is None
    )
    # Bytes bind the same way.
    assert affordable_clearance_reservation(
        daily, request_remaining=200, byte_remaining=13 * 1024 * 1024
    ) == (20, 4 * 1024 * 1024)
    assert (
        affordable_clearance_reservation(
            daily, request_remaining=200, byte_remaining=12 * 1024 * 1024
        )
        is None
    )
    assert (
        affordable_clearance_reservation(
            daily, request_remaining=200, byte_remaining=8 * 1024 * 1024
        )
        is None
    )

    # A run that only ever reserved one solve keeps its old boundary exactly.
    small = PipelineSettings(
        run_type="current",
        request_limit=120,
        byte_limit=100 * 1024 * 1024,
        shard_size=4,
    )
    assert small.bootstrap_request_reservation == 20
    assert affordable_clearance_reservation(
        small, request_remaining=22, byte_remaining=plenty
    ) == (20, 4 * 1024 * 1024)
    assert (
        affordable_clearance_reservation(
            small, request_remaining=21, byte_remaining=plenty
        )
        is None
    )


def test_a_warm_session_failure_late_in_a_run_re_solves_on_a_smaller_budget(
    tmp_path,
):
    """The run had 78 requests left and a dead warm session. It could pay for
    three rotations, but the guard asked for four and handed the rest of the
    shard back — 2-10 times a day, on the drain runner too (#1129)."""

    raw = _raw_store(tmp_path)
    control = BudgetAwareFakeControl(raw)
    control.run.update(
        request_limit=200,
        requests_used=40,
        byte_limit=100 * 1024 * 1024,
    )
    run_id = str(uuid.UUID(int=1))

    def make_lease(attempt, target, refresh, epoch):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=attempt)),
            run_id=run_id,
            target_id=target,
            logical_refresh_id=str(uuid.UUID(int=refresh)),
            canonical_url="https://fbref.com/en/comps/",
            page_kind="competition_index",
            source_ids={"competition_index": "all"},
            claim_token=str(uuid.UUID(int=attempt + 100)),
            lease_epoch=epoch,
            attempt_number=epoch,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    warm_up = make_lease(191, "fbref:competition_index:all", 191, 1)
    rejected = make_lease(192, "fbref:competition_index:all", 192, 1)
    retry = make_lease(193, rejected.target_id, 192, 2)
    claims = iter(([warm_up, rejected], [retry]))
    control.claim_targets = lambda *args, **kwargs: next(claims)

    class LateFailureFetcher:
        """The clearance spends its whole allowance, then the session dies."""

        def __init__(self, events):
            self.events = events
            self.calls = 0

        def __enter__(self):
            self.events.append("fetcher_enter")
            return self

        def __exit__(self, *args):
            self.events.append("fetcher_exit")

        def ensure_clearance(self):
            self.events.append("browser")
            return True

        def fetch(self, url, **kwargs):
            self.calls += 1
            self.events.append("http")
            if self.calls == 2:
                raise FetchError(
                    "FBref warm session lost its connection",
                    error_class="warm_session_connection",
                    http_status=None,
                    wire_bytes=200,
                    browser_requests=0,
                    target_requests=1,
                    http_requests=1,
                    http_status_history=(),
                    latency_ms=100,
                )
            body = b"<html>ok</html>"
            http_requests = 78 if self.calls == 1 else 1
            return FetchResponse(
                url=url,
                status_code=200,
                body=body,
                headers={"etag": '"v1"'},
                latency_ms=10,
                http_wire_bytes=len(body) + 120,
                decoded_html_bytes=len(body),
                http_requests=http_requests,
                http_status_history=(200,) * http_requests,
                browser_document_bytes=500,
                browser_asset_bytes=100,
                browser_requests=1,
                browser_bootstrap_attempts=1,
            )

    allowances = []

    def factory(proxy_file, max_browser_requests, max_browser_bytes):
        allowances.append((max_browser_requests, max_browser_bytes))
        return LateFailureFetcher(control.events)

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=factory,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["competition_index"],
        settings=PipelineSettings(
            run_type="current",
            request_limit=200,
            byte_limit=100 * 1024 * 1024,
            shard_size=4,
            domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
        ),
    )

    # The wave finished its shard instead of returning it at a false ceiling.
    assert result.budget_exhausted is False
    assert result.requeued_at_budget == 0
    assert result.requeued_dead_clearance == 1
    assert result.failures == []
    # First solve got the full reservation, the re-solve got what still fit,
    # and the transport was rebuilt so it cannot outspend the smaller booking.
    assert allowances == [(80, 16 * 1024 * 1024), (60, 12 * 1024 * 1024)]
    assert control.reservations[-1][1]["requests"] == 62
    assert control.run["requests_used"] <= 200


def test_canary_that_hits_its_budget_requeues_and_ends_clean(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.UUID(int=1))
    requeued = []

    def lease(number, target_id):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=30 + number)),
            run_id=run_id,
            target_id=target_id,
            logical_refresh_id=str(uuid.UUID(int=40 + number)),
            canonical_url=f"https://fbref.com/en/comps/{number}/history/x-Seasons",
            page_kind="competition",
            source_ids={"competition_id": str(number)},
            claim_token=str(uuid.UUID(int=50 + number)),
            lease_epoch=1,
            attempt_number=1,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    leases = [lease(9, "fbref:competition:9"), lease(12, "fbref:competition:12")]
    control.claim_targets = lambda *args, **kwargs: leases

    def out_of_budget(*args, **kwargs):
        raise BudgetExceeded("request budget exhausted")

    control.reserve_budget = out_of_budget
    control.requeue_unfetched_targets = lambda items: (
        requeued.extend(items) or len(items)
    )
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeFetcher(control.events, b"<html>ok</html>"),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["competition"],
        settings=PipelineSettings(
            run_type="current",
            request_limit=100,
            byte_limit=50 * 1024 * 1024,
            shard_size=4,
            domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
        ),
    )

    assert result.failures == []
    assert result.budget_exhausted is True
    assert result.requeued_at_budget == 2
    assert [item.target_id for item in requeued] == [
        "fbref:competition:9",
        "fbref:competition:12",
    ]


def test_production_safety_circuit_exhaustion_is_loud_after_requeue(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    run_id = str(uuid.UUID(int=1))
    requeued = []
    lease = TargetLease(
        attempt_id=str(uuid.UUID(int=71)),
        run_id=run_id,
        target_id="fbref:competition:9",
        logical_refresh_id=str(uuid.UUID(int=72)),
        canonical_url="https://fbref.com/en/comps/9/history/x-Seasons",
        page_kind="competition",
        source_ids={"competition_id": "9"},
        claim_token=str(uuid.UUID(int=73)),
        lease_epoch=1,
        attempt_number=1,
        leased_by="worker-1",
        lease_expires_at=NOW + timedelta(minutes=10),
    )
    control.claim_targets = lambda *args, **kwargs: [lease]
    control.reserve_budget = lambda *args, **kwargs: (_ for _ in ()).throw(
        BudgetExceeded("request safety circuit exhausted")
    )
    control.requeue_unfetched_targets = lambda items: (
        requeued.extend(items) or len(items)
    )
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeFetcher(control.events, b"<html>ok</html>"),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    with pytest.raises(FetchWaveError, match="production_safety_circuit_exhausted"):
        pipeline.fetch_wave(
            run_id,
            worker_id="worker-1",
            page_kinds=["competition"],
            settings=PipelineSettings(
                run_type="current",
                request_limit=4096,
                byte_limit=2048 * 1024 * 1024,
                shard_size=25,
                domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
            ),
        )

    assert [item.target_id for item in requeued] == [lease.target_id]


def test_the_browser_may_only_spend_the_requests_the_run_reserved(tmp_path):
    """The bootstrap reservation is what the browser is allowed to spend, so it
    also decides how many stalled exit IPs a wave can survive. Handing the
    transport a cap the run never reserved is how a wave overspent its ceiling."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    captured = {}

    def factory(
        proxy_file,
        max_browser_requests,
        max_browser_bytes,
    ):
        captured["proxy_file"] = proxy_file
        captured["max_browser_requests"] = max_browser_requests
        captured["max_browser_bytes"] = max_browser_bytes
        return FakeFetcher(control.events, b"<html>ok</html>")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=factory,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )
    settings = PipelineSettings(
        run_type="current",
        request_limit=200,
        byte_limit=100 * 1024 * 1024,
        shard_size=4,
        request_reservation_bytes=7 * 1024 * 1024,
        domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
        bootstrap_request_reservation=80,
        proxy_file="/opt/airflow/proxys.txt",
    )

    pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition_index"],
        settings=settings,
    )

    assert captured["max_browser_requests"] == 80
    assert captured["max_browser_bytes"] == 16 * 1024 * 1024
    assert control.reservations[0][1]["requests"] == 82
    assert control.reservations[0][1]["bytes_"] == 23 * 1024 * 1024


def test_empty_wave_reads_target_counts_without_the_full_run_summary(tmp_path):
    """An empty claim must not drag the full-frontier scope rollup into the
    hot path of every batch: ``get_run_summary`` recomputes it, the narrow
    accessor does not (#1319)."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.claim_targets = lambda *args, **kwargs: []
    control.create_due_run_cohort = lambda *args, **kwargs: []
    control.get_run_target_counts = lambda *args, **kwargs: {"succeeded": 7}

    def forbidden_summary(*_args, **_kwargs):
        raise AssertionError("fetch_wave must not call get_run_summary")

    control.get_run_summary = forbidden_summary

    def forbidden_fetcher(*_):
        raise AssertionError("no fetcher for an empty wave")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=forbidden_fetcher,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition"],
        settings=_settings(),
    )

    assert result.claimed == 0
    assert result.failures == []


def test_a_wave_after_the_budget_stop_no_ops_instead_of_raising(tmp_path):
    """The wave that follows a budget stop claims nothing, because the run handed
    its targets back to the queue. Counting those 'skipped' targets as unfinished
    made it raise — so a run that spent its budget still went red."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.claim_targets = lambda *args, **kwargs: []
    control.create_due_run_cohort = lambda *args, **kwargs: []
    control.get_run_target_counts = lambda *args, **kwargs: {
        "succeeded": 11,
        "skipped": 14,
    }

    def forbidden(*_):
        raise AssertionError("no fetcher for an empty wave")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=forbidden,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition"],
        settings=_settings(),
    )

    assert result.claimed == 0
    assert result.failures == []


def test_a_resumed_run_with_terminally_failed_targets_no_ops_instead_of_deadlocking(
    tmp_path,
):
    """A 'failed' target is terminal for its run: it is not claimable and can
    never re-enter this run's cohort, while the page itself is already back in
    the frontier for later runs. Counting it as unfinished deadlocked every
    resumed run on the same FetchWaveError forever (#1102)."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.claim_targets = lambda *args, **kwargs: []
    control.create_due_run_cohort = lambda *args, **kwargs: []
    control.get_run_target_counts = lambda *args, **kwargs: {
        "succeeded": 29,
        "skipped": 20,
        "failed": 1,
    }

    def forbidden(*_):
        raise AssertionError("no fetcher for an empty wave")

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=forbidden,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition"],
        settings=_settings(),
    )

    assert result.claimed == 0
    assert result.failures == []


def test_a_wave_with_claimable_backlog_still_raises_the_unfinished_gate(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.claim_targets = lambda *args, **kwargs: []
    control.create_due_run_cohort = lambda *args, **kwargs: []
    control.get_run_target_counts = lambda *args, **kwargs: {
        "succeeded": 1,
        "pending": 2,
        "leased": 1,
    }
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    with pytest.raises(FetchWaveError, match="3 unfinished"):
        pipeline.fetch_wave(
            str(uuid.UUID(int=1)),
            worker_id="worker-1",
            page_kinds=["competition"],
            settings=_settings(),
        )


def test_the_bootstrap_allowance_follows_the_run_budget_everywhere():
    """The fetch wave runs in a subprocess that rebuilds its settings from the
    command line, so an allowance computed only in the DAG never reached the
    browser. Deriving it from the run's own budget keeps every caller in step."""
    daily = PipelineSettings(run_type="current", request_limit=200)
    backfill = PipelineSettings(run_type="backfill", request_limit=25)

    assert daily.bootstrap_request_reservation == 80
    assert backfill.bootstrap_request_reservation == 20


def test_a_failed_validation_leaves_the_run_open_for_its_retry(tmp_path):
    """A finished run is terminal. Marking it failed on the first validation
    error made every retry of the task impossible: the retry re-validated
    cleanly and then died on 'run cannot finish as succeeded'. The DAG's failure
    callback aborts the run when the DAG itself gives up — that is the only
    point at which the outcome is known."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary["session_metrics"] = {"max_bootstraps_per_session": 25}
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    run_id = str(uuid.uuid4())

    with pytest.raises(RunValidationError):
        pipeline.validate_and_finish(run_id)
    assert not [event for event in control.events if event.startswith("finish:")]

    # The gate now passes (the operator fixed what it caught): the same run must
    # be able to finish green.
    summary["session_metrics"] = {"max_bootstraps_per_session": 1}
    pipeline.validate_and_finish(run_id)

    assert "finish:True" in control.events


def _historical_competition_seed(tmp_path, *, existing=None, page_kind="competition"):
    """Seed one link with ``historical=True`` and return the prepared target."""

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    parent = page_target_from_link(DiscoveredPageLink(
        page_kind="season",
        canonical_url="https://fbref.com/en/comps/9/1930-1931/x-Stats",
        source_ids={"competition_id": "9", "season_id": "1930-1931"},
    ))
    _, parent_record = _commit_for_parse(raw, parent, "<html></html>")
    if page_kind == "competition":
        link = DiscoveredPageLink(
            page_kind="competition",
            canonical_url="https://fbref.com/en/comps/9/history/x",
            source_ids={"competition_id": "9"},
        )
    else:
        link = DiscoveredPageLink(
            page_kind="squad",
            canonical_url=(
                "https://fbref.com/en/squads/0000000a/1930-1931/Team-Stats"
            ),
            source_ids={
                "squad_id": "0000000a",
                "squad_discriminator": "0000000a",
                "competition_id": "9",
                "season_id": "1930-1931",
            },
        )
    if existing is not None:
        control.frontier[page_target_from_link(link).target_id] = dict(existing)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    seeded, skipped = pipeline._seed_links(
        [link],
        historical=True,
        parent_record=parent_record,
    )

    assert (seeded, skipped) == (1, 0)
    targets, _ = control.frontier_batches[0]
    assert len(targets) == 1
    return targets[0]


def test_historical_seed_keeps_live_competition_policy(tmp_path):
    target = _historical_competition_seed(
        tmp_path,
        existing={
            "target_id": "fbref:competition:9",
            "page_kind": "competition",
            "refresh_policy": "weekly",
            "priority": 90,
            "next_fetch_at": NOW,
            "state": "fetched",
        },
    )

    assert target.refresh_policy == "weekly"
    assert target.priority == 90
    assert target.next_fetch_at == NOW


def test_historical_seed_creates_unknown_competition_as_historical(tmp_path):
    target = _historical_competition_seed(tmp_path)

    assert target.refresh_policy == "historical_once"
    assert target.priority == 10


def test_historical_seed_leaves_one_shot_competition_alone(tmp_path):
    target = _historical_competition_seed(
        tmp_path,
        existing={
            "target_id": "fbref:competition:9",
            "page_kind": "competition",
            "refresh_policy": "historical_once",
            "priority": 10,
            "next_fetch_at": None,
            "state": "queued",
        },
    )

    assert target.refresh_policy == "historical_once"


def test_historical_seed_still_downgrades_unguarded_squad(tmp_path):
    target = _historical_competition_seed(
        tmp_path,
        page_kind="squad",
        existing={
            "target_id": "fbref:squad:0000000a",
            "page_kind": "squad",
            "refresh_policy": "monthly",
            "priority": 40,
            "next_fetch_at": NOW,
            "state": "fetched",
        },
    )

    assert target.refresh_policy == "historical_once"


def test_oversized_discovery_batch_is_split_targets_before_edges(tmp_path):
    """Страница с >1000 ссылок больше не отвергается целиком.

    Опечатанный store отвергает батч выше потолка, а не режет его, поэтому
    одна страница статистики крупного турнира роняла разбор навсегда — вместе
    с recovery-волной суточного рана.
    """

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    calls = []

    def record(*, targets, provenance):
        calls.append((len(targets), len(provenance)))
        return {"target_count": len(targets), "provenance_count": len(provenance)}

    control.upsert_frontier_discovery_batch = record
    limit = pipeline_module._DISCOVERY_TARGET_BATCH_LIMIT
    candidates = [
        _FrontierSeedCandidate(
            link=DiscoveredPageLink(
                page_kind="squad",
                canonical_url=(
                    f"https://fbref.com/en/squads/{index:05d}/Team-{index}"
                ),
                source_ids={
                    "squad_id": f"{index:05d}",
                    "squad_discriminator": f"{index:05d}",
                },
            ),
            historical=False,
        )
        for index in range(limit + 7)
    ]

    pipeline._seed_link_candidates(candidates, parent_record=None)

    assert calls, "посев не дошёл до control-store"
    assert [count for count, _ in calls] == [limit, 7]
    assert all(edges == 0 for _, edges in calls)


def test_discovery_batch_within_the_ceiling_stays_one_atomic_write(tmp_path):
    """Обычная страница по-прежнему пишется одной транзакцией."""

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    calls = []

    def record(*, targets, provenance):
        calls.append((len(targets), len(provenance)))
        return {"target_count": len(targets), "provenance_count": len(provenance)}

    control.upsert_frontier_discovery_batch = record
    candidates = [
        _FrontierSeedCandidate(
            link=DiscoveredPageLink(
                page_kind="squad",
                canonical_url=(
                    f"https://fbref.com/en/squads/{index:05d}/Team-{index}"
                ),
                source_ids={
                    "squad_id": f"{index:05d}",
                    "squad_discriminator": f"{index:05d}",
                },
            ),
            historical=False,
        )
        for index in range(3)
    ]

    pipeline._seed_link_candidates(candidates, parent_record=None)

    assert len(calls) == 1


class FakeMovedFetcher:
    """A source that answers with a redirect instead of the page."""

    STATUS = 301
    LOCATION = (
        "https://fbref.com/en/comps/33/2026-2027/2026-2027-2-Bundesliga-Stats"
    )

    def __init__(self, events):
        self.events = events

    def __enter__(self):
        self.events.append("fetcher_enter")
        return self

    def __exit__(self, *args):
        self.events.append("fetcher_exit")

    def ensure_clearance(self):
        self.events.append("browser")
        return True

    def fetch(self, url, **kwargs):
        self.events.append("http")
        raise FetchError(
            f"FBref returned HTTP {self.STATUS} for {url}; attempts=1; "
            f"status_history={self.STATUS}; location={self.LOCATION}",
            error_class="http_status",
            http_status=self.STATUS,
            wire_bytes=303,
            browser_document_bytes=0,
            browser_asset_bytes=0,
            browser_requests=0,
            browser_bootstrap_attempts=0,
            browser_unobserved_bytes=0,
            target_requests=1,
            http_status_history=(self.STATUS,),
            latency_ms=321,
            redirect_location=self.LOCATION,
        )


def test_moved_page_is_skipped_without_failing_the_wave(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeMovedFetcher(control.events),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition_index"],
        settings=_settings(),
    )

    # A page that merely moved must not take the whole wave down with it.
    assert result.failures == []
    assert result.moved_pages_skipped == 1
    # The attempt is still durable evidence, not a silent skip.
    assert "fail" in control.events
    # Handed back as 'skipped'/'queued' -- the only reversible shape.
    # 'retry' would re-fetch it all run and still count as unfinished;
    # 'dead' (permanent) is terminal with no path back, so one bad exit
    # answering 301 would destroy healthy pages on first contact.
    assert control.failed[0][1]["requeue"] is True
    assert control.failed[0][1]["permanent"] is False


class FakeNotFoundFetcher(FakeMovedFetcher):
    """A genuinely broken target: not a redirect, and not a match 404."""

    def fetch(self, url, **kwargs):
        self.events.append("http")
        raise FetchError(
            f"FBref returned HTTP 404 for {url}; attempts=1; status_history=404",
            error_class="http_status",
            http_status=404,
            wire_bytes=303,
            browser_document_bytes=0,
            browser_asset_bytes=0,
            browser_requests=0,
            browser_bootstrap_attempts=0,
            browser_unobserved_bytes=0,
            target_requests=1,
            http_status_history=(404,),
            latency_ms=321,
        )


def test_non_redirect_page_failure_is_deferred_and_the_wave_continues(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeNotFoundFetcher(control.events),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    # #1324: one failing page is handed back to the next run; the wave ends
    # normally so its healthy siblings reach parsing and the run gates.
    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition_index"],
        settings=_settings(),
    )

    assert result.failures == []
    assert result.deferred_target_failures == [
        "fbref:competition_index:all:http_status"
    ]
    assert control.failed[0][1]["requeue"] is True
    assert control.failed[0][1]["permanent"] is False


def _match_fetch_lease(run_id, number, *, attempt_number=1):
    match_id = f"{number:08x}"
    return TargetLease(
        attempt_id=str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"match-attempt:{run_id}:{match_id}:{attempt_number}",
            )
        ),
        run_id=run_id,
        target_id=f"fbref:match:{match_id}",
        logical_refresh_id=str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"match-refresh:{run_id}:{match_id}",
            )
        ),
        canonical_url=f"https://fbref.com/en/matches/{match_id}",
        page_kind="match",
        source_ids={"match_id": match_id},
        claim_token=str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"match-token:{run_id}:{match_id}:{attempt_number}",
            )
        ),
        lease_epoch=attempt_number,
        attempt_number=attempt_number,
        leased_by="match-worker",
        lease_expires_at=NOW + timedelta(minutes=10),
    )


class FakeMatchCohortControl(FakeControl):
    """Return one exact scripted match cohort for each fetch wave."""

    def __init__(self, raw, cohorts):
        super().__init__(raw)
        self.cohorts = [list(cohort) for cohort in cohorts]

    def claim_targets(self, run_id, worker_id, *, limit, **_kwargs):
        self.events.append("claim")
        cohort = self.cohorts.pop(0)
        assert all(lease.run_id == run_id for lease in cohort)
        assert len(cohort) <= limit
        return cohort


class FakeSelectiveMatchNotFoundFetcher(FakeFetcher):
    """Return one durable 404 per configured match, then recover to 200."""

    def __init__(self, events, remaining_not_found):
        super().__init__(events, b"<html>healthy-match</html>")
        self.remaining_not_found = remaining_not_found

    def fetch(self, url, **kwargs):
        match_id = url.rstrip("/").rsplit("/", 1)[-1]
        remaining = self.remaining_not_found.get(match_id, 0)
        if remaining <= 0:
            return super().fetch(url, **kwargs)
        self.remaining_not_found[match_id] = remaining - 1
        self.events.append("http_404")
        raise FetchError(
            f"FBref returned HTTP 404 for {url}; attempts=1; status_history=404",
            error_class="http_status",
            http_status=404,
            wire_bytes=303,
            browser_document_bytes=0,
            browser_asset_bytes=0,
            browser_requests=0,
            browser_bootstrap_attempts=0,
            browser_unobserved_bytes=0,
            target_requests=1,
            http_status_history=(404,),
            latency_ms=321,
        )


def _match_not_found_pipeline(tmp_path, cohorts, not_found_counts):
    raw = _raw_store(tmp_path)
    control = FakeMatchCohortControl(raw, cohorts)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeSelectiveMatchNotFoundFetcher(
            control.events,
            not_found_counts,
        ),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )
    return pipeline, control


def test_match_404_is_deferred_while_sibling_and_next_run_succeed(tmp_path):
    first_run_id = str(uuid.UUID(int=7101))
    retry_run_id = str(uuid.UUID(int=7102))
    missing = _match_fetch_lease(first_run_id, 1)
    healthy = _match_fetch_lease(first_run_id, 2)
    retry = _match_fetch_lease(retry_run_id, 1, attempt_number=2)
    pipeline, control = _match_not_found_pipeline(
        tmp_path,
        [[missing, healthy], [retry]],
        {missing.source_ids["match_id"]: 1},
    )
    settings = replace(_settings(), shard_size=2)

    first = pipeline.fetch_wave(
        first_run_id,
        worker_id="match-worker",
        page_kinds=["match"],
        settings=settings,
    )

    assert first.failures == []
    assert first.deferred_match_not_found == 1
    assert first.fetched == 1
    assert control.failed[0][0].target_id == missing.target_id
    assert control.failed[0][1]["http_status"] == 404
    assert control.failed[0][1]["requeue"] is True
    assert control.failed[0][1]["permanent"] is False
    assert control.completed[0][0].target_id == healthy.target_id
    # A target-local 404 cannot leak its suspect session into the sibling.
    assert control.events.count("fetcher_enter") == 2

    second = pipeline.fetch_wave(
        retry_run_id,
        worker_id="match-worker",
        page_kinds=["match"],
        settings=settings,
    )

    assert second.deferred_match_not_found == 0
    assert second.fetched == 1
    assert control.completed[-1][0].target_id == missing.target_id


@pytest.mark.parametrize(
    ("error_class", "http_status", "permanent"),
    [
        ("http_status", 500, False),
        ("http_status", 410, False),
        ("http_exception", None, False),
        ("empty_body", 200, False),
        ("invalid_encoding", 200, False),
        ("invalid_content_type", 200, False),
    ],
)
def test_other_match_target_failure_is_deferred(
    tmp_path,
    error_class,
    http_status,
    permanent,
):
    run_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"match-error:{error_class}"))
    lease = _match_fetch_lease(run_id, 1)
    raw = _raw_store(tmp_path)
    control = FakeMatchCohortControl(raw, [[lease]])

    class OtherMatchFailureFetcher(FakeFetcher):
        def fetch(self, url, **_kwargs):
            self.events.append("http_error")
            raise FetchError(
                f"target failure for {url}",
                error_class=error_class,
                http_status=http_status,
                wire_bytes=303,
                browser_document_bytes=0,
                browser_asset_bytes=0,
                browser_requests=0,
                browser_bootstrap_attempts=0,
                browser_unobserved_bytes=0,
                target_requests=1,
                http_status_history=(
                    () if http_status is None else (http_status,)
                ),
                latency_ms=321,
            )

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: OtherMatchFailureFetcher(
            control.events,
            b"unused",
        ),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="match-worker",
        page_kinds=["match"],
        settings=replace(_settings(), shard_size=1),
    )

    assert result.failures == []
    assert result.deferred_target_failures == [
        f"{lease.target_id}:{error_class}"
    ]
    assert result.deferred_match_not_found == 0
    assert control.failed[0][1]["requeue"] is True
    assert control.failed[0][1]["permanent"] is permanent


@pytest.mark.parametrize(
    ("cohort_size", "not_found_count"),
    [(10, 5), (12, 6)],
)
def test_match_404_at_floor_or_exactly_half_stays_target_local(
    tmp_path,
    cohort_size,
    not_found_count,
):
    run_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"routine-404:{cohort_size}"))
    leases = [
        _match_fetch_lease(run_id, number)
        for number in range(1, cohort_size + 1)
    ]
    missing = {
        lease.source_ids["match_id"]: 1
        for lease in leases[:not_found_count]
    }
    pipeline, _control = _match_not_found_pipeline(
        tmp_path,
        [leases],
        missing,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="match-worker",
        page_kinds=["match"],
        settings=replace(
            _settings(),
            shard_size=cohort_size,
            request_limit=100,
        ),
    )

    assert result.deferred_match_not_found == not_found_count
    assert result.fetched == cohort_size - not_found_count


def test_match_404_above_floor_and_majority_trips_wave_circuit(tmp_path):
    run_id = str(uuid.UUID(int=7201))
    leases = [
        _match_fetch_lease(run_id, number) for number in range(1, 11)
    ]
    missing = {
        lease.source_ids["match_id"]: 1 for lease in leases[:6]
    }
    pipeline, control = _match_not_found_pipeline(
        tmp_path,
        [leases],
        missing,
    )

    with pytest.raises(FetchWaveError, match="mass_match_not_found=6/10"):
        pipeline.fetch_wave(
            run_id,
            worker_id="match-worker",
            page_kinds=["match"],
            settings=replace(
                _settings(),
                shard_size=10,
                request_limit=100,
            ),
        )

    assert len(control.failed) == 6
    assert all(item[1]["requeue"] is True for item in control.failed)
    assert len(control.completed) == 0
    assert sum(
        event.startswith("requeue:") for event in control.events
    ) == 4


@pytest.mark.parametrize(
    ("batches", "raises"),
    [(5, False), (6, True)],
)
def test_run_level_match_404_ceiling_is_strictly_above_twenty_five(
    tmp_path,
    batches,
    raises,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    def fake_fetch(*_args, **_kwargs):
        return WaveResult(
            claimed=25,
            cohort_size=25,
            deferred_match_not_found=5,
        )

    pipeline.fetch_wave = fake_fetch
    pipeline.parse_wave = lambda *_args, **_kwargs: WaveResult(
        cohort_size=25,
        parsed=20,
    )

    def execute():
        return pipeline.run_live_waves(
            str(uuid.UUID(int=7300 + batches)),
            worker_id="match-worker",
            page_kinds=["match"],
            settings=_settings(),
            max_batches=batches,
        )

    if raises:
        with pytest.raises(
            FetchWaveError,
            match="mass_match_not_found_run=30",
        ):
            execute()
    else:
        result = execute()
        assert result.fetch.deferred_match_not_found == 25


def test_live_run_serialization_exposes_deferred_match_not_found():
    payload = LiveRunResult(
        fetch=WaveResult(deferred_match_not_found=1)
    ).as_dict()

    assert payload["fetch"]["deferred_match_not_found"] == 1


@pytest.mark.parametrize(
    ("error_class", "http_status"),
    [
        ("transport_internal_error", None),
        ("raw_contract_not_html_document", 200),
        ("some_future_class", None),
    ],
)
def test_unclassified_target_failure_still_fails_the_wave(
    tmp_path, error_class, http_status,
):
    # #1324 round 2: a class the control store does not classify would come
    # back as unclassified_failures in validate_and_finish, so it is not
    # deferred -- it keeps failing the wave closed.
    run_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"unclassified:{error_class}"))
    lease = _match_fetch_lease(run_id, 1)
    raw = _raw_store(tmp_path)
    control = FakeMatchCohortControl(raw, [[lease]])

    class UnclassifiedFailureFetcher(FakeFetcher):
        def fetch(self, url, **_kwargs):
            raise FetchError(
                f"target failure for {url}",
                error_class=error_class,
                http_status=http_status,
                wire_bytes=303,
                browser_document_bytes=0,
                browser_asset_bytes=0,
                browser_requests=0,
                browser_bootstrap_attempts=0,
                browser_unobserved_bytes=0,
                target_requests=1,
                http_status_history=(
                    () if http_status is None else (http_status,)
                ),
                latency_ms=321,
            )

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: UnclassifiedFailureFetcher(
            control.events, b"unused"
        ),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    with pytest.raises(FetchWaveError, match=error_class):
        pipeline.fetch_wave(
            run_id,
            worker_id="match-worker",
            page_kinds=["match"],
            settings=replace(_settings(), shard_size=1),
        )

    assert control.failed[0][1]["requeue"] is False


def test_deferrable_classes_are_classified_by_the_control_store():
    # The deferral set must stay inside the store's classified traffic
    # errors, or a deferred page resurfaces as unclassified_failures and
    # fails validate_and_finish (#1324 round 2).
    store_source = (
        Path(__file__).resolve().parents[3]
        / "scrapers" / "fbref" / "control" / "store.py"
    ).read_text(encoding="utf-8")
    block = store_source.split("classified_errors = [", 1)[1].split("]", 1)[0]
    classified = set(re.findall(r'"([A-Za-z_]+)"', block))

    assert pipeline_module.DEFERRABLE_TARGET_FAILURE_CLASSES <= classified


class FakeSelectiveServerErrorFetcher(FakeFetcher):
    """Answer HTTP 500 for the configured matches and 200 for the rest."""

    def __init__(self, events, failing_match_ids):
        super().__init__(events, b"<html>healthy-match</html>")
        self.failing_match_ids = set(failing_match_ids)

    def fetch(self, url, **kwargs):
        match_id = url.rstrip("/").rsplit("/", 1)[-1]
        if match_id not in self.failing_match_ids:
            return super().fetch(url, **kwargs)
        self.events.append("http_500")
        raise FetchError(
            f"FBref returned HTTP 500 for {url}; attempts=1; status_history=500",
            error_class="http_status",
            http_status=500,
            wire_bytes=303,
            browser_document_bytes=0,
            browser_asset_bytes=0,
            browser_requests=0,
            browser_bootstrap_attempts=0,
            browser_unobserved_bytes=0,
            target_requests=1,
            http_status_history=(500,),
            latency_ms=321,
        )


def _server_error_wave(tmp_path, run_number, cohort_size, failing_count):
    run_id = str(uuid.UUID(int=run_number))
    leases = [
        _match_fetch_lease(run_id, number)
        for number in range(1, cohort_size + 1)
    ]
    raw = _raw_store(tmp_path)
    control = FakeMatchCohortControl(raw, [leases])
    failing = [lease.source_ids["match_id"] for lease in leases[:failing_count]]
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeSelectiveServerErrorFetcher(
            control.events, failing
        ),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    def execute():
        return pipeline.fetch_wave(
            run_id,
            worker_id="match-worker",
            page_kinds=["match"],
            settings=replace(
                _settings(),
                shard_size=cohort_size,
                request_limit=100,
            ),
        )

    return execute, control, leases


def test_one_failed_target_among_many_does_not_raise_and_finishes_the_wave(
    tmp_path,
):
    execute, control, leases = _server_error_wave(tmp_path, 7401, 8, 1)

    result = execute()

    assert result.failures == []
    assert result.deferred_target_failures == [
        f"{leases[0].target_id}:http_status"
    ]
    assert result.fetched == 7
    assert [lease.target_id for lease, _ in control.completed] == [
        lease.target_id for lease in leases[1:]
    ]
    assert control.failed[0][0].target_id == leases[0].target_id
    assert control.failed[0][1]["requeue"] is True
    assert control.failed[0][1]["permanent"] is False


def test_mass_target_failures_still_raise(tmp_path):
    execute, control, leases = _server_error_wave(tmp_path, 7402, 8, 6)

    with pytest.raises(FetchWaveError, match="mass_target_failures=6 of 8"):
        execute()

    assert len(control.failed) == 6
    assert all(item[1]["requeue"] is True for item in control.failed)
    assert control.completed == []
    assert [
        event for event in control.events if event.startswith("requeue:")
    ] == [f"requeue:{lease.target_id}" for lease in leases[6:]]


def test_target_failures_at_the_floor_stay_target_local(tmp_path):
    execute, control, _leases = _server_error_wave(tmp_path, 7403, 10, 5)

    result = execute()

    assert result.failures == []
    assert len(result.deferred_target_failures) == 5
    assert result.fetched == 5


@pytest.mark.parametrize(
    ("batches", "raises"),
    [(5, False), (6, True)],
)
def test_run_level_deferred_target_failure_ceiling_is_above_twenty_five(
    tmp_path,
    batches,
    raises,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    def fake_fetch(*_args, **_kwargs):
        return WaveResult(
            claimed=25,
            cohort_size=25,
            fetched=20,
            deferred_target_failures=[
                f"fbref:match:{n:08x}:http_status" for n in range(5)
            ],
        )

    pipeline.fetch_wave = fake_fetch
    pipeline.parse_wave = lambda *_args, **_kwargs: WaveResult(
        cohort_size=25,
        parsed=20,
    )

    def execute():
        return pipeline.run_live_waves(
            str(uuid.UUID(int=7410 + batches)),
            worker_id="match-worker",
            page_kinds=["match"],
            settings=_settings(),
            max_batches=batches,
        )

    if raises:
        with pytest.raises(
            FetchWaveError,
            match="mass_target_failures_run=30",
        ):
            execute()
    else:
        result = execute()
        assert len(result.fetch.deferred_target_failures) == 25


def _deferred_only_run(tmp_path, target_counts):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.get_run_target_counts = lambda _run_id: dict(target_counts)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    waves = [
        WaveResult(
            claimed=1,
            cohort_size=1,
            deferred_target_failures=["fbref:match:00000001:http_status"],
        ),
        WaveResult(),
    ]
    pipeline.fetch_wave = lambda *_a, **_k: waves.pop(0)
    pipeline.parse_wave = lambda *_a, **_k: WaveResult()

    def execute():
        return pipeline.run_live_waves(
            str(uuid.UUID(int=7420)),
            worker_id="match-worker",
            page_kinds=["match"],
            settings=_settings(),
            max_batches=2,
        )

    return execute


def test_run_with_zero_fetched_pages_and_deferred_failures_is_red(tmp_path):
    execute = _deferred_only_run(tmp_path, {"skipped": 1})

    with pytest.raises(
        FetchWaveError,
        match=r"no page fetched; 1 target failure\(s\) deferred",
    ):
        execute()


def test_run_with_fetched_pages_and_deferred_failures_is_green(tmp_path):
    execute = _deferred_only_run(tmp_path, {"succeeded": 3, "skipped": 1})

    result = execute()

    assert result.fetch.deferred_target_failures == [
        "fbref:match:00000001:http_status"
    ]
    assert result.frontier_closed is True


def test_live_run_serialization_exposes_deferred_target_failures():
    payload = LiveRunResult(
        fetch=WaveResult(deferred_target_failures=["t:http_status"])
    ).as_dict()

    assert payload["fetch"]["deferred_target_failures"] == ["t:http_status"]


def _season_stats_fetch_lease(run_id, number):
    competition_id = str(number)
    stat_type = f"playingtime-{number}"
    return TargetLease(
        attempt_id=str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"season-stats-attempt:{run_id}:{competition_id}:{stat_type}",
            )
        ),
        run_id=run_id,
        target_id=(f"fbref:season_stats:{competition_id}:2026-2027:{stat_type}"),
        logical_refresh_id=str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"season-stats-refresh:{run_id}:{competition_id}:{stat_type}",
            )
        ),
        canonical_url=(
            f"https://fbref.com/en/comps/{competition_id}/{stat_type}/"
            f"2026-2027-{stat_type}-Stats"
        ),
        page_kind="season_stats",
        source_ids={
            "competition_id": competition_id,
            "season_id": "2026-2027",
            "stat_type": stat_type,
        },
        claim_token=str(
            uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"season-stats-token:{run_id}:{competition_id}:{stat_type}",
            )
        ),
        lease_epoch=1,
        attempt_number=1,
        leased_by="season-stats-worker",
        lease_expires_at=NOW + timedelta(minutes=10),
    )


class FakeSelectiveOversizedFetcher(FakeFetcher):
    """Reject selected pages at the decoded-body ceiling, not the session."""

    def __init__(self, events, oversized_urls):
        super().__init__(events, b"<html>healthy-season-stats</html>")
        self.oversized_urls = set(oversized_urls)

    def fetch(self, url, **kwargs):
        if url not in self.oversized_urls:
            return super().fetch(url, **kwargs)
        self.events.append("response_too_large")
        raise FetchError(
            f"FBref response body exceeds decoded limit for {url}",
            error_class="response_too_large",
            http_status=200,
            wire_bytes=303,
            browser_document_bytes=20,
            browser_asset_bytes=10,
            browser_requests=1,
            browser_bootstrap_attempts=1,
            browser_unobserved_bytes=0,
            provider_billed_bytes=321,
            target_requests=1,
            http_status_history=(200,),
            latency_ms=321,
        )


def _oversized_pipeline(tmp_path, cohorts, oversized_urls):
    raw = _raw_store(tmp_path)
    control = FakeMatchCohortControl(raw, cohorts)
    fetcher = FakeSelectiveOversizedFetcher(control.events, oversized_urls)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: fetcher,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )
    return pipeline, control


def test_single_oversized_page_is_terminal_but_run_reaches_validation(
    tmp_path,
):
    run_id = str(uuid.UUID(int=7401))
    oversized = _season_stats_fetch_lease(run_id, 1)
    healthy = _season_stats_fetch_lease(run_id, 2)
    pipeline, control = _oversized_pipeline(
        tmp_path,
        [[oversized, healthy]],
        {oversized.canonical_url},
    )
    parse_calls = []

    def parse_wave(*_args, **_kwargs):
        parse_calls.append("parse")
        return WaveResult(cohort_size=1, parsed=1)

    pipeline.parse_wave = parse_wave

    result = pipeline.run_live_waves(
        run_id,
        worker_id="season-stats-worker",
        page_kinds=["season_stats"],
        settings=replace(_settings(), shard_size=2),
        max_batches=1,
    )
    pipeline.validate_and_finish(run_id, publication_eligible=False)

    assert result.fetch.terminal_oversized_pages == 1
    assert result.fetch.fetched == 1
    assert parse_calls == ["parse"]
    failure = control.failed[0][1]
    assert failure["permanent"] is True
    assert failure["requeue"] is False
    assert failure["provider_billed_bytes"] == 321
    assert control.events.index("settle") < control.events.index("fail")
    assert control.completed[0][0].target_id == healthy.target_id
    assert "finish:True" in control.events


def test_terminal_oversized_page_preserves_exact_persistent_settlement(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = PersistentFakeControl(raw)
    run_id = str(uuid.UUID(int=7402))
    lease = _season_stats_fetch_lease(run_id, 1)
    control.claim_targets = lambda *_args, **_kwargs: [lease]

    class PersistentOversizedFetcher(PersistentFakeFetcher):
        def reset_clearance(self):
            self.events.append("reset_clearance")

        def fetch(self, url, **_kwargs):
            self.events.append("response_too_large")
            raise FetchError(
                f"FBref response body exceeds decoded limit for {url}",
                error_class="response_too_large",
                http_status=200,
                wire_bytes=80,
                browser_document_bytes=20,
                browser_asset_bytes=10,
                browser_requests=1,
                browser_bootstrap_attempts=1,
                provider_billed_bytes=120,
                target_requests=1,
                http_status_history=(200,),
                latency_ms=321,
            )

    fetcher = PersistentOversizedFetcher(control.events)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_args: fetcher,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="season-stats-worker",
        page_kinds=["season_stats"],
        settings=replace(_persistent_settings(), shard_size=1),
    )

    assert result.terminal_oversized_pages == 1
    assert len(control.page_evidence) == 1
    assert control.page_evidence[0][2]["provider_billed_bytes"] == 120
    assert len(control.tail_evidence) == 1
    assert control.run["requests_reserved"] == 0
    assert control.run["bytes_reserved"] == 0
    expected_order = (
        "page_settle",
        "fail",
        "provider_finalize",
        "tail_settle",
        "session_close",
        "persistent_reconcile",
    )
    positions = [control.events.index(item) for item in expected_order]
    assert positions == sorted(positions)


@pytest.mark.parametrize(
    ("cohort_size", "oversized_count"),
    [(10, 5), (12, 6)],
)
def test_oversized_page_at_floor_or_exactly_half_stays_target_local(
    tmp_path,
    cohort_size,
    oversized_count,
):
    run_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"routine-oversized:{cohort_size}"))
    leases = [
        _season_stats_fetch_lease(run_id, number)
        for number in range(1, cohort_size + 1)
    ]
    oversized_urls = {lease.canonical_url for lease in leases[:oversized_count]}
    pipeline, control = _oversized_pipeline(
        tmp_path,
        [leases],
        oversized_urls,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="season-stats-worker",
        page_kinds=["season_stats"],
        settings=replace(
            _settings(),
            shard_size=cohort_size,
            request_limit=100,
        ),
    )

    assert result.terminal_oversized_pages == oversized_count
    assert result.fetched == cohort_size - oversized_count
    assert all(item[1]["permanent"] is True for item in control.failed)
    assert all(item[1]["requeue"] is False for item in control.failed)


def test_oversized_page_above_floor_and_majority_trips_wave_circuit(tmp_path):
    run_id = str(uuid.UUID(int=7501))
    leases = [_season_stats_fetch_lease(run_id, number) for number in range(1, 11)]
    oversized_urls = {lease.canonical_url for lease in leases[:6]}
    pipeline, control = _oversized_pipeline(
        tmp_path,
        [leases],
        oversized_urls,
    )

    with pytest.raises(FetchWaveError, match="mass_response_too_large=6/10"):
        pipeline.fetch_wave(
            run_id,
            worker_id="season-stats-worker",
            page_kinds=["season_stats"],
            settings=replace(
                _settings(),
                shard_size=10,
                request_limit=100,
            ),
        )

    assert len(control.failed) == 6
    assert all(item[1]["permanent"] is True for item in control.failed)
    assert all(item[1]["requeue"] is False for item in control.failed)
    assert len(control.completed) == 0
    assert sum(event.startswith("requeue:") for event in control.events) == 4


@pytest.mark.parametrize(
    ("batches", "raises"),
    [(5, False), (6, True)],
)
def test_run_level_oversized_page_ceiling_is_strictly_above_twenty_five(
    tmp_path,
    batches,
    raises,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    pipeline.fetch_wave = lambda *_args, **_kwargs: WaveResult(
        claimed=25,
        cohort_size=25,
        terminal_oversized_pages=5,
    )
    pipeline.parse_wave = lambda *_args, **_kwargs: WaveResult(
        cohort_size=25,
        parsed=20,
    )

    def execute():
        return pipeline.run_live_waves(
            str(uuid.UUID(int=7600 + batches)),
            worker_id="season-stats-worker",
            page_kinds=["season_stats"],
            settings=_settings(),
            max_batches=batches,
        )

    if raises:
        with pytest.raises(
            FetchWaveError,
            match="mass_response_too_large_run=30",
        ):
            execute()
    else:
        result = execute()
        assert result.fetch.terminal_oversized_pages == 25


def test_live_run_serialization_exposes_terminal_oversized_pages():
    payload = LiveRunResult(fetch=WaveResult(terminal_oversized_pages=1)).as_dict()

    assert payload["fetch"]["terminal_oversized_pages"] == 1


class FakeChallengeRedirectFetcher(FakeMovedFetcher):
    """A 302 is what a challenge or proxy error page answers with.

    Location is present on purpose: the wave must fail because of the
    *status*, not because the header happened to be missing.
    """

    STATUS = 302
    LOCATION = "https://fbref.com/en/comps/33/somewhere-else"


class FakeSeeOtherRedirectFetcher(FakeMovedFetcher):
    """307 keeps the method but is still a temporary answer."""

    STATUS = 307
    LOCATION = "https://fbref.com/en/comps/33/somewhere-else"


class FakePermanentlyRelocatedFetcher(FakeMovedFetcher):
    """308 is 301's method-preserving twin and must be treated alike."""

    STATUS = 308


class FakeLocationlessRedirectFetcher(FakeMovedFetcher):
    """A 301 with no Location names no address and is not actionable."""

    LOCATION = None


def test_temporary_redirect_still_fails_the_wave(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeChallengeRedirectFetcher(control.events),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    with pytest.raises(FetchWaveError, match="http_status"):
        pipeline.fetch_wave(
            str(uuid.UUID(int=1)),
            worker_id="worker-1",
            page_kinds=["competition_index"],
            settings=_settings(),
        )


def test_mass_redirect_breaks_the_wave_instead_of_shrinking_scope():
    result = WaveResult(cohort_size=10, moved_pages_skipped=6)
    assert _is_mass_redirect(result) is True


def test_a_couple_of_moved_pages_is_not_a_mass_redirect():
    # The motivating case: 2 retired aliases in a full daily cohort.
    assert _is_mass_redirect(
        WaveResult(cohort_size=25, moved_pages_skipped=2)
    ) is False
    # Dominating a tiny cohort is still routine below the absolute floor.
    assert _is_mass_redirect(
        WaveResult(cohort_size=4, moved_pages_skipped=4)
    ) is False


class FakeHijackedControl(FakeControl):
    """A cohort wide enough to reach the mass-redirect gate."""

    COHORT = 12

    def __init__(self, raw):
        super().__init__(raw)
        self.session_close_statuses = []

    def close_clearance_session(self, session_id, **kwargs):
        self.events.append("session_close")
        self.session_close_statuses.append(kwargs.get("status"))

    def claim_targets(
        self,
        run_id,
        worker_id,
        *,
        limit,
        lease_seconds,
        page_kinds=None,
        refresh_policies=None,
    ):
        self.events.append("claim")
        leases = [
            TargetLease(
                attempt_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"a{index}")),
                run_id=run_id,
                target_id=f"fbref:season:{index}:2026-2027",
                logical_refresh_id=str(
                    uuid.uuid5(uuid.NAMESPACE_URL, f"r{index}")
                ),
                canonical_url=(
                    f"https://fbref.com/en/comps/{index}/League-Stats"
                ),
                page_kind="season",
                source_ids={
                    "competition_id": str(index),
                    "season_id": "2026-2027",
                },
                claim_token=str(uuid.uuid5(uuid.NAMESPACE_URL, f"t{index}")),
                lease_epoch=1,
                attempt_number=1,
                leased_by=worker_id,
                lease_expires_at=NOW + timedelta(minutes=10),
            )
            for index in range(self.COHORT)
        ]
        return leases[:limit]


def test_a_hijacked_cohort_fails_the_wave_and_blames_the_session(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeHijackedControl(raw)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: FakeMovedFetcher(control.events),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    # A cohort wide enough that redirects can dominate it: the gate needs
    # both the absolute floor and more than half the wave.
    settings = replace(_settings(), shard_size=12, request_limit=60)

    with pytest.raises(FetchWaveError, match="mass_redirect"):
        pipeline.fetch_wave(
            str(uuid.UUID(int=1)),
            worker_id="worker-1",
            page_kinds=["season"],
            settings=settings,
        )

    # The verdict must be decided before the session is closed, or the exit
    # that hijacked the cohort is recorded as healthy on the way out.
    assert control.session_close_statuses == ["failed"]


def test_run_level_cap_catches_a_hijack_too_thin_for_any_single_wave():
    # 20% of every 25-page cohort stays under the per-wave floor forever,
    # so only the run-wide ceiling can see it.
    thin_hijack = WaveResult(cohort_size=2000, moved_pages_skipped=400)
    assert _is_mass_redirect(thin_hijack) is False
    assert _is_run_mass_redirect(thin_hijack) is True


def test_run_level_cap_leaves_a_handful_of_dead_aliases_alone():
    # The motivating case across a whole run: comps 33 and 59, every wave.
    assert _is_run_mass_redirect(
        WaveResult(cohort_size=2000, moved_pages_skipped=2)
    ) is False


def _wave_with(control, fetcher_cls, settings=None):
    raw = control.raw if hasattr(control, "raw") else None
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: fetcher_cls(control.events),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )
    return pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="worker-1",
        page_kinds=["competition_index"],
        settings=settings or _settings(),
    )


def test_permanent_308_is_spared_like_301(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.raw = raw

    result = _wave_with(control, FakePermanentlyRelocatedFetcher)

    assert result.failures == []
    assert result.moved_pages_skipped == 1


def test_temporary_307_still_fails_the_wave(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.raw = raw

    with pytest.raises(FetchWaveError, match="http_status"):
        _wave_with(control, FakeSeeOtherRedirectFetcher)


def test_redirect_without_location_still_fails_the_wave(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.raw = raw

    # Permanent status, but no address to name or act on: not a usable
    # "the page moved" statement, so it must stay loud.
    with pytest.raises(FetchWaveError, match="http_status"):
        _wave_with(control, FakeLocationlessRedirectFetcher)


def test_run_ceiling_stops_a_hijack_spread_thin_across_waves(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    # Each wave stays under the per-wave gate (5 of a 25-page cohort never
    # exceeds half of it), so only the run-wide ceiling can end this.
    def fake_fetch(*args, _live_session, **kwargs):
        _live_session.fetcher = object()
        _live_session.needs_clearance = False
        # A live clearance session exists while the cohort is collected, so
        # the run's exit path has something to blame.
        _live_session.session_id = "session"
        _live_session.state = "control_open"
        return WaveResult(claimed=25, cohort_size=25, moved_pages_skipped=5)

    def fake_parse(*args, **kwargs):
        return WaveResult(cohort_size=25, parsed=20)

    pipeline.fetch_wave = fake_fetch
    pipeline.parse_wave = fake_parse

    closes = []
    original_close = control.close_clearance_session

    def close_recording(session_id, **kwargs):
        closes.append(kwargs.get("status"))
        return original_close(session_id, **kwargs)

    control.close_clearance_session = close_recording

    with pytest.raises(FetchWaveError, match="mass_redirect_run"):
        pipeline.run_live_waves(
            str(uuid.uuid4()),
            worker_id="current-live",
            page_kinds=["competition_index"],
            settings=_settings(),
            max_batches=80,
        )

    # The session that was collecting the hijacked cohort must be blamed,
    # not closed as healthy on the way out.
    assert closes and all(status == "failed" for status in closes)


class FakeSeeOtherStatusFetcher(FakeMovedFetcher):
    """303 rewrites the method and is never a "the page moved" statement."""

    STATUS = 303
    LOCATION = "https://fbref.com/en/comps/33/somewhere-else"


def test_see_other_303_still_fails_the_wave(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.raw = raw

    with pytest.raises(FetchWaveError, match="http_status"):
        _wave_with(control, FakeSeeOtherStatusFetcher)


class FakeHijackedExitFetcher(FakeMovedFetcher):
    """A captive portal answering 301 with its own login page."""

    LOCATION = "https://portal.example/login"


def test_redirect_off_the_source_still_fails_the_wave(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.raw = raw

    # Shrinking the scope on somebody else's say-so is how a hijacked exit
    # quietly drops pages: the mass gates only catch a wholesale takeover, so
    # a handful of stolen pages would otherwise pass every one of them.
    with pytest.raises(FetchWaveError, match="http_status"):
        _wave_with(control, FakeHijackedExitFetcher)


class FakeUserinfoDisguiseFetcher(FakeMovedFetcher):
    """A hijack dressed as the source through a userinfo segment."""

    LOCATION = "https://fbref.com@portal.example/login"


def test_redirect_disguised_by_userinfo_still_fails_the_wave(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.raw = raw

    # The host here is portal.example, not fbref.com.  Sanitising the header
    # before parsing it would rewrite '@' to '?' and make this read as the
    # source's own address -- which is why the raw value is what gets parsed.
    with pytest.raises(FetchWaveError, match="http_status"):
        _wave_with(control, FakeUserinfoDisguiseFetcher)


class FakePlainHttpRedirectFetcher(FakeMovedFetcher):
    """The right host, but downgraded to a scheme anyone can forge."""

    LOCATION = "http://fbref.com/en/comps/33/2026-2027/2026-2027-Stats"


def test_plain_http_redirect_still_fails_the_wave(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.raw = raw

    with pytest.raises(FetchWaveError, match="http_status"):
        _wave_with(control, FakePlainHttpRedirectFetcher)


class FakeProtocolRelativeRedirectFetcher(FakeMovedFetcher):
    """`//host/path` names a host that is not ours to assume."""

    LOCATION = "//portal.example/login"


def test_protocol_relative_redirect_still_fails_the_wave(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.raw = raw

    with pytest.raises(FetchWaveError, match="http_status"):
        _wave_with(control, FakeProtocolRelativeRedirectFetcher)


class FakeRelativeRedirectFetcher(FakeMovedFetcher):
    """A relative Location is same-origin by construction."""

    LOCATION = "/en/comps/33/2026-2027/2026-2027-2-Bundesliga-Stats"


def test_relative_redirect_is_spared_like_an_absolute_one(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.raw = raw

    result = _wave_with(control, FakeRelativeRedirectFetcher)

    assert result.failures == []
    assert result.moved_pages_skipped == 1


def test_moved_page_skip_is_logged_with_its_location(tmp_path, caplog):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.raw = raw

    with caplog.at_level(logging.WARNING, logger="scrapers.fbref.pipeline"):
        result = _wave_with(control, FakeMovedFetcher)

    assert result.moved_pages_skipped == 1
    assert "skips moved page" in caplog.text
    assert FakeMovedFetcher.LOCATION in caplog.text


def test_wave_gate_boundaries_are_exact():
    # Exactly at the absolute floor: still routine (the check is > not >=).
    assert _is_mass_redirect(
        WaveResult(cohort_size=10, moved_pages_skipped=5)
    ) is False
    # One above the floor, and past half the cohort: fires.
    assert _is_mass_redirect(
        WaveResult(cohort_size=10, moved_pages_skipped=6)
    ) is True
    # Above the floor but exactly half the cohort: does not fire.
    assert _is_mass_redirect(
        WaveResult(cohort_size=12, moved_pages_skipped=6)
    ) is False


def test_run_ceiling_boundary_is_exact():
    # Exactly at the ceiling is still allowed; one more is not.
    assert _is_run_mass_redirect(
        WaveResult(cohort_size=2000, moved_pages_skipped=25)
    ) is False
    assert _is_run_mass_redirect(
        WaveResult(cohort_size=2000, moved_pages_skipped=26)
    ) is True


def test_moved_page_is_spared_on_the_paid_persistent_path(tmp_path):
    raw = _raw_store(tmp_path)
    control = PersistentFakeControl(raw)

    class MovedMeteredFetcher(PersistentFakeFetcher):
        """The production shape behind a 301: a paid persistent session.

        ``reset_clearance`` mirrors the real FBrefFetcher (fetcher.py:489);
        without it the wave takes the branch that drops the fetcher and the
        session close reports lost ownership -- an artefact of the fake, not
        of this code path.
        """

        reset_calls = 0

        def reset_clearance(self):
            # Mirrors FBrefFetcher.reset_clearance (fetcher.py:489): drop the
            # clearance so the next target solves a fresh one.
            type(self).reset_calls += 1
            self.session_id = None
            self.events.append("reset_clearance")

        def fetch(self, url, **_kwargs):
            self.events.append("http_error")
            raise FetchError(
                f"FBref returned HTTP 301 for {url}; attempts=1; "
                "status_history=301; location=https://fbref.com/en/comps/33/"
                "2026-2027/2026-2027-2-Bundesliga-Stats",
                error_class="http_status",
                http_status=301,
                wire_bytes=80,
                browser_document_bytes=20,
                browser_asset_bytes=10,
                browser_requests=1,
                browser_bootstrap_attempts=1,
                provider_billed_bytes=120,
                target_requests=1,
                http_status_history=(301,),
                redirect_location=(
                    "https://fbref.com/en/comps/33/2026-2027/"
                    "2026-2027-2-Bundesliga-Stats"
                ),
            )

    control.session_close_statuses = []
    original_close = control.close_clearance_session

    def close_recording(session_id, **kwargs):
        control.session_close_statuses.append(kwargs.get("status"))
        return original_close(session_id, **kwargs)

    control.close_clearance_session = close_recording

    fetcher = MovedMeteredFetcher(control.events)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_args: fetcher,
        sleep=lambda _seconds: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        str(uuid.UUID(int=1)),
        worker_id="persistent-moved",
        page_kinds=["competition_index"],
        settings=_persistent_settings(),
    )

    # The production paid path, not just the plain one.
    assert result.failures == []
    assert result.moved_pages_skipped == 1
    assert control.failed[0][1]["requeue"] is True
    # Exact settlement still happened: the paid bytes are on the attempt.
    assert control.failed[0][1]["provider_billed_bytes"] == 120
    # The paid session is finalized as failed and then recycled -- the wave
    # does not carry a session that just lost a page into the next target.
    assert "failed" in control.session_close_statuses
    assert "reset_clearance" in control.events
    assert fetcher.reset_calls == 1


# --- dead letter (#1317) -----------------------------------------------------


def _dead_letter_cohort(tmp_path, *, count):
    """``count`` targets whose generic write the page contract refuses.

    A bare table-free shell with no identity is the one shape that is never
    granted the terminal contract quarantine, so whatever these targets get is
    the dead letter and nothing else.
    """

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target_ids = []
    for index in range(count):
        url = f"https://fbref.com/en/squads/d512{index:04d}/1938/Austria-Stats"
        target = PageTarget(
            source="fbref",
            page_kind="squad",
            target_id=f"fbref:squad:d512{index:04d}",
            canonical_url=url,
            source_ids={"squad_id": f"d512{index:04d}"},
        )
        refresh, record = _commit_for_parse(
            raw, target, _archive_shell(url, identity=False)
        )
        control.frontier[record.target_id] = {
            "target_id": record.target_id,
            "page_kind": record.page_kind,
            "source_ids": dict(record.source_ids),
            "state": "fetched",
            "last_content_hash": record.content_hash,
        }
        control.fetches.append({
            "target_id": record.target_id,
            "page_kind": record.page_kind,
            "logical_refresh_id": refresh,
        })
        target_ids.append(record.target_id)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=BronzePageContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )
    return control, pipeline, target_ids


def test_dead_letter_reason_carries_type_and_review_date(tmp_path):
    control, pipeline, target_ids = _dead_letter_cohort(tmp_path, count=1)
    pipeline.clock = lambda: datetime(2026, 9, 21, 6, 18, tzinfo=timezone.utc)

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["squad"],
        settings=_settings("backfill"),
    )

    assert result.failures == []
    assert result.dead_lettered == 1
    row = control.frontier[target_ids[0]]
    assert row["state"] == "quarantined"
    assert row["last_error_class"] == "ParseContractQuarantined"
    # page_frontier has no review_at column, so the date rides in the reason
    # (плана 21.09, решение 3); a real column comes with the next migration.
    assert row["last_error_message"].startswith(
        "dead_letter:GenericPersistenceError:review_after=2026-09-28:"
    )
    assert "page_contract:no_tables" in row["last_error_message"]
    assert row["next_fetch_at"] is None


def test_dead_letter_budget_stops_after_five_targets_in_one_wave(tmp_path):
    control, pipeline, target_ids = _dead_letter_cohort(tmp_path, count=10)

    # Retiring a handful of pages is routine; retiring a whole cohort silently
    # is the one outcome worse than stopping, so the budget hands the rest back
    # to the loud path.
    with pytest.raises(ParseWaveError):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["squad"],
            settings=replace(_settings("backfill"), shard_size=25),
        )

    states = [control.frontier[item]["state"] for item in target_ids]
    assert states.count("quarantined") == 5
    assert states.count("fetched") == 5


def test_dead_letter_budget_is_reset_for_every_wave(tmp_path):
    # Five per wave, not five per run: a second wave of the same size must be
    # able to retire its own five, or the drain would stall after one batch.
    control, pipeline, target_ids = _dead_letter_cohort(tmp_path, count=10)
    settings = replace(_settings("backfill"), shard_size=5)

    first = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["squad"], settings=settings
    )
    second = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["squad"], settings=settings
    )

    assert first.dead_lettered == second.dead_lettered == 5
    assert first.failures == second.failures == []
    assert all(
        control.frontier[item]["state"] == "quarantined"
        for item in target_ids
    )


class _FakePostgresError(Exception):
    """A driver class pipeline never imports, matched by its root module."""

    __module__ = "psycopg2.errors"


@pytest.mark.parametrize(
    "exception",
    [
        LeaseLost("frontier lease expired under the writer"),
        BudgetExceeded("no funded reservation left"),
        MigrationError("control schema is ahead of this code"),
        ControlStoreConfigError("FBREF_CONTROL_DB_URI is missing"),
        OSError("seaweedfs refused the connection"),
        _FakePostgresError("server closed the connection unexpectedly"),
        TrinoError("SQL execution failed: coordinator unavailable"),
    ],
    ids=[
        "LeaseLost",
        "BudgetExceeded",
        "MigrationError",
        "ControlStoreConfigError",
        "OSError",
        "psycopg2",
        "TrinoError",
    ],
)
def test_infrastructure_exception_is_never_dead_lettered(tmp_path, exception):
    # The world breaking is not a property of the page: retiring the target
    # here would bury a live page because a gateway blinked.
    control, pipeline, target_ids = _dead_letter_cohort(tmp_path, count=1)

    class InfrastructureWriter(FakeWriter):
        def persist_page(self, page, **kwargs):
            raise exception

    pipeline.generic_writer = InfrastructureWriter()

    with pytest.raises(ParseWaveError, match=type(exception).__name__):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["squad"],
            settings=_settings("backfill"),
        )

    assert control.frontier[target_ids[0]]["state"] == "fetched"


def test_leased_target_is_not_dead_lettered(tmp_path):
    # The quarantine fence refuses a leased target, and a lost race must be
    # reported rather than counted as progress.
    control, pipeline, target_ids = _dead_letter_cohort(tmp_path, count=1)
    control.frontier[target_ids[0]]["state"] = "leased"

    with pytest.raises(ParseWaveError):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["squad"],
            settings=_settings("backfill"),
        )

    assert control.frontier[target_ids[0]]["state"] == "leased"


def test_dead_letter_is_fenced_to_the_bytes_that_failed(tmp_path):
    # A newer fetch landed while the verdict was being formed: the stale
    # reading must not retire the target.
    control, pipeline, target_ids = _dead_letter_cohort(tmp_path, count=1)
    control.frontier[target_ids[0]]["last_content_hash"] = "b" * 64

    with pytest.raises(ParseWaveError):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["squad"],
            settings=_settings("backfill"),
        )

    assert control.frontier[target_ids[0]]["state"] == "fetched"


def test_an_already_retired_target_is_not_dead_lettered_again(tmp_path):
    # A replay cohort deliberately includes retired targets, and the quarantine
    # UPDATE succeeds again on an already quarantined row.  Counting that as a
    # fresh retirement would let one unusable record report progress on every
    # replay wave until the drain runs out of waves.
    control, pipeline, target_ids = _dead_letter_cohort(tmp_path, count=1)
    control.frontier[target_ids[0]].update(
        state="quarantined",
        last_error_class="ParseContractQuarantined",
        last_error_message="dead_letter:GenericPersistenceError:review_after=2026-09-28:x",
    )
    # Ordinary parsing and raw recovery drop retired targets before the cohort
    # is formed; the replay cohort keeps them on purpose, so this stands in for
    # `list_replay_fetches`.
    control.list_unprocessed_fetches = lambda **kwargs: [
        {
            **item,
            "run_id": str(uuid.UUID(int=1)),
            "source_run_type": "backfill",
        }
        for item in control.fetches
    ]

    with pytest.raises(ParseWaveError, match=target_ids[0]):
        pipeline.recover_unprocessed_wave(
            str(uuid.uuid4()),
            page_kinds=["squad"],
            settings=replace(_settings("backfill"), shard_size=25),
        )

    # No second retirement event, so the drain sees no progress and stops
    # instead of looping the same record wave after wave.
    assert control.events.count(f"contract_quarantine:{target_ids[0]}") == 0
    assert control.frontier[target_ids[0]]["state"] == "quarantined"


def test_state_conflict_on_the_success_marker_dead_letters_the_target(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = PageTarget(
        source="fbref",
        page_kind="player",
        target_id="fbref:player:1234abcd",
        canonical_url="https://fbref.com/en/players/1234abcd/Player",
        source_ids={"player_id": "1234abcd"},
    )
    refresh, record = _commit_for_parse(
        raw,
        target,
        """
        <table id="stats_standard"><tr>
          <th data-stat="player">Player</th></tr>
          <tr><td data-stat="player">Player</td></tr></table>
        """,
    )
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    original = control.record_dataset_manifest

    def conflicting_page_marker(**kwargs):
        if kwargs["dataset"] == "__page__":
            raise StateConflict("completed page manifest is immutable")
        return original(**kwargs)

    control.record_dataset_manifest = conflicting_page_marker
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["player"],
        settings=_settings(),
    )

    # The page is already parsed, so retiring it loses nothing, and the
    # duplicate success marker is exactly the shape that stalled the history
    # lane on 2026-09-06.
    assert result.failures == []
    assert result.dead_lettered == 1
    assert control.frontier[record.target_id]["state"] == "quarantined"
    assert control.frontier[record.target_id][
        "last_error_message"
    ].startswith("dead_letter:StateConflict:")


SEASON_STATS_KEEPERS_BLOB = (
    Path(__file__).resolve().parents[2]
    / "fixtures/fbref/season_stats/acnq-2027-keepers-e9cfdc24.html.gz"
)
ATLAS_SQUAD_BLOB = (
    Path(__file__).resolve().parents[2]
    / "fixtures/fbref/squads/atlas-2009-2010-7a795569.html.gz"
)


def test_season_stats_zero_table_shell_without_identity_is_dead_lettered(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = _keepers_season_stats_target()
    refresh, record = _commit_for_parse(
        raw, target, "<html><body><p>temporary source shell</p></body></html>"
    )
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    control.fetches = [{
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "logical_refresh_id": refresh,
    }]
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=BronzePageContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["season_stats"],
        settings=_settings("current"),
    )

    assert result.failures == []
    assert result.parsed == 0
    assert result.dead_lettered == 1
    assert control.frontier[record.target_id]["state"] == "quarantined"


def test_recovery_cohort_of_the_three_pages_that_killed_the_lane_survives(
    tmp_path,
):
    """The exact cohort `recover_raw_before_fetch` died on, offline.

    Real bytes for both known killers: the tableless 657:2027:keepers capture
    (2026-09-16..21) and the Atlas 2009-2010 squad page whose two DOM tables
    share one table id (2026-09-06).  The third member fails with a plain
    persistence error to prove the generic path is covered too.
    """

    keepers_html = gzip.decompress(
        SEASON_STATS_KEEPERS_BLOB.read_bytes()
    ).decode("utf-8")
    assert hashlib.sha256(keepers_html.encode()).hexdigest() == (
        "e9cfdc24966cf53ac0cada496b383bf150d9db3a49b18f315bcdf4aff8767e10"
    )
    atlas_html = gzip.decompress(ATLAS_SQUAD_BLOB.read_bytes()).decode("utf-8")
    assert hashlib.sha256(atlas_html.encode()).hexdigest() == (
        "7a79556910ea5f403efb7850d0754e60d18e270ddcb7109a5f2a32e0a6d21167"
    )

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    members = [
        (
            _keepers_season_stats_target(),
            keepers_html,
            "daily",
        ),
        (
            PageTarget(
                source="fbref",
                page_kind="squad",
                target_id="fbref:squad:7c76bc53:a667b6f50d092c9f077c",
                canonical_url=(
                    "https://fbref.com/en/squads/7c76bc53/2009-2010/c31/"
                    "Atlas-Stats-Liga-MX"
                ),
                source_ids={"squad_id": "7c76bc53"},
            ),
            atlas_html,
            "historical_once",
        ),
        (
            PageTarget(
                source="fbref",
                page_kind="player",
                target_id="fbref:player:0abcdef1",
                canonical_url="https://fbref.com/en/players/0abcdef1/Player",
                source_ids={"player_id": "0abcdef1"},
            ),
            """
            <table id="stats_standard"><tr>
              <th data-stat="player">Player</th></tr>
              <tr><td data-stat="player">Player</td></tr></table>
            """,
            "monthly",
        ),
    ]
    records = {}
    for target, html, policy in members:
        refresh, record = _commit_for_parse(raw, target, html)
        records[target.target_id] = record
        control.frontier[record.target_id] = {
            "target_id": record.target_id,
            "page_kind": record.page_kind,
            "source_ids": dict(record.source_ids),
            "refresh_policy": policy,
            "state": "fetched",
            "last_content_hash": record.content_hash,
        }
        control.fetches.append({
            "target_id": record.target_id,
            "page_kind": record.page_kind,
            "logical_refresh_id": refresh,
        })

    original_manifest = control.record_dataset_manifest
    atlas_id = members[1][0].target_id
    player_id = members[2][0].target_id
    seen_atlas_datasets = set()

    def failing_manifest(**kwargs):
        if kwargs["target_id"] == player_id and kwargs["dataset"].startswith(
            "table:"
        ):
            raise GenericPersistenceError("stage table write failed")
        if kwargs["target_id"] == atlas_id:
            # Pre-#1316 the manifest key is (table id, source location), so the
            # second of the two `results2009-20103111_overall` tables collides
            # with the first and the store refuses the write.  With #1316 the
            # key carries the table instance and no conflict ever forms -- both
            # worlds must leave the wave standing.
            if kwargs["dataset"] in seen_atlas_datasets:
                raise StateConflict(
                    "completed dataset manifest is immutable: "
                    f"{kwargs['dataset']}"
                )
            seen_atlas_datasets.add(kwargs["dataset"])
        return original_manifest(**kwargs)

    control.record_dataset_manifest = failing_manifest
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=BronzePageContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )

    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["season_stats", "squad", "player"],
        settings=replace(_settings("current"), shard_size=25),
    )

    # The whole point: recover_raw_before_fetch finishes, so the run reaches
    # its first paid request instead of dying before it (#1317).
    assert result.failures == []
    assert result.cohort_size == 3
    # The tableless keepers page is now an ordinary empty parse.
    keepers_id = members[0][0].target_id
    assert control.frontier[keepers_id]["state"] == "fetched"
    assert result.parsed >= 1
    # The plain persistence error retires its own target and nothing else.
    assert control.frontier[player_id]["state"] == "quarantined"
    assert f"contract_quarantine:{player_id}" in control.events
    assert result.dead_lettered >= 1
    # Atlas: dead-lettered while the duplicate table id still collides, parsed
    # once #1316 gives the manifest key its table instance.  Either way the
    # cohort survives.
    assert (
        control.frontier[player_id]["last_error_message"]
    ).startswith("dead_letter:GenericPersistenceError:review_after=")
    # Every member reached a verdict: two parsed or retired, one retired.
    assert result.parsed + result.dead_lettered == 3
    # Atlas: dead-lettered while the duplicate table id still collides, parsed
    # once #1316 gives the manifest key its table instance.  Either way it is
    # processed -- never silently skipped -- and either way the cohort survives.
    atlas_observations = [
        row for row in control.observations.values()
        if row["target_id"] == atlas_id
    ]
    assert len(atlas_observations) == 1
    atlas_state = control.frontier[atlas_id]["state"]
    if atlas_state == "quarantined":
        assert atlas_observations[0]["status"] == "failed"
        assert control.frontier[atlas_id][
            "last_error_message"
        ].startswith("dead_letter:StateConflict:review_after=")
        assert seen_atlas_datasets  # the collision really was exercised
    else:
        assert atlas_state == "fetched"
        assert atlas_observations[0]["status"] == "succeeded"


def test_infrastructure_cause_survives_a_masking_state_conflict(tmp_path):
    # A Trino outage inside a writer sends the error path to record a failure
    # manifest, which the store refuses on an already completed dataset.  The
    # caller then sees a StateConflict with the real cause on __context__:
    # classifying only the outer class would retire a live page for an outage.
    control, pipeline, target_ids = _dead_letter_cohort(tmp_path, count=1)

    class MaskingWriter(FakeWriter):
        def persist_page(self, page, **kwargs):
            try:
                raise TrinoError("SQL execution failed: coordinator gone")
            except TrinoError:
                raise StateConflict(
                    "A completed dataset manifest is immutable"
                )

    pipeline.generic_writer = MaskingWriter()

    with pytest.raises(ParseWaveError, match="StateConflict"):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["squad"],
            settings=_settings("backfill"),
        )

    assert control.frontier[target_ids[0]]["state"] == "fetched"


def test_infrastructure_cause_is_read_through_explicit_chaining(tmp_path):
    control, pipeline, target_ids = _dead_letter_cohort(tmp_path, count=1)

    class ChainingWriter(FakeWriter):
        def persist_page(self, page, **kwargs):
            raise GenericPersistenceError("stage write failed") from OSError(
                "seaweedfs refused the connection"
            )

    pipeline.generic_writer = ChainingWriter()

    with pytest.raises(ParseWaveError, match="GenericPersistenceError"):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["squad"],
            settings=_settings("backfill"),
        )

    assert control.frontier[target_ids[0]]["state"] == "fetched"


def test_guard_exit_fault_still_fails_a_wave_that_dead_lettered_every_item(
    tmp_path,
):
    # Every item already scheduled as a failure leaves no finished outcome to
    # hang the guard error on.  Before #1317 the item failures themselves
    # killed the wave; now they are dead-lettered, so the frontier-fence error
    # has to be carried past the fencing loop or the wave goes green with the
    # guard never closed.
    pipeline, control, records, _generic, _typed = (
        _pipeline_with_saved_matches(tmp_path)
    )
    original_guard = control.guard_latest_content

    @contextmanager
    def guard_with_exit_fault(target_id, content_hash, logical_refresh_id):
        with original_guard(
            target_id, content_hash, logical_refresh_id
        ) as verdict:
            yield verdict
        raise RuntimeError("could not release the content guard")

    control.guard_latest_content = guard_with_exit_fault

    def fail_every_completion(lease, **kwargs):
        raise RuntimeError("observation commit fault")

    control.complete_observation_processing = fail_every_completion

    with pytest.raises(ParseWaveError, match="content_guard"):
        pipeline.parse_wave(
            str(uuid.uuid4()), page_kinds=["match"], settings=_settings()
        )

    assert len(records) == 2


def test_two_observations_of_one_target_retire_it_once_and_keep_the_wave(
    tmp_path,
):
    # One recovery cohort can hold several logical_refresh_ids of the same
    # target.  The first retires it; the second must neither count again nor
    # fail the wave, or the cohort dies on the very record this fix isolates.
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    url = "https://fbref.com/en/squads/d5120000/1938/Austria-Stats"
    target = PageTarget(
        source="fbref",
        page_kind="squad",
        target_id="fbref:squad:d5120000",
        canonical_url=url,
        source_ids={"squad_id": "d5120000"},
    )
    html = _archive_shell(url, identity=False)
    for _ in range(2):
        refresh, record = _commit_for_parse(raw, target, html)
        control.fetches.append({
            "target_id": record.target_id,
            "page_kind": record.page_kind,
            "logical_refresh_id": refresh,
        })
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=BronzePageContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()),
        page_kinds=["squad"],
        settings=replace(_settings("backfill"), shard_size=25),
    )

    assert result.failures == []
    assert result.dead_lettered == 1
    assert control.events.count(f"contract_quarantine:{target.target_id}") == 1
    assert control.frontier[target.target_id]["state"] == "quarantined"


@pytest.mark.parametrize(
    "exception",
    [
        TrinoError("SQL execution failed: coordinator unavailable"),
        ContentGuardFailure("content guard did not hold for the cohort"),
    ],
    ids=["TrinoError", "ContentGuardFailure"],
)
def test_infrastructure_failure_on_a_repeat_observation_fails_the_wave(
    tmp_path, exception
):
    # Same two observations of one target, but the world breaks on the second.
    # The target is already retired, so every suppressing branch would happily
    # swallow this one -- which is exactly how a wave could finish green after
    # the control store or the coordinator died (#1317, раунд 4).  Classifying
    # the exception before any suppression is what keeps it loud.
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    url = "https://fbref.com/en/squads/d5120000/1938/Austria-Stats"
    target = PageTarget(
        source="fbref",
        page_kind="squad",
        target_id="fbref:squad:d5120000",
        canonical_url=url,
        source_ids={"squad_id": "d5120000"},
    )
    html = _archive_shell(url, identity=False)
    for _ in range(2):
        refresh, record = _commit_for_parse(raw, target, html)
        control.fetches.append({
            "target_id": record.target_id,
            "page_kind": record.page_kind,
            "logical_refresh_id": refresh,
        })
    control.frontier[record.target_id] = {
        "target_id": record.target_id,
        "page_kind": record.page_kind,
        "source_ids": dict(record.source_ids),
        "state": "fetched",
        "last_content_hash": record.content_hash,
    }
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=BronzePageContractWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )

    class BreaksOnceTheTargetIsRetired(BronzePageContractWriter):
        def persist_page(self, page, **kwargs):
            if pipeline._dead_lettered_targets:
                raise exception
            return super().persist_page(page, **kwargs)

    pipeline.generic_writer = BreaksOnceTheTargetIsRetired()

    with pytest.raises(ParseWaveError, match=type(exception).__name__):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["squad"],
            settings=replace(_settings("backfill"), shard_size=25),
        )

    # The first observation still retired the page exactly once...
    assert control.events.count(f"contract_quarantine:{target.target_id}") == 1
    assert control.frontier[target.target_id]["state"] == "quarantined"
    # ...and the outage on the second was not folded into that verdict: the
    # reason still names the page contract, never the broken dependency.
    reason = str(control.frontier[target.target_id]["last_error_message"])
    assert reason.startswith("dead_letter:GenericPersistenceError:")
    assert type(exception).__name__ not in reason


def test_live_waves_profile_each_wave_by_stage(tmp_path):
    """#1320: every progress document splits wave time by storage stage."""

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    now = [0.0]

    def spend(seconds):
        now[0] += seconds

    pipeline.stage_clock = lambda: now[0]
    pipeline.sleep = spend
    pipeline.clock = lambda: datetime(2026, 9, 26, tzinfo=timezone.utc)

    @contextmanager
    def guard(*_args):
        spend(0.5)  # lock SQL on enter
        yield True
        spend(0.25)  # commit on exit

    control.spend = spend
    control.guard = guard
    raw.spend = spend
    pipeline.generic_writer.spend = spend
    pipeline.typed_adapter.writer = SimpleNamespace(spend=spend)

    def fetch_wave(*_args, **_kwargs):
        pipeline._wait_for_slot(
            datetime(2026, 9, 26, 0, 0, 6, tzinfo=timezone.utc)
        )
        pipeline.raw_store.spend(0.5)
        pipeline.control.spend(0.25)
        spend(2.0)  # network, outside every store
        return WaveResult(claimed=1, fetched=1)

    def parse_wave(*_args, **_kwargs):
        pipeline.raw_store.spend(0.125)
        with pipeline.control.guard("target") as verdict:
            assert verdict is True
            # A typed write under the content lock is Trino time, not Postgres.
            pipeline.typed_adapter.writer.spend(1.5)
        pipeline.generic_writer.spend(4.0)
        pipeline.control.spend(0.75)
        spend(1.0)  # parse CPU
        return WaveResult(cohort_size=1, parsed=1)

    pipeline.fetch_wave = fetch_wave
    pipeline.parse_wave = parse_wave
    documents = []

    result = pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="current-live",
        page_kinds=["match"],
        settings=_settings(),
        max_batches=2,
        on_batch=documents.append,
    )

    first = documents[0]
    assert first["fetch"]["domain_wait_ms"] == 6000
    assert first["fetch"]["raw_store_ms"] == 500
    assert first["fetch"]["postgres_ms"] == 250
    assert first["fetch"]["wall_ms"] == 8750
    assert first["parse"]["raw_store_ms"] == 125
    assert first["parse"]["postgres_ms"] == 1500
    assert first["parse"]["trino_typed_ms"] == 1500
    assert first["parse"]["trino_generic_ms"] == 4000
    assert first["parse"]["wall_ms"] == 8125
    # The run aggregate sums the stages across batches like any counter.
    assert result.parse.trino_generic_ms == 8000
    assert result.fetch.wall_ms == 17500
    # The stores are the real ones again once the waves are over.
    assert pipeline.control is control
    assert pipeline.raw_store is raw
    assert pipeline._stage_ms is None


def test_profiled_wave_restores_the_stores_when_the_wave_raises(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    writer = FakeWriter()
    pipeline = FBrefPipeline(control, raw, generic_writer=writer)
    typed_writer = pipeline.typed_adapter.writer

    pipeline.sleep = lambda seconds: None
    pipeline.clock = lambda: datetime(2026, 9, 26, tzinfo=timezone.utc)
    slot = datetime(2026, 9, 26, 0, 0, 2, tzinfo=timezone.utc)
    with pytest.raises(RuntimeError):
        with pipeline._profiled_wave() as outer:
            with pytest.raises(ValueError):
                with pipeline._profiled_wave() as inner:
                    pipeline._wait_for_slot(slot)
                    raise ValueError("inner wave failed")
            # The outer wave keeps counting once the inner one is gone.
            assert pipeline._stage_ms is outer
            pipeline._wait_for_slot(slot)
            raise RuntimeError("wave failed")

    assert inner["domain_wait_ms"] == 2000
    assert outer["domain_wait_ms"] == 2000

    assert pipeline.control is control
    assert pipeline.raw_store is raw
    assert pipeline.generic_writer is writer
    assert pipeline.typed_adapter.writer is typed_writer
    assert pipeline._stage_ms is None


# --- transient Trino failure while persisting a parse (#1759) ----------------


def _trino_split_error(page_kind):
    """TrinoTableManager._execute wrapping ICEBERG_CANNOT_OPEN_SPLIT."""

    from trino.exceptions import TrinoExternalError

    driver = TrinoExternalError(
        {
            "errorName": "ICEBERG_CANNOT_OPEN_SPLIT",
            "errorType": "EXTERNAL",
            "message": (
                "Error opening Iceberg split s3://football/warehouse/"
                f"fbref_table_cells/data/page_kind={page_kind}/x.parquet: "
                "Failed to open S3 file"
            ),
        },
        "20261017_082603_00001_x8c8i",
    )
    error = TrinoError(f"SQL execution failed: {driver}")
    error.__cause__ = driver
    return error


def _trino_cancel_error(context):
    """The driver's cursor-close cancel replacing the in-flight error."""

    from trino.exceptions import TrinoConnectionError

    error = TrinoConnectionError(
        "failed to cancel query: HTTPSConnectionPool(host='trino', "
        "port=8443): Max retries exceeded"
    )
    error.__context__ = context
    return error


def _replay_04_10():
    from trino.exceptions import TrinoConnectionError

    return _trino_cancel_error(
        TrinoConnectionError("failed to fetch: Max retries exceeded")
    )


def _replay_17_10_00():
    return _trino_split_error("match")


def _replay_17_10_06():
    return _trino_cancel_error(_trino_split_error("schedule"))


def _trino_user_error():
    from trino.exceptions import TrinoUserError

    driver = TrinoUserError(
        {
            "errorName": "COLUMN_NOT_FOUND",
            "errorType": "USER_ERROR",
            "message": "Column 'cell_idx' cannot be resolved",
        },
        "20261017_082603_00002_x8c8i",
    )
    error = TrinoError(f"SQL execution failed: {driver}")
    error.__cause__ = driver
    return error


class _FlakyTrinoWriter(FakeWriter):
    """Raise the scripted errors in order, then persist like FakeWriter."""

    def __init__(self, errors):
        super().__init__()
        self.errors = list(errors)

    def persist_page(self, page, **kwargs):
        if self.errors:
            raise self.errors.pop(0)
        return super().persist_page(page, **kwargs)


def _transient_cohort(tmp_path, *, count, errors):
    control, pipeline, target_ids = _dead_letter_cohort(tmp_path, count=count)
    for item in control.fetches:
        item["attempt_id"] = pipeline.raw_store.read_fetch_record(
            item["logical_refresh_id"]
        ).attempt_id
    pipeline.generic_writer = _FlakyTrinoWriter(errors)
    # What run_live_waves switches on for its own waves.
    pipeline._defer_transient_parse = True
    return control, pipeline, target_ids


@pytest.mark.parametrize(
    "make_error",
    [_replay_04_10, _replay_17_10_00, _replay_17_10_06],
    ids=["04.10-cancel", "17.10-00-split", "17.10-06-split-then-cancel"],
)
@pytest.mark.parametrize("batch_persist", [False, True], ids=["seq", "batch"])
def test_transient_trino_failure_defers_target_to_next_parse_wave(
    tmp_path, make_error, batch_persist
):
    error = make_error()
    # In batch mode the batch write fails first and the per-item fallback
    # meets the same blink; either way the next wave finds Trino back.
    control, pipeline, target_ids = _transient_cohort(
        tmp_path, count=1, errors=[error]
    )
    pipeline.batch_persist_enabled = batch_persist
    if batch_persist:
        pipeline.generic_writer.batch_error = error
    run_id = str(uuid.uuid4())
    settings = _settings("backfill")

    first = pipeline.parse_wave(run_id, page_kinds=["squad"], settings=settings)

    assert first.failures == []
    assert first.parsed == 0
    assert first.deferred_parse_failures == [
        f"{target_ids[0]}:{type(error).__name__}"
    ]
    assert control.frontier[target_ids[0]]["state"] == "fetched"

    pipeline.generic_writer.batch_error = None
    second = pipeline.parse_wave(run_id, page_kinds=["squad"], settings=settings)

    assert second.failures == []
    assert second.deferred_parse_failures == []
    assert second.parsed == 1


@pytest.mark.parametrize(
    "make_error",
    [
        _trino_user_error,
        lambda: _trino_cancel_error(_trino_user_error()),
        lambda: TrinoError("SQL execution failed: coordinator unavailable"),
    ],
    ids=["sql-error", "cancel-masking-sql-error", "bare-trino-error"],
)
def test_permanent_trino_failure_still_fails_the_wave(tmp_path, make_error):
    _control, pipeline, _ids = _transient_cohort(
        tmp_path, count=1, errors=[make_error()]
    )

    with pytest.raises(ParseWaveError):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["squad"],
            settings=_settings("backfill"),
        )


def test_single_parse_wave_outside_live_run_stays_loud(tmp_path):
    # parse_fbref_wave and the recovery drain have no later wave in this
    # process to retry a deferred target, so they keep failing loudly.
    _control, pipeline, _ids = _transient_cohort(
        tmp_path, count=1, errors=[_replay_17_10_00()]
    )
    pipeline._defer_transient_parse = False

    with pytest.raises(ParseWaveError, match="TrinoError"):
        pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["squad"],
            settings=_settings("backfill"),
        )


def test_sql_error_masked_by_a_failed_reconnect_stays_loud():
    # A connection error raised while handling a SQL error, chained to a
    # transport cause: the SQL error rides only __context__.
    from trino.exceptions import TrinoConnectionError

    connection = TrinoConnectionError("failed to execute: Connection refused")
    connection.__cause__ = ConnectionError("Connection refused")
    connection.__context__ = _trino_user_error()

    assert not pipeline_module._is_transient_trino_failure(connection)
    assert pipeline_module._is_transient_trino_failure(_replay_17_10_06())


def test_third_transient_failure_of_one_target_is_loud(tmp_path):
    _control, pipeline, target_ids = _transient_cohort(
        tmp_path, count=1, errors=[_replay_17_10_00() for _ in range(3)]
    )
    run_id = str(uuid.uuid4())
    settings = _settings("backfill")

    for _ in range(2):
        result = pipeline.parse_wave(
            run_id, page_kinds=["squad"], settings=settings
        )
        assert len(result.deferred_parse_failures) == 1

    with pytest.raises(ParseWaveError, match=target_ids[0]):
        pipeline.parse_wave(run_id, page_kinds=["squad"], settings=settings)


@pytest.mark.parametrize(
    ("count", "failing", "raises"),
    [(10, 6, True), (25, 5, False), (25, 6, False)],
)
def test_mass_transient_trino_failures_fail_the_wave(
    tmp_path, count, failing, raises
):
    _control, pipeline, _ids = _transient_cohort(
        tmp_path,
        count=count,
        errors=[_replay_17_10_00() for _ in range(failing)],
    )

    def execute():
        return pipeline.parse_wave(
            str(uuid.uuid4()),
            page_kinds=["squad"],
            settings=replace(_settings("backfill"), shard_size=25),
        )

    if raises:
        with pytest.raises(
            ParseWaveError, match=f"mass_parse_deferrals={failing} of {count}"
        ):
            execute()
    else:
        result = execute()
        assert len(result.deferred_parse_failures) == failing
        assert result.parsed == count - failing


@pytest.mark.parametrize(
    ("batches", "raises"),
    [(5, False), (6, True)],
)
def test_run_level_deferred_parse_failure_ceiling_is_above_twenty_five(
    tmp_path, batches, raises
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    pipeline.fetch_wave = lambda *_a, **_k: WaveResult(claimed=25, fetched=25)
    calls = []

    def fake_parse(*_args, **_kwargs):
        calls.append(1)
        if len(calls) > batches:
            # The final retry after the last batch finds Trino back.
            pipeline._parse_deferrals_pending = False
            return WaveResult(cohort_size=5, parsed=5)
        pipeline._parse_deferrals_pending = True
        return WaveResult(
            cohort_size=25,
            parsed=20,
            deferred_parse_failures=[
                f"fbref:match:{n:08x}:TrinoError" for n in range(5)
            ],
        )

    pipeline.parse_wave = fake_parse

    def execute():
        return pipeline.run_live_waves(
            str(uuid.UUID(int=17590 + batches)),
            worker_id="match-worker",
            page_kinds=["match"],
            settings=_settings(),
            max_batches=batches,
        )

    if raises:
        with pytest.raises(ParseWaveError, match="mass_parse_deferrals_run=30"):
            execute()
    else:
        result = execute()
        assert len(result.parse.deferred_parse_failures) == 25
        assert len(calls) == batches + 1


def _drain_run(tmp_path, waves, **fetch):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    fetches = fetch.pop("fetches", None)
    pipeline.fetch_wave = (
        (lambda *_a, **_k: fetches.pop(0))
        if fetches is not None
        else (lambda *_a, **_k: WaveResult(claimed=1, fetched=1, **fetch))
    )
    flags = []

    def fake_parse(*_args, **_kwargs):
        flags.append(pipeline._defer_transient_parse)
        wave = waves.pop(0)
        pipeline._parse_deferrals_pending = bool(wave.deferred_parse_failures)
        return wave

    pipeline.parse_wave = fake_parse

    def execute(**kwargs):
        return pipeline.run_live_waves(
            str(uuid.UUID(int=17599)),
            worker_id="schedule-worker",
            page_kinds=["schedule"],
            settings=_settings(),
            **{"max_batches": 5, **kwargs},
        )

    return pipeline, flags, execute


def _deferred_wave():
    return WaveResult(
        cohort_size=1,
        deferred_parse_failures=["fbref:schedule:646:2026:TrinoError"],
    )


def test_run_retries_deferred_parse_after_budget_ends_the_loop(tmp_path):
    waves = [_deferred_wave(), WaveResult(cohort_size=1, parsed=1)]
    pipeline, flags, execute = _drain_run(
        tmp_path, waves, budget_exhausted=True
    )

    result = execute()

    assert waves == []
    assert result.batches == 1
    assert result.parse.parsed == 1
    assert flags == [True, True]
    assert pipeline._defer_transient_parse is False


def test_run_fails_when_final_parse_retry_defers_again(tmp_path):
    waves = [_deferred_wave(), _deferred_wave()]
    _pipeline, _flags, execute = _drain_run(
        tmp_path, waves, budget_exhausted=True
    )

    with pytest.raises(
        ParseWaveError, match="persisted through the final parse retry"
    ):
        execute()


def test_deadline_stop_does_not_reparse(tmp_path):
    waves = [_deferred_wave()]
    pipeline, _flags, execute = _drain_run(tmp_path, waves)
    ticks = iter([0.0, 10.0])
    pipeline.monotonic = lambda: next(ticks)

    result = execute(deadline_monotonic=5.0)

    assert result.deadline_reached is True
    assert waves == []


def test_deferral_already_retried_needs_no_final_parse(tmp_path):
    waves = [_deferred_wave(), WaveResult(cohort_size=1, parsed=1)]
    _pipeline, _flags, execute = _drain_run(tmp_path, waves)

    result = execute(max_batches=2)

    assert waves == []
    assert result.batches == 2


def test_frontier_closed_run_does_not_reparse(tmp_path):
    waves = [_deferred_wave(), WaveResult()]
    _pipeline, _flags, execute = _drain_run(
        tmp_path,
        waves,
        fetches=[WaveResult(claimed=1, fetched=1), WaveResult()],
    )

    result = execute()

    assert result.frontier_closed is True
    assert waves == []


def _session_abort_error(reason, *, strict_close_failed=False):
    """Replay real transport flags through the fetcher classifier (#1588)."""
    from unittest.mock import MagicMock
    from scrapers.fbref.camoufox_fetch import CamoufoxFbrefTransport
    from scrapers.fbref.fetcher import FBrefFetcher
    from scrapers.fbref.proxy_lease import FBrefProxyLeaseError

    transport = CamoufoxFbrefTransport(geoip=False, max_network_bytes=4096)
    if reason == "byte_budget_exhausted":
        transport._abort_session_for_byte_budget("response_exceeded_reservation")
    elif reason == "request_budget_exhausted":
        transport._request_budget_exhausted = True
    elif reason == "unrouted_websocket_upgrade":
        request = MagicMock(
            resource_type="websocket", url="wss://fbref.com/socket",
            redirected_from=None,
        )
        request.is_navigation_request.return_value = False
        transport._on_response(SimpleNamespace(
            request=request, status=101, headers={},
        ))
    stats = transport.traffic_stats()
    fetcher = FBrefFetcher.__new__(FBrefFetcher)
    fetcher._http_session = None
    fetcher.bootstrap_url = "https://fbref.com/en/"
    fetcher._transport = MagicMock()
    fetcher._transport.fetch.return_value = None
    fetcher._transport.traffic_delta.return_value = stats
    fetcher._lease_client = MagicMock()
    fetcher._provider_context = {}
    fetcher._provider_http_ready = False
    fetcher._provider_max_bytes = 50 * 1024 * 1024
    fetcher._provider_total_bytes = (
        3_100_000 if reason == "browser_provider_cap_exhausted" else 0
    )
    fetcher._provider_bootstrap_max_bytes = 3_100_000
    fetcher._provider_bootstrap_spent_bytes = fetcher._provider_total_bytes
    fetcher._provider_lease_observed_bytes = 0
    fetcher._provider_lease = SimpleNamespace(lease_id="dead-exit", max_bytes=4096)
    if reason in {"browser_provider_cap_exhausted", "browser_provider_drain_failed"}:
        stats.update(
            geoip_lookup_failed=True,
            geoip_transport_failure=True,
            real_bytes_downloaded=3_100_000,
        )
        if reason == "browser_provider_drain_failed":
            stats.update(geoip_lookup_failed=False, geoip_transport_failure=False)
        drain_error = FBrefProxyLeaseError("dead port")
        drain_error.session_failure_reason = "provider_meter_unavailable"
        fetcher._lease_client.wait_drained.side_effect = drain_error
    else:
        fetcher._lease_client.wait_drained.return_value = SimpleNamespace(
            total_bytes=100,
            budget_exceeded=False,
        )
    fetcher._lease_client.close_strict.return_value = SimpleNamespace(
        total_bytes=0 if reason == "browser_provider_cap_exhausted" else 100
    )
    if strict_close_failed:
        fetcher._lease_client.close_strict.side_effect = FBrefProxyLeaseError(
            "strict close rejected: uncertain accounting"
        )
    with pytest.raises(FetchError) as raised:
        fetcher.ensure_clearance()
    if reason == "unrouted_websocket_upgrade":
        from scrapers.fbref.camoufox_fetch import (
            UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES,
        )
        assert raised.value.browser_unobserved_bytes == (
            UNEXPECTED_BROWSER_NETWORK_RESERVATION_BYTES
        )
    return raised.value


def _session_failure_wave(
    tmp_path, failing_indices, *, size=8, live=None, reason="byte_budget_exhausted"
):
    run_id = str(uuid.UUID(int=1588))
    leases = [_match_fetch_lease(run_id, n) for n in range(1, size + 1)]
    raw = _raw_store(tmp_path)
    control = FakeMatchCohortControl(raw, [leases])
    control.run.update(request_limit=4000, byte_limit=2048 * 1024 * 1024)
    error = _session_abort_error(reason)
    calls = []

    class Fetcher(FakeFetcher):
        def fetch(self, url, **kwargs):
            calls.append(url)
            if url in {leases[n].canonical_url for n in failing_indices}:
                raise error
            return super().fetch(url, **kwargs)

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: Fetcher(control.events, b"<html>ok</html>"),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    def execute():
        return pipeline.fetch_wave(
            run_id,
            worker_id="match-worker",
            page_kinds=["match"],
            settings=replace(
                _settings(),
                shard_size=size,
                request_limit=4000,
                byte_limit=2048 * 1024 * 1024,
            ),
            _live_session=live,
        )

    return execute, control, leases, calls


@pytest.mark.parametrize(
    "reason",
    [
        "byte_budget_exhausted",
        "request_budget_exhausted",
        "browser_provider_cap_exhausted",
        "browser_provider_drain_failed",
        "unrouted_websocket_upgrade",
    ],
)
def test_session_abort_defers_once_and_continues_wave(tmp_path, reason):
    execute, control, leases, calls = _session_failure_wave(
        tmp_path, {0}, reason=reason
    )
    result = execute()
    assert result.deferred_session_failures == 1
    assert result.fetched == 7
    assert result.failures == []
    assert len(calls) == 8
    assert len(control.failed) == 1
    assert control.failed[0][0] == leases[0]
    assert control.failed[0][1]["requeue"] is True
    assert control.failed[0][1]["provider_billed_bytes"] == (
        0 if reason == "browser_provider_cap_exhausted" else 100
    )
    assert not control.failed[0][1].get("session_retry")
    assert control.events.index("session_close") < control.events.index(
        "session_open", control.events.index("session_close")
    )


def test_max_consecutive_session_aborts_stop_before_next_target(tmp_path):
    exhausted = set(range(MAX_CLEARANCE_EXHAUSTED_TARGETS))
    execute, control, leases, calls = _session_failure_wave(tmp_path, exhausted)
    with pytest.raises(FetchWaveError, match="clearance_session_refreshes_exhausted"):
        execute()
    assert len(calls) == MAX_CLEARANCE_EXHAUSTED_TARGETS
    assert len(control.failed) == MAX_CLEARANCE_EXHAUSTED_TARGETS
    assert all(kwargs["requeue"] for _, kwargs in control.failed)
    assert [e for e in control.events if e.startswith("requeue:")] == [
        f"requeue:{lease.target_id}"
        for lease in leases[MAX_CLEARANCE_EXHAUSTED_TARGETS:]
    ]


@pytest.mark.parametrize(
    "size, failing, raises",
    [
        (10, {0, 1, 3, 4, 6}, False),  # floor: five failures
        (12, {0, 1, 3, 4, 6, 7}, False),  # exactly half
        (11, {0, 1, 3, 4, 6, 7}, True),  # six and more than half
    ],
)
def test_session_abort_fraction_guard(tmp_path, size, failing, raises):
    execute, control, leases, calls = _session_failure_wave(
        tmp_path, failing, size=size
    )
    if raises:
        with pytest.raises(FetchWaveError, match="mass_session_failures=6"):
            execute()
        assert len(calls) == 8
        assert f"requeue:{leases[-1].target_id}" in control.events
    else:
        result = execute()
        assert result.deferred_session_failures == len(failing)
        assert result.fetched == size - len(failing)


def test_session_abort_streak_survives_wave_boundary(tmp_path):
    live = pipeline_module._LiveFetchSession()
    execute, control, _, _ = _session_failure_wave(
        tmp_path / "a", {0, 1}, size=2, live=live
    )
    assert execute().deferred_session_failures == 2
    remaining = MAX_CLEARANCE_EXHAUSTED_TARGETS - 2
    execute, _, _, calls = _session_failure_wave(
        tmp_path / "b",
        set(range(remaining)),
        size=remaining + 1,
        live=live,
    )
    with pytest.raises(FetchWaveError, match="clearance_session_refreshes_exhausted"):
        execute()
    assert len(calls) == remaining
    live.close(control, status="failed")


@pytest.mark.parametrize("prior, raises", [(24, False), (25, True)])
def test_session_abort_run_limit_survives_wave_boundary(tmp_path, prior, raises):
    live = pipeline_module._LiveFetchSession(deferred_session_failures=prior)
    execute, control, _, calls = _session_failure_wave(tmp_path, {0}, live=live)
    if raises:
        with pytest.raises(FetchWaveError, match="mass_session_failures=26"):
            execute()
        assert len(calls) == 1
    else:
        assert execute().deferred_session_failures == 1
    live.close(control, status="closed")


def test_session_deferrals_zero_work_is_red(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.get_run_target_counts = lambda _: {"skipped": 1}
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    pipeline.fetch_wave = lambda *_a, **_k: WaveResult(
        claimed=1, deferred_session_failures=1
    )
    pipeline.parse_wave = lambda *_a, **_k: WaveResult()
    with pytest.raises(FetchWaveError, match="no page fetched"):
        pipeline.run_live_waves(
            str(uuid.UUID(int=1588)),
            worker_id="w",
            page_kinds=["match"],
            settings=_settings(),
            max_batches=1,
        )


@pytest.mark.parametrize(
    "finalizer_fails, budget_exceeded", [(False, False), (True, False), (False, True)]
)
def test_session_abort_persistent_settlement_precedes_reset(
    tmp_path, finalizer_fails, budget_exceeded
):
    raw = _raw_store(tmp_path)
    control = PersistentFakeControl(raw)
    control.force_page_budget_exceeded = budget_exceeded

    class Fetcher(PersistentFakeFetcher):
        def fetch(self, url, **kwargs):
            self.events.append("http_abort")
            raise FetchError(
                "local session byte admission stopped",
                error_class="hard_transport_policy",
                session_failure_reason="byte_budget_exhausted",
                browser_requests=1,
                browser_bootstrap_attempts=1,
                provider_billed_bytes=120,
            )

        def reset_clearance(self):
            self.events.append("reset")

        def finalize_metered_session(self):
            if finalizer_fails:
                raise RuntimeError("unknown provider tail")
            return super().finalize_metered_session()

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: Fetcher(control.events),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    def execute():
        return pipeline.fetch_wave(
            str(uuid.UUID(int=1)),
            worker_id="w",
            page_kinds=["competition_index"],
            settings=_persistent_settings(),
        )

    if finalizer_fails:
        with pytest.raises(FetchWaveError, match="finalizer failed"):
            execute()
        assert "reset" not in control.events
        assert control.events.count("meter_begin") == 1
    else:
        result = execute()
        assert result.deferred_session_failures == (0 if budget_exceeded else 1)
        if budget_exceeded:
            assert result.budget_exhausted
            assert "reset" not in control.events
        else:
            order = [
                control.events.index(e)
                for e in (
                    "page_settle",
                    "provider_finalize",
                    "tail_settle",
                    "session_close",
                    "reset",
                )
            ]
            assert order == sorted(order)
        assert control.run["bytes_used"] == 130
        assert control.run["bytes_reserved"] == 0


@pytest.mark.parametrize("kind,policy,hours", [
    ("season", "weekly", 160), ("season_stats", "weekly", 160),
    ("squad", "monthly", 664),
])
def test_1325_current_enrichment_seed_and_fetch_cadence(monkeypatch, kind, policy, hours):
    from datetime import timedelta
    import scrapers.fbref.pipeline as module
    now = datetime(2026, 10, 20, 0, 15, tzinfo=timezone.utc)
    monkeypatch.setattr(module, "_utcnow", lambda: now)
    assert module._frontier_policy(kind, historical=False)[0] == policy
    assert module._frontier_policy(kind, historical=False)[1] < module._frontier_policy("match", historical=False)[1]
    target = PageTarget(source="fbref", page_kind=kind, target_id=f"fbref:{kind}:1325",
                        canonical_url="https://fbref.com/en/comps/9/2026-2027",
                        source_ids={"competition_id": "9", "season_id": "2026-2027"})
    assert module.frontier_target(target).refresh_policy == policy
    assert module.frontier_target(target, historical=True).refresh_policy == "historical_once"
    due = module._next_fetch_at(kind, historical=False)
    assert due == now + timedelta(hours=hours)
    # Every normal six-hour phase, including a two-hour execution allowance.
    sla = 672 if kind == "squad" else 168
    for phase_minutes in range(360):
        assert (due-now) + timedelta(minutes=phase_minutes, hours=2) < timedelta(hours=sla)
    assert module._frontier_policy(kind, historical=True) == ("historical_once", 10)
    assert module._next_fetch_at(kind, historical=True) is None


def test_1325_new_urgent_between_admission_and_claim_defers_cleanly(tmp_path):
    from scrapers.fbref.control import CohortTarget
    from scrapers.fbref.pipeline import FBrefPipeline
    control = FakeControl()
    control.claim_targets = lambda *a, **k: []
    control.get_run_target_counts = lambda *a: {}
    control.create_due_run_cohort = lambda *a, **k: [CohortTarget("season", str(uuid.uuid4()), 0)]
    control.count_skipped_enrichment = lambda run, ids: int(ids == ["season"])
    pipeline = FBrefPipeline(control, _raw_store(tmp_path), generic_writer=FakeWriter())
    settings = PipelineSettings(run_type="current", request_limit=100, byte_limit=50*1024*1024)
    pipeline._remaining_wave_limit = lambda *a, **k: 25
    result = pipeline.fetch_wave("run", worker_id="worker", page_kinds=["season"], settings=settings)
    assert result.claimed == result.cohort_size == 0
    assert result.failures == []


def test_1325_live_cycle_continues_after_enrichment_handback(tmp_path):
    from scrapers.fbref.control import CohortTarget
    control = FakeControl()
    control.claim_targets = lambda *a, **k: []
    control.get_run_target_counts = lambda *a: {}
    control.create_due_run_cohort = lambda *a, **k: [CohortTarget("season", str(uuid.uuid4()), 0)]
    control.count_skipped_enrichment = lambda run, ids: int(ids == ["season"])
    pipeline = FBrefPipeline(control, _raw_store(tmp_path), generic_writer=FakeWriter())
    pipeline._remaining_wave_limit = lambda *a, **k: 25
    original_fetch = pipeline.fetch_wave
    calls = []

    def fetch(*args, **kwargs):
        calls.append(len(calls))
        if len(calls) == 1:
            return original_fetch(*args, **kwargs)
        if len(calls) == 2:
            # The next admission now sees and fetches the newly urgent match.
            return WaveResult(cohort_size=1, claimed=1, fetched=1)
        return WaveResult()

    pipeline.fetch_wave = fetch
    pipeline.parse_wave = lambda *a, **k: WaveResult()
    result = pipeline.run_live_waves(
        str(uuid.uuid4()), worker_id="current", page_kinds=["season", "match"],
        settings=_settings(), max_batches=3,
    )
    assert len(calls) == 3
    assert result.fetch.fetched == 1
    assert result.frontier_closed


@pytest.mark.parametrize("kind", ["generic", "match"])
@pytest.mark.parametrize("mode", ["sequential", "single", "shared"])
@pytest.mark.parametrize("failed_write", [False, True])
def test_processing_work_excludes_shared_writes_and_measures_individual_pages(
    tmp_path, kind, mode, failed_write
):
    if kind == 'match':
        pipeline, control, _ = _pipeline_with_small_durable_matches(tmp_path)
        page_kinds = ['match']
    else:
        pipeline, control, _ = _pipeline_with_saved_generic_pages(tmp_path, ['9', '12'])
        page_kinds = ['competition']
    batch = mode != "sequential"
    pipeline.batch_persist_enabled = batch
    if mode == "single":
        pipeline.batch_persist_matches = 1
    now = [0.0]
    pipeline.stage_clock = lambda: now[0]

    def timed(target, name, seconds):
        original = getattr(target, name)

        def call(*args, **kwargs):
            now[0] += seconds
            return original(*args, **kwargs)

        setattr(target, name, call)

    timed(pipeline.raw_store, 'load_fetch_html', 2)
    timed(pipeline, '_parse_generic', 3)
    timed(pipeline, '_apply_stateful_effects', 13)
    timed(pipeline, '_record_page_completion', 17)
    timed(pipeline, '_record_generic_table_results', 1)
    timed(pipeline, '_match_item_cells' if kind == 'match' else '_generic_item_cells', 4)
    # Batch doubles spend time on every page. Shared work cannot provide an
    # individual measurement, including when a failed batch is retried alone.
    timed(pipeline.generic_writer, 'persist_page', 7)
    if kind == 'match':
        timed(pipeline, '_parse_typed_match', 5)
        timed(pipeline.typed_adapter.writer, 'persist_match', 11)
    if failed_write and batch:
        original_write = pipeline.generic_writer.persist_pages

        def fail_after_shared_write(items):
            original_write(items)
            now[0] += 23
            raise RuntimeError("shared write interrupted")

        pipeline.generic_writer.persist_pages = fail_after_shared_write
    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=page_kinds, settings=_settings()
    )
    assert result.parsed == 2
    measurements = [row['processing_work_ms'] for row in control.observations.values()]
    if mode == "shared":
        assert measurements == [None, None]
        return
    expected = 2 + 3 + 1 + 13 + 17 + 7
    if batch:
        expected += 4
    if failed_write and batch:
        expected += 23 + 7
    if kind == 'match':
        expected += 5 + 11
    assert measurements == [expected * 1000] * 2


def test_incomplete_preparation_does_not_publish_processing_measurement(tmp_path):
    pipeline, control, _ = _pipeline_with_small_durable_matches(tmp_path)
    original = pipeline._parse_typed_match
    calls = [0]

    def fail_preparation_once(*args):
        calls[0] += 1
        if calls[0] == 1:
            raise ValueError('preparation interrupted')
        return original(*args)

    pipeline._parse_typed_match = fail_preparation_once
    result = pipeline.parse_wave(str(uuid.uuid4()), page_kinds=['match'], settings=_settings())
    assert result.parsed == 2
    assert next(iter(control.observations.values()))['processing_work_ms'] is None


@pytest.mark.parametrize("strict_close_failed", [False, True])
def test_27_october_403_refresh_then_unrouted_upgrade(tmp_path, strict_close_failed):
    run_id = str(uuid.UUID(int=1588))
    first, following = [_match_fetch_lease(run_id, n) for n in (1, 2)]
    retry = replace(first, attempt_id=str(uuid.UUID(int=9999)), attempt_number=2)
    raw = _raw_store(tmp_path)
    control = FakeMatchCohortControl(raw, [[first, following], [retry]])
    control.run.update(request_limit=4000, byte_limit=2048 * 1024 * 1024)
    opened = []
    fetched = []

    class Fetcher(FakeFetcher):
        def __init__(self):
            super().__init__(control.events, b"<html>ok</html>")
            opened.append(self)

        def ensure_clearance(self):
            if len(opened) == 2:
                # Real response callback -> real metered ensure_clearance.
                raise _session_abort_error(
                    "unrouted_websocket_upgrade",
                    strict_close_failed=strict_close_failed,
                )
            return super().ensure_clearance()

        def fetch(self, url, **kwargs):
            fetched.append(url)
            if len(opened) == 1:
                raise FetchError(
                    "HTTP 403", error_class="http_status", http_status=403,
                    target_requests=1, http_status_history=(403,),
                    provider_billed_bytes=50,
                )
            return super().fetch(url, **kwargs)

    pipeline = FBrefPipeline(
        control, raw, generic_writer=FakeWriter(),
        fetcher_factory=lambda *_: Fetcher(), sleep=lambda _: None, clock=lambda: NOW,
    )
    kwargs = dict(
        worker_id="w", page_kinds=["match"],
        settings=replace(_settings(), shard_size=2, request_limit=4000,
                         byte_limit=2048 * 1024 * 1024),
    )
    if strict_close_failed:
        with pytest.raises(FetchWaveError, match="hard_transport_policy"):
            pipeline.fetch_wave(run_id, **kwargs)
        assert len(opened) == 2
        assert fetched == [first.canonical_url]
        assert control.failed[-1][1]["requeue"] is False
    else:
        result = pipeline.fetch_wave(run_id, **kwargs)
        assert result.deferred_session_failures == 1
        assert result.fetched == 1
        assert result.failures == []
        assert len(opened) == 3
        assert fetched == [first.canonical_url, following.canonical_url]
        assert control.failed[-1][1]["requeue"] is True
        assert control.failed[-1][1]["provider_billed_bytes"] == 100
    assert control.failed[0][1]["session_retry"] is True


@pytest.mark.parametrize("batched", [False, True])
@pytest.mark.parametrize("scheduler_fails", [False, True])
def test_scored_incomplete_match_fails_page_and_requests_refetch_without_dead_letter(tmp_path, monkeypatch, batched, scheduler_fails):
    from scrapers.fbref import match_parser
    pipeline, control, records, _generic, typed = _pipeline_with_saved_matches(tmp_path, ("0701e218",))
    monkeypatch.setattr(match_parser, "parse_events_from_scorebox", lambda *_: None)
    pipeline.batch_persist_enabled = batched
    refetches = []
    def refetch(target_id, **kwargs):
        refetches.append((target_id, kwargs))
        if scheduler_fails:
            raise OSError("control unavailable")
        control.frontier[target_id].update(state="retry", last_error_class="IncompleteMatchPageError")
        return True
    control.schedule_incomplete_match_refetch = refetch
    if scheduler_fails:
        with pytest.raises(ParseWaveError, match="control unavailable"):
            pipeline.parse_wave(str(uuid.uuid4()), page_kinds=["match"], settings=_settings())
    else:
        result = pipeline.parse_wave(str(uuid.uuid4()), page_kinds=["match"], settings=_settings())
        assert result.incomplete_match_refetches == 1
        assert result.parsed == 0
        assert result.failures == []
    record = records[0]
    assert refetches == [(record.target_id, {"content_hash": record.content_hash,
                                          "logical_refresh_id": record.logical_refresh_id})]
    assert control.frontier[record.target_id]["state"] == ("fetched" if scheduler_fails else "retry")
    observation = next(iter(control.observations.values()))
    assert observation["status"] == "failed"
    assert observation["error_class"] == ("OSError" if scheduler_fails else "IncompleteMatchPageError")
    if not scheduler_fails:
        recovered = pipeline.recover_unprocessed_wave(
            str(uuid.uuid4()), page_kinds=["match"], settings=_settings(),
        )
        assert recovered.cohort_size == 0
        assert len(refetches) == 1
    manifests = [m for m in control.manifests if m["target_id"] == record.target_id]
    assert not any(m["dataset"] == "typed:__complete__" for m in manifests)
    assert any(m["dataset"] == "__page__" and m["validation_status"] == "failed" for m in manifests)
    assert any(m["dataset"] == "typed:match_events" and m["availability"] == "error" for m in manifests)
    assert typed.calls == []


@pytest.mark.parametrize("batched", [False, True])
def test_scored_match_without_tables_refetches_with_real_generic_writer(tmp_path, monkeypatch, batched):
    from scrapers.fbref.bronze import FBrefGenericBronzeWriter

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    target = PageTarget(
        source="fbref", page_kind="match", target_id="fbref:match:13351335",
        canonical_url="https://fbref.com/en/matches/13351335/test",
        source_ids={"competition_id": "9", "season_id": "2025-2026", "match_id": "13351335"},
    )
    html = '<html><div class="scorebox"><div class="score">1</div><div class="score">0</div></div></html>'
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[target.target_id] = {
        "target_id": target.target_id, "page_kind": "match", "state": "fetched",
        "last_content_hash": record.content_hash, "last_logical_refresh_id": refresh,
    }
    control.fetches = [{"target_id": target.target_id, "page_kind": "match", "logical_refresh_id": refresh}]
    writer = FBrefGenericBronzeWriter(manager=object())
    # Keep real writer validation; only database writes are stubbed.
    monkeypatch.setattr(writer, "ensure_tables", lambda: None)
    monkeypatch.setattr(writer, "_merge_dataframe", lambda _table, frame, **_kwargs: len(frame))
    typed = FakeTypedWriter()
    pipeline = FBrefPipeline(control, raw, generic_writer=writer, typed_adapter=FakeTypedAdapter(typed))
    pipeline.batch_persist_enabled = batched
    refetches = []

    def refetch(target_id, **kwargs):
        refetches.append((target_id, kwargs))
        control.frontier[target_id]["state"] = "retry"
        return True

    control.schedule_incomplete_match_refetch = refetch
    result = pipeline.parse_wave(str(uuid.uuid4()), page_kinds=["match"], settings=_settings())
    assert result.incomplete_match_refetches == 1
    assert result.parsed == 0
    assert refetches == [(target.target_id, {"content_hash": record.content_hash, "logical_refresh_id": refresh})]
    assert control.frontier[target.target_id]["state"] == "retry"
    observation = next(iter(control.observations.values()))
    assert observation["status"] == "failed"
    assert observation["error_class"] == "IncompleteMatchPageError"
    assert typed.calls == []
    assert not any(m["dataset"] == "typed:__complete__" for m in control.manifests)
    for dataset in ("typed:match_events", "typed:lineups", "__page__"):
        assert any(m["dataset"] == dataset and m["validation_status"] == "failed" for m in control.manifests)


@pytest.mark.parametrize("dataset", ["typed:match_events", "typed:lineups"])
@pytest.mark.parametrize("availability,count,persistence", [("empty", 0, "skipped"), ("available", 0, "succeeded")])
def test_acceptance_rejects_zero_rows_for_scored_match(dataset, availability, count, persistence):
    from scrapers.fbref.pipeline import _acceptance_coverage_errors
    target_id = "fbref:match:13351335"
    manifests = []
    for name in ("__page__", "typed:__complete__", "typed:shot_events", "typed:match_events",
                 "typed:lineups", "typed:match_team_stats", "typed:match_managers",
                 "typed:match_officials", "typed:match_keeper_stats", "typed:match_meta", "typed:match_player_stats"):
        manifests.append(dict(target_id=target_id, dataset=name, availability="available",
                              row_count=1, parse_status="succeeded", persistence_status="succeeded",
                              validation_status="succeeded",
                              error_message="scored_match_requires_rows" if name == "typed:__complete__" else None))
    broken = next(m for m in manifests if m["dataset"] == dataset)
    broken.update(availability=availability, row_count=count, persistence_status=persistence,
                  validation_status=persistence, empty_reason="source_empty")
    errors = _acceptance_coverage_errors({"target_ids": [target_id]}, {
        "targets": [dict(target_id=target_id, page_kind="match", status="succeeded",
                         http_status=200, raw_manifest_key="raw", content_hash="hash")],
        "datasets": manifests,
    })
    assert any(f"{target_id}:{dataset}" in error for error in errors)


def test_acceptance_allows_zero_rows_only_for_proven_competition_source_gap():
    from scrapers.fbref.pipeline import _acceptance_coverage_errors
    target_id = "fbref:match:13351335"
    manifests = []
    for name in ("__page__", "typed:__complete__", "typed:shot_events", "typed:match_events",
                 "typed:lineups", "typed:match_team_stats", "typed:match_managers",
                 "typed:match_officials", "typed:match_keeper_stats", "typed:match_meta", "typed:match_player_stats"):
        manifests.append(dict(target_id=target_id, dataset=name, availability="available",
                              row_count=1, parse_status="succeeded", persistence_status="succeeded",
                              validation_status="succeeded",
                              error_message="scored_match_requires_rows" if name == "typed:__complete__" else None))
    for dataset in ("typed:match_events", "typed:lineups"):
        row = next(m for m in manifests if m["dataset"] == dataset)
        row.update(availability="not_applicable", row_count=0, parse_status="succeeded",
                   persistence_status="skipped", validation_status="skipped",
                   empty_reason="competition_source_dataset_unavailable")
    evidence = {
        "targets": [dict(target_id=target_id, page_kind="match", status="succeeded",
                         http_status=200, raw_manifest_key="raw", content_hash="hash",
                         evidence_class="full_match")],
        "datasets": manifests,
    }
    anchor = {"target_ids": [target_id], "coverage_slots": {"match_full": target_id}}
    assert _acceptance_coverage_errors(anchor, evidence) == []

    absent_meta = dict(evidence, datasets=[row for row in manifests if row["dataset"] != "typed:match_meta"])
    assert any(
        f"{target_id}:typed:match_meta" in error
        for error in _acceptance_coverage_errors(anchor, absent_meta)
    )
    meta = next(row for row in manifests if row["dataset"] == "typed:match_meta")
    for wrong_count in (0, 2):
        meta["row_count"] = wrong_count
        assert any(
            f"{target_id}:typed:match_meta" in error
            for error in _acceptance_coverage_errors(anchor, evidence)
        )
    meta["row_count"] = 1

    for dataset in ("typed:match_events", "typed:lineups"):
        row = next(m for m in manifests if m["dataset"] == dataset)
        row["empty_reason"] = "source_container_not_published"
    errors = _acceptance_coverage_errors(anchor, evidence)
    assert any(f"{target_id}:typed:match_events" in error for error in errors)
    assert any(f"{target_id}:typed:lineups" in error for error in errors)

    for dataset in ("typed:match_events", "typed:lineups"):
        row = next(m for m in manifests if m["dataset"] == dataset)
        row["empty_reason"] = "competition_source_dataset_unavailable"
        row["persistence_status"] = "failed"
    errors = _acceptance_coverage_errors(anchor, evidence)
    assert any(f"{target_id}:typed:match_events" in error for error in errors)
    assert any(f"{target_id}:typed:lineups" in error for error in errors)


@pytest.mark.parametrize("batched", [False, True])
@pytest.mark.parametrize("dag_id", ["dag_ingest_fbref", "dag_backfill_fbref"])
def test_incomplete_match_recovery_drains_batches_before_fetch(tmp_path, monkeypatch, batched, dag_id):
    from dags.utils import fbref_pipeline_tasks
    from scrapers.fbref import match_parser

    pipeline, control, records, _generic, typed = _pipeline_with_saved_matches(
        tmp_path, ("0701e218", "a071faa8", "13351335", "13351336"),
    )
    monkeypatch.setattr(match_parser, "parse_events_from_scorebox", lambda *_: None)
    pipeline.batch_persist_enabled = batched
    refetches = []

    def refetch(target_id, **_kwargs):
        refetches.append(target_id)
        control.frontier[target_id]["state"] = "retry"
        return True

    control.schedule_incomplete_match_refetch = refetch
    monkeypatch.setattr(fbref_pipeline_tasks, "_pipeline", lambda: pipeline)
    # Small shards force two all-incomplete cohorts before the empty cohort.
    run_type = "backfill" if dag_id == "dag_backfill_fbref" else "current"
    control.run["run_type"] = run_type
    settings = replace(_settings(run_type), shard_size=2)
    monkeypatch.setattr(fbref_pipeline_tasks, "_settings", lambda **_kwargs: settings)
    recovered = fbref_pipeline_tasks.run_recovery_wave(
        airflow_run_id="manual__incomplete-recovery", dag_id=dag_id,
        page_kinds=["match"], run_type=run_type,
    )
    assert recovered["batches"] == 2
    assert recovered["incomplete_match_refetches"] == 4
    assert recovered["parsed"] == 0
    assert recovered["recovery_stalled"] is False
    assert refetches == [record.target_id for record in records]
    assert len(control.observations) == 4
    assert all(row["status"] == "failed" for row in control.observations.values())
    assert all(row["state"] == "retry" for row in control.frontier.values())
    assert typed.calls == []
    assert not any(m["dataset"] == "typed:__complete__" for m in control.manifests)

    # The subsequent fetch step runs with an offline transport stub.
    pipeline.fetcher_factory = lambda *_: FakeFetcher(control.events, b"<html></html>")
    pipeline.sleep = lambda _: None
    pipeline.clock = lambda: NOW
    fetched = pipeline.fetch_wave(
        str(uuid.uuid4()), worker_id="worker", page_kinds=["competition_index"],
        settings=settings,
    )
    assert fetched.fetched == 1
    assert "http" in control.events


@pytest.mark.parametrize("stage", ["manifest", "observation_fence", "refetch_refused"])
def test_incomplete_match_refetch_keeps_control_failures_fatal(tmp_path, monkeypatch, stage):
    from scrapers.fbref import match_parser

    pipeline, control, _records, _generic, typed = _pipeline_with_saved_matches(tmp_path, ("0701e218",))
    monkeypatch.setattr(match_parser, "parse_events_from_scorebox", lambda *_: None)
    control.schedule_incomplete_match_refetch = lambda *_args, **_kwargs: stage != "refetch_refused"

    def unavailable(*_args, **_kwargs):
        raise OSError("control unavailable")

    if stage == "manifest":
        monkeypatch.setattr(pipeline, "_record_page_completion", unavailable)
    elif stage == "observation_fence":
        monkeypatch.setattr(control, "fail_observation_processing", unavailable)
    with pytest.raises(ParseWaveError, match="IncompleteMatchPageError"):
        pipeline.recover_unprocessed_wave(str(uuid.uuid4()), page_kinds=["match"], settings=_settings())
    assert typed.calls == []
    assert not any(m["dataset"] == "typed:__complete__" for m in control.manifests)
class _DeadlineControl(FakeControl):
    """Persist carryover in control state, never in the pipeline instance."""

    def record_deferred_parse_observations(self, run_id, observations):
        installed = self.run.setdefault("metadata", {}).setdefault(
            "deferred_parse_observations", []
        )
        for item in observations:
            assert any(
                row["attempt_id"] == item["attempt_id"]
                and row["logical_refresh_id"] == item["logical_refresh_id"]
                for row in self.fetches
            ), "carryover requires a successful control attempt"
            key = tuple(item[name] for name in (
                "logical_refresh_id", "parser_version", "typed_parser_version",
                "stateful_parser_version",
            ))
            if self.observations[key]["status"] == "failed":
                evidence = {"run_id": run_id, **item}
                if evidence not in installed:
                    installed.append(evidence)

    def get_run_summary(self, run_id, **versions):
        summary = super().get_run_summary(run_id, **versions)
        pending = self.list_unprocessed_fetches(
            run_type=self.run["run_type"], page_kinds=["match"], limit=25,
            **versions,
        )
        deferred = self.run.get("metadata", {}).get("deferred_parse_observations", [])
        exempt = {row["logical_refresh_id"] for row in deferred}
        missing = sum(row["logical_refresh_id"] not in exempt for row in pending)
        summary.update(
            unvalidated_target_count=missing,
            unprocessed_raw_count=missing,
            lane_unprocessed_raw_count=len(pending),
            global_unprocessed_raw_count=len(pending),
            deferred_parse_observation_count=len(deferred),
        )
        return summary


def _deadline_match_run(tmp_path, *, control_error=False):
    from trino.exceptions import TrinoConnectionError

    raw = _raw_store(tmp_path)
    control = _DeadlineControl(raw)
    control.run["status"] = "running"
    run_id = str(uuid.uuid4())
    target = PageTarget(
        source="fbref", page_kind="match", target_id="fbref:match:0d4d2370",
        canonical_url="https://fbref.com/en/matches/0d4d2370",
        source_ids={"match_id": "0d4d2370", "competition_id": "9", "season_id": "2025-2026"},
    )
    html = gzip.decompress(MATCH_FIXTURE.read_bytes()).decode().replace("0701e218", "0d4d2370")
    refresh, record = _commit_for_parse(raw, target, html)
    control.fetches.append({
        "run_id": run_id, "target_id": target.target_id,
        "page_kind": "match", "logical_refresh_id": refresh,
        "attempt_id": record.attempt_id,
    })
    control.frontier[target.target_id] = {
        "state": "fetched", "last_content_hash": record.content_hash,
    }
    pipeline = FBrefPipeline(
        control, raw,
        generic_writer=_FlakyTrinoWriter([TrinoConnectionError("failed to cancel query")]),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
    )
    pipeline.fetch_wave = lambda *_a, **_k: WaveResult(claimed=1, fetched=1)
    ticks = iter([0.0, 10.0])
    pipeline.monotonic = lambda: next(ticks)
    if control_error:
        def fail(*_a, **_k):
            raise StateConflict("carryover write failed")
        control.record_deferred_parse_observations = fail
    return control, pipeline, run_id, refresh, record


@pytest.mark.parametrize("recovered_attempt", [False, True])
@pytest.mark.parametrize("batch_persist_enabled", [False, True])
def test_deadline_transient_match_carries_raw_to_next_run(
    tmp_path, recovered_attempt, batch_persist_enabled,
):
    control, pipeline, run_id, refresh, record = _deadline_match_run(tmp_path)
    pipeline.batch_persist_enabled = batch_persist_enabled
    if batch_persist_enabled:
        pipeline.generic_writer.batch_error = pipeline.generic_writer.errors[0]
    if recovered_attempt:
        # Raw survived a failed/expired attempt; complete_fetch succeeded on a
        # later attempt without rewriting the immutable fetch manifest.
        control.fetches[0]["attempt_id"] = str(uuid.uuid4())
    result = pipeline.run_live_waves(
        run_id, worker_id="match-worker", page_kinds=["match"],
        settings=_settings(), deadline_monotonic=5.0,
    )
    assert result.deadline_reached
    assert result.parse.deferred_parse_failures == [
        "fbref:match:0d4d2370:TrinoConnectionError"
    ]
    # The Airflow validator is a fresh process; the in-memory deferral history
    # cannot be its source of truth.
    validator = FBrefPipeline(
        control, pipeline.raw_store, generic_writer=FakeWriter(),
        typed_adapter=FakeTypedAdapter(FakeTypedWriter()),
        fetcher_factory=lambda *_: pytest.fail("recovery must not fetch HTTP"),
    )
    summary = validator.validate_and_finish(run_id, publication_eligible=False)
    evidence = control.run["metadata"]["deferred_parse_observations"]
    assert len(evidence) == 1
    assert evidence[0]["attempt_id"] == control.fetches[0]["attempt_id"]
    if recovered_attempt:
        assert evidence[0]["attempt_id"] != record.attempt_id
    assert evidence[0]["content_hash"] == record.content_hash
    assert control.raw_store.read_fetch_record(refresh) == record
    assert next(iter(control.observations.values()))["status"] == "failed"
    assert any(row["validation_status"] == "failed" for row in control.manifests)
    assert summary["unvalidated_target_count"] == 0
    assert summary["unprocessed_raw_count"] == 0
    assert summary["lane_unprocessed_raw_count"] == 1
    assert summary["global_unprocessed_raw_count"] == 1
    assert summary["deferred_parse_observation_count"] == 1
    recovered = validator.recover_unprocessed_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings(),
    )
    assert recovered.parsed == 1
    summary = control.get_run_summary(
        run_id, parser_version=PAGE_DOCUMENT_VERSION,
        typed_parser_version=TYPED_BRONZE_PARSER_VERSION,
        stateful_parser_version=DISCOVERY_PARSER_VERSION,
    )
    assert summary["global_unprocessed_raw_count"] == 0
    assert control.raw_store.read_fetch_record(refresh) == record


def test_deadline_carryover_write_failure_stays_loud(tmp_path):
    control, pipeline, run_id, _refresh, _record = _deadline_match_run(
        tmp_path, control_error=True,
    )
    with pytest.raises(StateConflict, match="carryover write failed"):
        pipeline.run_live_waves(
            run_id, worker_id="match-worker", page_kinds=["match"],
            settings=_settings(), deadline_monotonic=5.0,
        )
    with pytest.raises(RunValidationError, match="unvalidated_target_count=1"):
        pipeline.validate_and_finish(run_id, publication_eligible=False)


def test_deadline_carryover_does_not_exempt_unrelated_raw(tmp_path):
    control, pipeline, run_id, _refresh, _record = _deadline_match_run(tmp_path)
    pipeline.run_live_waves(
        run_id, worker_id="match-worker", page_kinds=["match"],
        settings=_settings(), deadline_monotonic=5.0,
    )
    target = PageTarget(
        source="fbref", page_kind="match", target_id="fbref:match:ffffffff",
        canonical_url="https://fbref.com/en/matches/ffffffff",
        source_ids={"match_id": "ffffffff"},
    )
    refresh, _record = _commit_for_parse(pipeline.raw_store, target, "<html>other</html>")
    control.fetches.append({
        "run_id": run_id, "target_id": target.target_id,
        "page_kind": "match", "logical_refresh_id": refresh,
    })
    with pytest.raises(
        RunValidationError, match="unvalidated_target_count=1; unprocessed_raw_count=1",
    ):
        pipeline.validate_and_finish(run_id, publication_eligible=False)


@pytest.mark.parametrize("operation", ["record_dataset_manifest", "fail_observation_processing"])
def test_deadline_does_not_carry_transient_failure_after_control_failure(tmp_path, operation):
    control, pipeline, run_id, _refresh, _record = _deadline_match_run(tmp_path)

    def fail(*_a, **_k):
        raise RuntimeError("control unavailable")

    setattr(control, operation, fail)
    with pytest.raises(ParseWaveError, match="control unavailable"):
        pipeline.run_live_waves(
            run_id, worker_id="match-worker", page_kinds=["match"],
            settings=_settings(), deadline_monotonic=5.0,
        )
    assert not control.run.get("metadata", {}).get("deferred_parse_observations")


def _schedule_recovery_fixture(tmp_path, control_cls=FakeControl):
    raw = _raw_store(tmp_path)
    control = control_cls(raw)
    control.registry["9"] = {"competition_id": "9", "gender": "male"}
    target = season_page_target("9", "2024-2025", "https://fbref.com/en/comps/9/2024-2025/Stats")
    html = '<a href="/en/comps/9/2024-2025/schedule/Scores-and-Fixtures">Scores &amp; Fixtures</a>'
    refresh, record = _commit_for_parse(raw, target, html)
    control.frontier[target.target_id] = {
        "target_id": target.target_id, "page_kind": "season",
        "canonical_url": target.canonical_url, "source_ids": dict(target.source_ids),
        "refresh_policy": "historical_once", "state": "fetched", "next_fetch_at": None,
        "last_content_hash": record.content_hash, "last_logical_refresh_id": refresh,
    }
    row = {"competition_id": "9", "season_id": "2024-2025", "is_current": False,
           "canonical_url": target.canonical_url, "metadata": {}, "sort_year": -2025,
           "logical_refresh_id": refresh, "content_hash": record.content_hash}
    calls = []
    control.list_schedule_recovery_seasons = lambda **kw: calls.append(kw) or [row]
    control.get_succeeded_fetch_evidence = lambda *a, **kw: {"logical_refresh_id": refresh}
    # Recovery is offline: any source fetch is a defect.
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter(),
                             fetcher_factory=lambda *_: pytest.fail("source HTTP"))
    return pipeline, control, row, record, calls


def test_schedule_recovery_restores_completed_season_without_refetch(tmp_path):
    pipeline, control, row, record, calls = _schedule_recovery_fixture(tmp_path)
    result = pipeline.recover_schedule_discovery(limit=1)
    schedule_id = "fbref:schedule:9:2024-2025"
    assert result["results"][0]["reason"] == "schedule_queued"
    assert result["next_after"] == (-2025, "9", "2024-2025")
    assert control.frontier[schedule_id]["refresh_policy"] == "historical_once"
    assert control.frontier[record.target_id]["next_fetch_at"] is None
    assert control.provenance[0]["parent_content_hash"] == record.content_hash
    assert control.provenance[0]["logical_refresh_id"] == record.logical_refresh_id
    # Simulate the inventory's next view after the durable upsert.
    row.update(schedule_target_id=schedule_id, schedule_state="queued")
    pipeline.recover_schedule_discovery(limit=1, after=result["next_after"])
    assert len(control.frontier) == 2
    assert len(control.provenance) == 1
    assert calls[-1]["after"] == result["next_after"]
    assert not control.claim_calls and not control.reservations


@pytest.mark.parametrize("updates, reason", [
    ({"logical_refresh_id": None, "root_state": "fetched"}, "raw_missing"),
    ({"content_hash": "wrong"}, "raw_identity_mismatch"),
    ({"metadata": {"direct_match_only": True}}, "direct_match_only"),
    ({"root_state": "quarantined", "root_error_class": "ParserError",
      "root_error_message": "invalid_season"}, "season_quarantined"),
    ({"schedule_target_id": "s", "schedule_state": "quarantined",
      "schedule_error_class": "ParserError", "schedule_error_message": "bad page"},
     "schedule_quarantined"),
    ({"schedule_target_id": "s", "schedule_state": "fetched", "schedule_processed": True},
     "schedule_processed"),
])
def test_schedule_recovery_reports_gaps_and_preserves_quarantine(tmp_path, updates, reason):
    pipeline, control, row, record, _ = _schedule_recovery_fixture(tmp_path)
    row.update(updates)
    result = pipeline.recover_schedule_discovery(limit=1)
    assert result["results"][0]["reason"] == reason
    assert result["next_after"] is not None
    assert list(control.frontier) == [record.target_id]
    assert not control.provenance


def test_schedule_recovery_refuses_stale_raw(tmp_path):
    pipeline, control, row, record, _ = _schedule_recovery_fixture(tmp_path)
    control.frontier[record.target_id]["last_content_hash"] = "newer"
    assert pipeline.recover_schedule_discovery()["results"][0]["reason"] == "raw_not_latest_or_leased"
    assert not control.provenance


def test_schedule_recovery_reports_missing_link_from_saved_raw(tmp_path):
    pipeline, control, row, record, _ = _schedule_recovery_fixture(tmp_path)
    refresh, record = _commit_for_parse(pipeline.raw_store, season_page_target(
        "9", "2024-2025", row["canonical_url"]), '<table id="stats"><tr><td>data</td></tr></table>')
    row.update(logical_refresh_id=refresh, content_hash=record.content_hash)
    result = pipeline.recover_schedule_discovery()
    assert result["results"][0]["reason"] == "schedule_link_missing"
    assert not control.provenance


def test_schedule_recovery_provenance_is_distinct_from_ordinary_discovery(tmp_path):
    pipeline, control, row, record, _ = _schedule_recovery_fixture(tmp_path)
    html, _ = pipeline.raw_store.load_fetch_html(record.logical_refresh_id)
    pipeline._parse_discovery_children(html, record, historical=True)
    ordinary = list(control.provenance)
    # Existing scope quarantine is the recovery path; don't overwrite its
    # immutable ordinary discovery edge with recovery-specific metadata.
    row.update(schedule_target_id="fbref:schedule:9:2024-2025",
               schedule_state="quarantined", schedule_error_class="ScopeQuarantined")
    real_record = control.record_frontier_provenance

    def immutable_provenance(edge):
        for previous in control.provenance:
            if (previous["parent_target_id"], previous["child_target_id"], previous["relation"],
                previous["parser_version"], previous["parent_content_hash"]) == (
                edge.parent_target_id, edge.child_target_id, edge.relation,
                edge.parser_version, edge.parent_content_hash):
                if previous["metadata"] != dict(edge.metadata):
                    raise StateConflict("immutable provenance metadata")
        return real_record(edge)

    control.record_frontier_provenance = immutable_provenance
    pipeline.recover_schedule_discovery()
    pipeline.recover_schedule_discovery()
    assert all(previous in control.provenance for previous in ordinary)
    edges = [edge for edge in control.provenance
             if edge["relation"] == "page_link:schedule:install:schedule-recovery-v1"]
    assert len(edges) == 1


def test_schedule_recovery_does_not_reopen_unresolved_scope_quarantine(tmp_path):
    pipeline, control, row, record, _ = _schedule_recovery_fixture(tmp_path)
    html, _ = pipeline.raw_store.load_fetch_html(record.logical_refresh_id)
    pipeline._parse_discovery_children(html, record, historical=True)
    target_id = "fbref:schedule:9:2024-2025"
    control.frontier[target_id].update(state="quarantined", last_error_class="ScopeQuarantined",
                                       last_error_message="invalid_season")
    row.update(schedule_target_id=target_id, schedule_state="quarantined",
               schedule_error_class="ScopeQuarantined", schedule_error_message="invalid_season")
    result = pipeline.recover_schedule_discovery()
    assert result["results"][0]["reason"] == "schedule_quarantined"
    assert result["results"][0]["quarantine_reason"] == "invalid_season"
    assert control.frontier[target_id]["state"] == "quarantined"


def test_schedule_recovery_queues_never_fetched_registry_season(tmp_path):
    pipeline, control, row, record, _ = _schedule_recovery_fixture(tmp_path)
    row.update(logical_refresh_id=None, root_state=None)
    control.frontier.clear()
    result = pipeline.recover_schedule_discovery()
    assert result['results'][0]['reason'] == 'season_queued'
    assert list(control.frontier) == [record.target_id]
    assert control.frontier[record.target_id]['canonical_url'] == row['canonical_url']
    assert not control.claim_calls and not control.reservations


def test_schedule_recovery_drains_denominator_and_accounts_for_stats_quarantine(tmp_path):
    pipeline, control, row, record, calls = _schedule_recovery_fixture(tmp_path)
    target_id = 'fbref:season_stats:9:2024-2025:standard'
    control.frontier[target_id] = {
        'target_id': target_id, 'page_kind': 'season_stats',
        'canonical_url': 'https://fbref.com/en/comps/9/2024-2025/standard/Stats',
        'source_ids': dict(record.source_ids), 'refresh_policy': 'current_season_daily',
        'priority': 5, 'state': 'quarantined', 'last_error_class': 'ParserError',
        'last_error_message': 'saved parser verdict',
    }
    parked = dict(control.frontier[target_id], historical_eligible=True)
    control.list_schedule_recovery_quarantine = lambda **kw: [parked]
    # Exactly one full page followed by a final empty page, even when most
    # editions cannot be replayed. The cursor must advance across the gaps.
    gaps = [dict(row, season_id=str(2000 + i), sort_year=-(2000 + i),
                 metadata={'direct_match_only': True}) for i in range(24)]
    def inventory(**kw):
        calls.append(kw)
        return [row, *gaps] if kw['after'] is None else []
    control.list_schedule_recovery_seasons = inventory
    result = pipeline.recover_all_schedule_discovery()
    assert len(result['results']) == 25
    assert calls[-1]['after'] == (-2023, '9', '2023')
    assert control.frontier['fbref:schedule:9:2024-2025']['state'] == 'queued'
    assert result['quarantines'] == [{
        'target_id': target_id, 'state': 'quarantined',
        'reason': 'saved parser verdict', 'error_class': 'ParserError',
    }]
    assert not control.claim_calls and not control.reservations


@pytest.mark.parametrize("invalid", [None, "hash", "stale", "missing_links"])
def test_schedule_recovery_registers_qualifiers_from_saved_index_with_provenance(tmp_path, invalid):
    pipeline, control, row, _, _ = _schedule_recovery_fixture(tmp_path)
    names = [
        ("80", "Champions League Qualifying", "M"),
        ("81", "Conference League Qualification", "M"),
        ("82", "Champions League Youth Qualifying", "M"),
        ("83", "Champions League Qualifying", "F"),
        ("84", "Other League", "M"),
    ]
    if invalid == "missing_links":
        names = names[-1:]
    html = '<h2>International Cups</h2><table>' + ''.join(
        f'<tr><td data-stat="gender">{gender}</td><th>'
        f'<a href="/en/comps/{comp}/history/Seasons">{name}</a></th>'
        f'<td data-stat="maxseason"><a href="/en/comps/{comp}/2026-2027/Stats">'
        '2026-2027</a></td></tr>' for comp, name, gender in names
    ) + '</table>'
    refresh, record = _commit_for_parse(pipeline.raw_store, competition_index_target(), html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id, "page_kind": "competition_index",
        "canonical_url": record.canonical_url, "source_ids": {}, "state": "fetched",
        "last_content_hash": "changed" if invalid == "stale" else record.content_hash,
        "last_logical_refresh_id": refresh,
    }
    control.latest_schedule_recovery_index = lambda: {
        "logical_refresh_id": refresh,
        "content_hash": "changed" if invalid == "hash" else record.content_hash,
    }
    control.get_succeeded_fetch_evidence = lambda *a, **kw: {"run_id": str(uuid.uuid4())}
    reasons = {"hash": "index_raw_identity_mismatch", "stale": "index_raw_not_latest_or_leased",
               "missing_links": "qualification_links_missing"}
    result = pipeline.recover_schedule_discovery()["qualifications"]
    if invalid:
        assert result["reason"] == reasons[invalid]
        assert "80" not in control.registry
        return
    assert result["reason"] == "qualification_histories_seeded"
    assert result["competition_ids"] == ["80", "81"]
    for comp in ("80", "81"):
        target_id = f"fbref:competition:{comp}"
        assert control.registry[comp]["gender"] == "male"
        assert control.frontier[target_id]["state"] == "queued"
        edge = next(edge for edge in control.provenance if edge["child_target_id"] == target_id)
        assert edge["parent_target_id"] == record.target_id
        assert edge["parent_content_hash"] == record.content_hash
        assert edge["logical_refresh_id"] == refresh
    assert not any(f"fbref:competition:{comp}" in control.frontier for comp in ("82", "83", "84"))
    pipeline.recover_schedule_discovery()
    assert len([edge for edge in control.provenance if edge["parent_target_id"] == record.target_id]) == 2
    assert not control.claim_calls and not control.reservations


class _RedirectParkingControl(FakeControl):
    """FakeControl whose park/reconcile/backfill mirror the control SQL."""

    def __init__(self, raw_store=None):
        super().__init__(raw_store)
        self.backfill_registry = []
        self.upserts = []

    def upsert_frontier_target(self, target):
        self.upserts.append(target.target_id)
        return super().upsert_frontier_target(target)

    def park_redirected_targets(self, target_ids):
        parked = 0
        for target_id in target_ids:
            row = self.frontier.get(target_id)
            if not row or row.get("last_http_status") not in (301, 308):
                continue
            if row["state"] in ("queued", "retry", "fetched") or (
                row["state"] == "quarantined"
                and row.get("last_error_class") == "ScopeQuarantined"
            ):
                row.update(state="quarantined", next_fetch_at=None, retry_after=None,
                           last_error_class="RedirectUnresolved",
                           last_error_message=f"HTTP {row['last_http_status']}; awaiting #1933")
                parked += 1
        return parked

    def reconcile_frontier_scope(self, *, source="fbref"):
        # Scope is valid here, so the SQL reopens every ScopeQuarantined target.
        reopened = 0
        for row in self.frontier.values():
            if row.get("state") == "quarantined" and row.get("last_error_class") == "ScopeQuarantined":
                row.update(state="queued", next_fetch_at=NOW,
                           last_error_class=None, last_error_message=None)
                reopened += 1
        return {"reopened": reopened, "quarantined": 0}

    def list_backfill_seasons(self, *, limit):
        rows = []
        for season in self.backfill_registry:
            row = self.frontier.get(f"fbref:season:{season['competition_id']}:{season['season_id']}")
            if row is None or (
                row["state"] in ("queued", "retry", "fetched")
                and not (row.get("refresh_policy") == "historical_once"
                         and row["state"] == "fetched" and row.get("next_fetch_at") is None)
            ) or (
                row["state"] == "quarantined"
                and row.get("last_error_class") == "ScopeQuarantined"
                and row.get("last_error_message") == "noncurrent_season"
            ):
                rows.append(season)
        return rows[:limit]

    def create_run_cohort(self, run_id, cohort):
        # The SQL refuses quarantined members as "absent or not crawlable".
        for item in cohort:
            if self.frontier.get(item.target_id, {}).get("state") == "quarantined":
                raise StateConflict(f"Target {item.target_id} is absent or not crawlable")
        return super().create_run_cohort(run_id, cohort)

    def claimable(self):
        # claim_targets selects only queued/retry (or due fetched) targets.
        return sorted(target_id for target_id, row in self.frontier.items()
                      if row["state"] in ("queued", "retry"))


@pytest.mark.parametrize("http_status", [301, 308])
def test_schedule_recovery_parks_redirected_season_out_of_seed_and_claim(tmp_path, http_status):
    pipeline, control, row, record, _ = _schedule_recovery_fixture(
        tmp_path, control_cls=_RedirectParkingControl)
    # fail_fetch records a live redirect under the generic http_status class.
    row.update(logical_refresh_id=None, root_state="retry", root_error_class="http_status",
               root_target_id=record.target_id, root_http_status=http_status)
    control.frontier[record.target_id].update(
        state="retry", last_http_status=http_status, next_fetch_at=NOW,
        last_error_class="http_status",
        last_content_hash=None, last_logical_refresh_id=None,
    )
    control.list_schedule_recovery_quarantine = lambda **kw: []
    control.backfill_registry = [row]
    for _ in range(2):
        result = pipeline.recover_all_schedule_discovery()
        assert result["results"][0]["reason"] == "redirect_unresolved"
        assert result["results"][0]["detail"] == f"HTTP {http_status}"
        parked = control.frontier[record.target_id]
        assert (parked["state"], parked["last_error_class"]) == ("quarantined", "RedirectUnresolved")
        # Recovery publishes the denominator; the next pass must agree with the DB.
        row.update(root_state=parked["state"], root_error_class=parked["last_error_class"])
    assert control.upserts == []
    seeded = pipeline.seed_historical_seasons(
        run_id=str(uuid.uuid4()), settings=_settings("backfill"), limit=4)
    assert seeded["seeded"] == 0
    assert control.upserts == []
    assert record.target_id not in control.claimable()
    assert not control.provenance


def test_schedule_recovery_parks_redirected_root_and_still_seeds_from_saved_raw(tmp_path):
    pipeline, control, row, record, _ = _schedule_recovery_fixture(
        tmp_path, control_cls=_RedirectParkingControl)
    row.update(root_state="retry", root_error_class="http_status",
               root_target_id=record.target_id, root_http_status=301)
    control.frontier[record.target_id].update(
        state="retry", last_http_status=301, next_fetch_at=NOW, last_error_class="http_status")
    control.list_schedule_recovery_quarantine = lambda **kw: []
    control.backfill_registry = [row]
    result = pipeline.recover_all_schedule_discovery()["results"][0]
    assert result["reason"] == "schedule_queued"
    assert control.frontier["fbref:schedule:9:2024-2025"]["state"] == "queued"
    root = control.frontier[record.target_id]
    assert (root["state"], root.get("last_error_class")) == ("quarantined", "RedirectUnresolved")
    assert result["parked_redirects"] == [record.target_id]
    seeded = pipeline.seed_historical_seasons(
        run_id=str(uuid.uuid4()), settings=_settings("backfill"), limit=4)
    assert seeded["seeded"] == 0
    assert record.target_id not in control.claimable()
    # The history campaign pins the season explicitly; the parked root must not
    # enter the cohort (create_run_cohort would refuse it and loop the campaign).
    pipeline.seed_historical_seasons(
        run_id=str(uuid.uuid4()), settings=_settings("backfill"), seasons=[row])
    assert control.events[-1] == "explicit_cohort:0"
    assert control.upserts == ["fbref:schedule:9:2024-2025"]


@pytest.mark.parametrize("state, error_class", [
    ("quarantined", "ScopeQuarantined"), ("retry", "http_status"), ("queued", "http_status"),
])
def test_schedule_recovery_parks_redirected_schedule_without_reseeding(tmp_path, state, error_class):
    pipeline, control, row, record, _ = _schedule_recovery_fixture(
        tmp_path, control_cls=_RedirectParkingControl)
    target_id = "fbref:schedule:9:2024-2025"
    control.frontier[target_id] = {
        "target_id": target_id, "page_kind": "schedule", "state": state,
        "canonical_url": "https://fbref.com/en/comps/9/2024-2025/schedule/Old",
        "source_ids": dict(record.source_ids), "refresh_policy": "historical_once",
        "last_error_class": error_class, "last_error_message": "invalid_season",
        "last_http_status": 301,
    }
    row.update(schedule_target_id=target_id, schedule_state=state,
               schedule_error_class=error_class, schedule_http_status=301)
    for _ in range(2):
        result = pipeline.recover_schedule_discovery()
        assert result["results"][0]["reason"] == "redirect_unresolved"
        assert control.frontier[target_id]["last_error_class"] == "RedirectUnresolved"
        row.update(schedule_state="quarantined", schedule_error_class="RedirectUnresolved")
    assert control.frontier[target_id]["state"] == "quarantined"
    assert target_id not in control.claimable()
    assert not control.provenance


@pytest.mark.parametrize("state", ["queued", "retry", "fetched"])
def test_schedule_recovery_parks_processed_schedule_that_later_redirected(tmp_path, state):
    # fail_fetch keeps the old hash, so the processed raw still counts; a
    # reconcile that skipped the retry may later restore it as fetched (#1949).
    pipeline, control, row, record, _ = _schedule_recovery_fixture(
        tmp_path, control_cls=_RedirectParkingControl)
    target_id = "fbref:schedule:9:2024-2025"
    control.frontier[target_id] = {
        "target_id": target_id, "page_kind": "schedule", "state": state,
        "canonical_url": "https://fbref.com/en/comps/9/2024-2025/schedule/Old",
        "source_ids": dict(record.source_ids), "refresh_policy": "historical_once",
        "last_error_class": "http_status", "last_http_status": 301,
        "last_content_hash": "processed",
    }
    row.update(schedule_target_id=target_id, schedule_state=state,
               schedule_error_class="http_status", schedule_http_status=301,
               schedule_processed=True)
    for _ in range(2):
        result = pipeline.recover_schedule_discovery()["results"][0]
        assert result["reason"] == "redirect_unresolved"
        assert result["detail"] == "HTTP 301"
        parked = control.frontier[target_id]
        assert (parked["state"], parked["last_error_class"]) == (
            "quarantined", "RedirectUnresolved")
        row.update(schedule_state="quarantined", schedule_error_class="RedirectUnresolved")
    assert result.get("parked_redirects", []) == []
    assert target_id not in control.claimable()
    assert not control.provenance


def test_schedule_recovery_parks_redirected_scope_quarantine_before_reconcile(tmp_path):
    pipeline, control, row, record, _ = _schedule_recovery_fixture(
        tmp_path, control_cls=_RedirectParkingControl)
    target_id = "fbref:season:9:2023-2024"
    control.frontier[target_id] = {
        "target_id": target_id, "page_kind": "season",
        "canonical_url": "https://fbref.com/en/comps/9/2023-2024/Stats",
        "source_ids": {"competition_id": "9", "season_id": "2023-2024"},
        "refresh_policy": "historical_once", "priority": 5, "state": "quarantined",
        "last_error_class": "ScopeQuarantined", "last_error_message": "noncurrent_season",
        "last_http_status": 301,
    }
    parked = dict(control.frontier[target_id], historical_eligible=True)
    control.list_schedule_recovery_quarantine = lambda **kw: [parked]
    control.list_schedule_recovery_seasons = lambda **kw: []
    control.backfill_registry = [{"competition_id": "9", "season_id": "2023-2024",
                                  "canonical_url": parked["canonical_url"], "is_current": False}]
    result = pipeline.recover_all_schedule_discovery()
    assert result["quarantines"][0]["reason"] == "redirect_unresolved"
    assert result["quarantines"][0]["detail"] == "HTTP 301; awaiting #1933"
    assert control.frontier[target_id]["state"] == "quarantined"
    assert target_id not in control.upserts
    assert control.list_backfill_seasons(limit=25) == []
    assert target_id not in control.claimable()


def test_schedule_recovery_seeds_europa_league_qualifiers(tmp_path):
    pipeline, control, _, _, _ = _schedule_recovery_fixture(tmp_path)
    html = (
        '<h2>International Cups</h2><table><tr><td data-stat="gender">M</td><th>'
        '<a href="/en/comps/86/history/Seasons">Europa League Qualifying</a></th>'
        '<td data-stat="maxseason"><a href="/en/comps/86/2026-2027/Stats">'
        '2026-2027</a></td></tr></table>'
    )
    refresh, record = _commit_for_parse(pipeline.raw_store, competition_index_target(), html)
    control.frontier[record.target_id] = {
        "target_id": record.target_id, "page_kind": "competition_index",
        "canonical_url": record.canonical_url, "source_ids": {}, "state": "fetched",
        "last_content_hash": record.content_hash, "last_logical_refresh_id": refresh,
    }
    control.latest_schedule_recovery_index = lambda: {
        "logical_refresh_id": refresh, "content_hash": record.content_hash,
    }
    control.get_succeeded_fetch_evidence = lambda *a, **kw: {"run_id": str(uuid.uuid4())}
    result = pipeline.recover_schedule_discovery()["qualifications"]
    assert result["reason"] == "qualification_histories_seeded"
    assert result["competition_ids"] == ["86"]
    assert control.frontier["fbref:competition:86"]["state"] == "queued"


class _TargetedReconcileControl(FakeControl):
    """FakeControl whose reconciler records the rows it was narrowed to."""

    def __init__(self, raw_store=None):
        super().__init__(raw_store)
        self.scope_reconciles = []

    def reconcile_frontier_scope(self, *, source="fbref", target_ids=None):
        assert source == "fbref"
        self.scope_reconciles.append(
            None if target_ids is None else list(target_ids)
        )
        return super().reconcile_frontier_scope(source=source)


def test_schedule_recovery_reconciles_only_the_targets_it_wrote(tmp_path):
    """#1958: a repaired row narrows the sweep instead of repeating it."""
    pipeline, control, row, record, _ = _schedule_recovery_fixture(
        tmp_path, control_cls=_TargetedReconcileControl)

    # Saved raw seeds the schedule link.
    pipeline.recover_schedule_discovery(limit=1)
    # A never-fetched edition queues its own registry URL.
    row.update(logical_refresh_id=None, root_state=None)
    control.frontier.clear()
    result = pipeline.recover_schedule_discovery(limit=1)

    assert result["results"][0]["reason"] == "season_queued"
    assert control.scope_reconciles == [
        ["fbref:schedule:9:2024-2025"], [record.target_id],
    ]


def test_schedule_recovery_preflight_reconciles_only_upserted_quarantine(tmp_path):
    """#1958: the preflight sweep covers upserted rows only, or does not run."""
    pipeline, control, row, record, _ = _schedule_recovery_fixture(
        tmp_path, control_cls=_TargetedReconcileControl)
    control.list_schedule_recovery_seasons = lambda **kw: []
    eligible = {
        "target_id": "fbref:season_stats:9:2024-2025:standard",
        "page_kind": "season_stats",
        "canonical_url": "https://fbref.com/en/comps/9/2024-2025/standard/Stats",
        "source_ids": dict(record.source_ids), "priority": 5,
        "state": "quarantined", "last_error_class": "ScopeQuarantined",
        "last_error_message": "noncurrent_season", "historical_eligible": True,
    }
    # A parser verdict is not ours to reopen: the preflight never upserts it.
    parser_verdict = dict(
        eligible, target_id="fbref:season_stats:9:2024-2025:shooting",
        canonical_url="https://fbref.com/en/comps/9/2024-2025/shooting/Stats",
        last_error_class="ParserError", historical_eligible=False,
    )
    control.frontier[eligible["target_id"]] = dict(eligible)
    control.frontier[parser_verdict["target_id"]] = dict(parser_verdict)
    control.list_schedule_recovery_quarantine = lambda **kw: [eligible, parser_verdict]

    result = pipeline.recover_all_schedule_discovery()

    assert control.scope_reconciles == [[eligible["target_id"]]]
    assert [item["error_class"] for item in result["quarantines"]] == [None, "ParserError"]
    # Nothing upserted is nothing to reconcile, not a full-frontier sweep.
    control.scope_reconciles.clear()
    control.list_schedule_recovery_quarantine = lambda **kw: [parser_verdict]
    pipeline.recover_all_schedule_discovery()
    assert control.scope_reconciles == []


def test_scope_reconcile_keeps_legacy_control_without_target_ids(tmp_path):
    """#1958: a callee predating the keyword still gets its full-frontier call."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    calls = []

    def reconcile_frontier_scope(*, source="fbref"):
        calls.append(source)
        return {"reopened": 0}

    control.reconcile_frontier_scope = reconcile_frontier_scope

    assert pipeline._reconcile_frontier_scope(target_ids=["a", "b"]) == {"reopened": 0}
    assert calls == ["fbref"]
    control.reconcile_frontier_scope = lambda **kwargs: calls.append(kwargs)
    assert pipeline._reconcile_frontier_scope(target_ids=["a"]) is None
    assert pipeline._reconcile_frontier_scope() is None
    assert calls[-2:] == [
        {"source": "fbref", "target_ids": ["a"]}, {"source": "fbref"},
    ]
    # A deferred wave still defers: its closing full sweep covers the targets.
    with pipeline._deferred_scope_reconcile():
        assert pipeline._reconcile_frontier_scope(target_ids=["a"]) is None
        assert len(calls) == 3
    assert calls[-1] == {"source": "fbref"}


@pytest.mark.parametrize(("verdict", "counter"), [
    ("scheduled", "incomplete_match_settled"),
    ("superseded", "incomplete_match_settled"),
    ("already_exhausted", "incomplete_match_settled"),
    ("exhausted", "incomplete_match_exhausted"),
])
def test_unscheduled_incomplete_match_settles_instead_of_failing_the_wave(
    tmp_path, monkeypatch, verdict, counter,
):
    """#2051: a shell past its last refetch, a replay of the same raw, or
    stale bytes behind a newer fetch has an owner or a verdict."""
    from scrapers.fbref import match_parser

    pipeline, control, records, _generic, typed = _pipeline_with_saved_matches(
        tmp_path, ("0701e218",)
    )
    monkeypatch.setattr(match_parser, "parse_events_from_scorebox", lambda *_: None)
    control.schedule_incomplete_match_refetch = lambda *_args, **_kwargs: False
    settled = []

    def settle(target_id, **kwargs):
        settled.append((target_id, kwargs))
        return verdict

    control.settle_unscheduled_incomplete_match = settle
    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings(),
    )

    record = records[0]
    assert settled == [(record.target_id, {
        "content_hash": record.content_hash,
        "logical_refresh_id": record.logical_refresh_id,
    })]
    assert result.failures == []
    assert result.parsed == 0
    assert getattr(result, counter) == 1
    # A refetch is counted only when one was scheduled, a retirement only once.
    assert result.incomplete_match_refetches == 0
    assert result.incomplete_match_exhausted == (verdict == "exhausted")
    observation = next(iter(control.observations.values()))
    assert observation["status"] == "failed"
    assert observation["error_class"] == "IncompleteMatchPageError"
    # Never published as a complete match.
    assert typed.calls == []
    assert not any(m["dataset"] == "typed:__complete__" for m in control.manifests)


def test_validation_reports_version_lag_and_match_shells_without_gating(tmp_path):
    """#2050/#2051: re-parse backlog and owned shells are warnings."""
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    summary = control.get_run_summary(str(uuid.uuid4()))
    summary.update({
        "lane_unprocessed_raw_sla_overdue_count": 0,
        "parser_version_lag_raw_count": 51_058,
        "incomplete_match_refetch_pending_count": 35,
        "incomplete_match_exhausted_count": 5,
    })
    control.get_run_summary = lambda _, **__: summary
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    result = pipeline.validate_and_finish(str(uuid.uuid4()))

    assert result["warnings"] == {
        "parser_version_lag_raw_count": 51_058,
        "incomplete_match_refetch_pending_count": 35,
        "incomplete_match_exhausted_count": 5,
    }
    assert "finish:True" in control.events


def test_recovery_reparses_an_unowned_shell_and_schedules_its_refetch(tmp_path, monkeypatch):
    """#2051 R3: a shell left fetched with no pending refetch (the old
    three-try cap) is picked up again and gets a refetch, not overdue raw."""
    from scrapers.fbref import match_parser

    pipeline, control, records, _generic, typed = _pipeline_with_saved_matches(
        tmp_path, ("0701e218",)
    )
    monkeypatch.setattr(match_parser, "parse_events_from_scorebox", lambda *_: None)
    record = records[0]
    # First pass: the shell fails, but the refetch is refused (cap reached).
    control.schedule_incomplete_match_refetch = lambda *_a, **_k: False
    with pytest.raises(ParseWaveError):
        pipeline.recover_unprocessed_wave(
            str(uuid.uuid4()), page_kinds=["match"], settings=_settings(),
        )
    assert control.frontier[record.target_id]["state"] == "fetched"
    scheduled = []

    def refetch(target_id, **kwargs):
        scheduled.append(target_id)
        control.frontier[target_id]["state"] = "retry"
        return True

    control.schedule_incomplete_match_refetch = refetch
    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings(),
    )
    assert result.cohort_size == 1
    assert result.incomplete_match_refetches == 1
    assert scheduled == [record.target_id]
    # Owned now: the next recovery does not select it again.
    assert pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings(),
    ).cohort_size == 0
    assert typed.calls == []


@pytest.mark.parametrize("batch", [False, True])
def test_recovery_deadline_returns_unclaimed_pages_inside_the_batch(
    tmp_path, batch,
):
    """#2071: past the deadline no new page is claimed; the first page always
    runs, the untried rest stays selectable without a lease or a verdict."""
    import time as time_module

    pipeline, control, records, _generic, _typed = _pipeline_with_saved_matches(
        tmp_path, ("0701e218", "a071faa8", "b1c2d3e4")
    )
    pipeline.batch_persist_enabled = batch

    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["match"],
        settings=_settings(),
        deadline=time_module.monotonic() - 1,
    )

    assert result.cohort_size == 3
    assert result.claimed == result.parsed == 1
    assert result.budget_returned == 2
    assert result.failures == []
    assert result.deferred_parse_failures == []
    assert result.contract_quarantined == result.dead_lettered == 0
    assert len(control.observation_claim_calls) == 1
    returned = [record.target_id for record in records[1:]]
    assert all(control.frontier[t]["state"] == "fetched" for t in returned)

    # Without a deadline the next wave takes exactly the returned pages.
    rest = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings(),
    )
    assert rest.cohort_size == rest.parsed == 2
    assert rest.budget_returned == 0


def test_recovery_deadline_reached_during_a_batch_write_stops_the_next_group(
    tmp_path, monkeypatch,
):
    """#2071 R2: in production the 25-page buffer was claimed in seconds and
    then written for an hour; with a deadline the buffer is a small group and
    the clock is read before the next group is claimed."""
    from scrapers.fbref import pipeline as pipeline_module

    pipeline, control, records, generic, _typed = _pipeline_with_saved_matches(
        tmp_path, ("0701e218", "a071faa8", "b1c2d3e4", "c2d3e4f5", "d3e4f5a6",
                   "e4f5a6b7"),
    )
    pipeline.batch_persist_matches = 25
    clock = {"now": 0.0}
    monkeypatch.setattr(pipeline_module.time, "monotonic", lambda: clock["now"])
    original_persist_pages = generic.persist_pages

    def slow_write(items):
        # The deadline passes while the first group is being written.
        clock["now"] = 2000.0
        return original_persist_pages(items)

    generic.persist_pages = slow_write

    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["match"],
        settings=replace(_settings(), shard_size=25),
        deadline=1500.0,
    )

    group = pipeline_module.FBREF_DEADLINE_PERSIST_PAGES
    assert result.cohort_size == 6
    assert result.claimed == result.parsed == group
    assert result.budget_returned == 6 - group
    assert result.failures == []
    assert len(control.observation_claim_calls) == group
    returned = [record.target_id for record in records[group:]]
    assert all(control.frontier[t]["state"] == "fetched" for t in returned)


@pytest.mark.parametrize("batch_persist_enabled", [False, True])
def test_permanent_failure_drops_stale_transient_carryover(
    tmp_path, monkeypatch, batch_persist_enabled,
):
    # Wave 1 deferred this raw on a transient Trino error; wave 2 found the
    # match a shell and scheduled a refetch. The deadline must not hand the
    # store the stale TrinoConnectionError it no longer has (#2150).
    from scrapers.fbref import match_parser

    pipeline, control, records, _generic, _typed = _pipeline_with_saved_matches(
        tmp_path, ("0701e218",),
    )
    pipeline.batch_persist_enabled = batch_persist_enabled
    monkeypatch.setattr(match_parser, "parse_events_from_scorebox", lambda *_: None)
    control.schedule_incomplete_match_refetch = lambda *_a, **_k: True
    refresh = records[0].logical_refresh_id
    pipeline._parse_carryovers[refresh] = {
        "logical_refresh_id": refresh,
        "error_class": "TrinoConnectionError",
        "error_message": "failed to cancel query",
        "deferred_errors": [],
    }
    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings(),
    )
    assert result.incomplete_match_refetches == 1
    assert refresh not in pipeline._parse_carryovers


@pytest.mark.parametrize("batched", [False, True])
def test_competition_source_gap_persists_scored_match_without_refetch(
    tmp_path, monkeypatch, batched,
):
    from scrapers.fbref import match_parser

    pipeline, control, records, _generic, typed = _pipeline_with_saved_matches(
        tmp_path, ("0701e218",),
    )
    pipeline.batch_persist_enabled = batched
    monkeypatch.setattr(match_parser, "parse_events_from_scorebox", lambda *_: None)
    monkeypatch.setattr(match_parser, "parse_lineup_table", lambda *_a, **_k: None)
    original_evidence = match_parser._match_source_evidence

    def source_gap_evidence(soup, comment_tables):
        evidence = original_evidence(soup, comment_tables)
        evidence["match_events"] = (False, False)
        evidence["lineups"] = (False, False)
        return evidence

    monkeypatch.setattr(match_parser, "_match_source_evidence", source_gap_evidence)
    control.match_detail_coverage = lambda competition_id: {
        "match_events": {"populated_match_count": 0, "exhausted_match_count": 2},
        "lineups": {"populated_match_count": 0, "exhausted_match_count": 2},
    }
    control.schedule_incomplete_match_refetch = lambda *_a, **_k: pytest.fail(
        "competition source gap must not request a refetch"
    )

    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings(),
    )

    assert result.parsed == 1
    assert result.failures == []
    assert result.incomplete_match_refetches == 0
    assert result.incomplete_match_exhausted == 0
    assert typed.calls
    assert control.frontier[records[0].target_id]["state"] == "fetched"
    manifests = [m for m in control.manifests if m["target_id"] == records[0].target_id]
    completion, = [m for m in manifests if m["dataset"] == "typed:__complete__"]
    assert (completion["content_hash"], completion["error_message"]) == (
        records[0].content_hash, "scored_match_requires_rows",
    )
    for dataset in ("typed:match_events", "typed:lineups"):
        assert any(
            m["dataset"] == dataset
            and m["availability"] == "not_applicable"
            and m["error_message"] == "competition_source_dataset_unavailable"
            for m in manifests
        )


def test_missing_dataset_coverage_keeps_incomplete_match_refetch(tmp_path, monkeypatch):
    from scrapers.fbref import match_parser

    pipeline, control, _records, _generic, typed = _pipeline_with_saved_matches(
        tmp_path, ("0701e218",),
    )
    monkeypatch.setattr(match_parser, "parse_events_from_scorebox", lambda *_: None)
    control.match_detail_coverage = lambda competition_id: {
        "lineups": {"populated_match_count": 0, "exhausted_match_count": 2},
    }
    refetches = []

    def refetch(target_id, **_kwargs):
        refetches.append(target_id)
        control.frontier[target_id]["state"] = "retry"
        return True

    control.schedule_incomplete_match_refetch = refetch

    result = pipeline.parse_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings(),
    )

    assert result.parsed == 0
    assert result.incomplete_match_refetches == 1
    assert refetches == [_records[0].target_id]
    assert typed.calls == []
    assert not any(m["dataset"] == "typed:__complete__" for m in control.manifests)


def test_match_coverage_is_refreshed_after_new_positive_evidence(tmp_path, monkeypatch):
    from scrapers.fbref import match_parser

    pipeline, control, records, _generic, _typed = _pipeline_with_saved_matches(
        tmp_path, ("0701e218",),
    )
    monkeypatch.setattr(match_parser, "parse_events_from_scorebox", lambda *_: None)
    monkeypatch.setattr(match_parser, "parse_lineup_table", lambda *_a, **_k: None)
    original_evidence = match_parser._match_source_evidence

    def source_gap_evidence(soup, comment_tables):
        evidence = original_evidence(soup, comment_tables)
        evidence["match_events"] = (False, False)
        evidence["lineups"] = (False, False)
        return evidence

    monkeypatch.setattr(match_parser, "_match_source_evidence", source_gap_evidence)
    coverage = {
        "match_events": {"populated_match_count": 0, "exhausted_match_count": 2},
        "lineups": {"populated_match_count": 0, "exhausted_match_count": 2},
    }
    control.match_detail_coverage = lambda competition_id: coverage
    context = pipeline._typed_context(records[0])
    html = gzip.decompress(MATCH_FIXTURE.read_bytes()).decode()

    first = pipeline._parse_match_with_source_availability(
        html, match_id=records[0].source_ids["match_id"], context=context,
    )
    assert not first.has_errors

    coverage = {
        "match_events": {"populated_match_count": 1, "exhausted_match_count": 2},
        "lineups": {"populated_match_count": 1, "exhausted_match_count": 2},
    }
    second = pipeline._parse_match_with_source_availability(
        html, match_id=records[0].source_ids["match_id"], context=context,
    )
    assert second.has_errors
    assert second.datasets["match_events"].error_type == "IncompleteMatchPageError"
    assert second.datasets["lineups"].error_type == "IncompleteMatchPageError"


def _failure_matrix_cell(status, diagnostic_class=None, attempt_id=None):
    return {
        "status": status,
        "diagnostic_class": diagnostic_class,
        "attempt_id": attempt_id,
    }


def _failure_matrix_row(
    lease,
    *,
    initial=None,
    **re_solves,
):
    row = {
        "target_id": lease.target_id,
        "logical_refresh_id": lease.logical_refresh_id,
        "initial": initial or _failure_matrix_cell("not_attempted"),
    }
    for index in range(1, MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 1):
        slot = f"re_solve_{index}"
        row[slot] = re_solves.pop(
            slot, None
        ) or _failure_matrix_cell("not_attempted")
    assert not re_solves, f"unknown re-solve slots: {sorted(re_solves)}"
    return row


def _failure_matrix_streak(event, lease, before, after):
    return {
        "event": event,
        "target_id": lease.target_id,
        "logical_refresh_id": lease.logical_refresh_id,
        "attempt_id": lease.attempt_id,
        "before": {
            "consecutive_clearance_refreshes": before[0],
            "clearance_exhausted_targets": before[1],
        },
        "after": {
            "consecutive_clearance_refreshes": after[0],
            "clearance_exhausted_targets": after[1],
        },
    }


class _FailureMatrixScriptedFetcher:
    """Serves one shared queue of scripted outcomes across re-solved sessions."""

    def __init__(self, events, actions):
        self.events = events
        self.actions = actions

    def __enter__(self):
        self.events.append("fetcher_enter")
        return self

    def __exit__(self, *args):
        self.events.append("fetcher_exit")

    def ensure_clearance(self):
        self.events.append("browser")
        return True

    def fetch(self, url, **kwargs):
        self.events.append("http")
        action = next(self.actions)
        if action is None:
            body = b"<html>ok</html>"
            return FetchResponse(
                url=url,
                status_code=200,
                body=body,
                headers={"etag": '"v1"'},
                latency_ms=10,
                http_wire_bytes=len(body) + 120,
                decoded_html_bytes=len(body),
                http_requests=1,
                http_status_history=(200,),
                browser_document_bytes=0,
                browser_asset_bytes=0,
                browser_requests=0,
                browser_bootstrap_attempts=0,
            )
        raise FetchError("scripted failure", **action)


def test_red_wave_failure_matrix_covers_every_claimed_target_and_class(
    tmp_path,
):
    """A red wave must publish what every claimed lease did, not just a count.

    The failure matrix pins each attempt to its slot (initial, re_solve_1,
    re_solve_2) with a diagnostic class, and the streak transitions replay the
    guard counters that ended the wave, so a red run can be triaged from its
    published result JSON alone (#2247).
    """

    raw = _raw_store(tmp_path)
    control = BudgetAwareFakeControl(raw)
    control.run.update(
        request_limit=1600,
        byte_limit=400 * 1024 * 1024,
    )
    run_id = str(uuid.UUID(int=1))

    def make_lease(number, epoch=1):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=7000 + number * 10 + epoch)),
            run_id=run_id,
            target_id=f"fbref:competition:{number}",
            logical_refresh_id=str(uuid.UUID(int=8000 + number)),
            canonical_url=(
                f"https://fbref.com/en/comps/{number}/history/x-Seasons"
            ),
            page_kind="competition",
            source_ids={"competition_id": str(number)},
            claim_token=str(uuid.UUID(int=9000 + number * 10 + epoch)),
            lease_epoch=epoch,
            attempt_number=epoch,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    initial = [make_lease(number) for number in (5, 9, 12, 13, 15, 16, 14)]
    five, nine, twelve, thirteen, fifteen, sixteen, fourteen = initial
    exhausted_numbers = (9, 12, 13, 15, 16)
    exhausted_epochs = {
        number: [
            make_lease(number, epoch)
            for epoch in range(2, MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 2)
        ]
        for number in exhausted_numbers
    }
    claims = iter(
        (
            initial,
            *(
                [lease]
                for number in exhausted_numbers
                for lease in exhausted_epochs[number]
            ),
        )
    )
    control.claim_targets = lambda *args, **kwargs: next(claims)
    actions = iter(
        [
            {
                "error_class": "http_status",
                "http_status": 500,
                "wire_bytes": 200,
                "browser_document_bytes": 500,
                "browser_asset_bytes": 100,
                "browser_requests": 20,
                "browser_bootstrap_attempts": 1,
                "target_requests": 1,
                "http_status_history": (500,),
                "latency_ms": 100,
            },
            *(
                [
                    {
                        "error_class": "clearance_failed",
                        "diagnostic_class": "geo-ip-transport",
                    }
                ]
                * (MAX_CONSECUTIVE_GEOIP_FAILURES + 1)
            ),
            *(
                [
                    {
                        "error_class": "http_status",
                        "http_status": 403,
                        "wire_bytes": 200,
                        "target_requests": 1,
                        "http_status_history": (403,),
                        "latency_ms": 100,
                    }
                ]
                * MAX_CONSECUTIVE_CLEARANCE_REFRESHES
            ),
            {
                "error_class": "hard_transport_policy",
                "session_failure_reason": "unrouted_websocket_upgrade",
            },
            *(
                [{"error_class": "warm_session_connection"}] * 2
                + [{"error_class": "clearance_failed"}]
                * (MAX_CONSECUTIVE_CLEARANCE_REFRESHES - 1)
            ),
            *([{"error_class": "clearance_failed"}] * 5),
            *(
                [
                    {
                        "error_class": "http_status",
                        "http_status": 403,
                        "wire_bytes": 200,
                        "target_requests": 1,
                        "http_status_history": (403,),
                        "latency_ms": 100,
                    }
                ]
                * 5
            ),
        ]
    )

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_args: _FailureMatrixScriptedFetcher(
            control.events, actions
        ),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    with pytest.raises(
        FetchWaveError,
        match=(
            "clearance_session_refreshes_exhausted="
            f"{MAX_CONSECUTIVE_CLEARANCE_REFRESHES}"
        ),
    ) as excinfo:
        pipeline.fetch_wave(
            run_id,
            worker_id="worker-1",
            page_kinds=["competition"],
            settings=PipelineSettings(
                run_type="current",
                request_limit=400,
                byte_limit=400 * 1024 * 1024,
                shard_size=5,
                request_reservation_bytes=4 * 1024 * 1024,
                domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
            ),
        )

    wave = excinfo.value.result
    assert wave is not None
    assert wave.fetched == 0
    attempts_per_target = MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 1
    assert (
        wave.requeued_dead_clearance
        == attempts_per_target * MAX_CLEARANCE_EXHAUSTED_TARGETS
    )
    assert wave.deferred_session_failures == MAX_CLEARANCE_EXHAUSTED_TARGETS
    assert wave.deferred_target_failures == ["fbref:competition:5:http_status"]
    assert wave.failures == [
        "clearance_session_refreshes_exhausted="
        f"{MAX_CONSECUTIVE_CLEARANCE_REFRESHES}"
    ]
    assert (
        len(control.failed)
        == 1 + attempts_per_target * MAX_CLEARANCE_EXHAUSTED_TARGETS
    )
    exhausted_classes = {
        9: ["geo-ip-transport"]
        * (MAX_CONSECUTIVE_GEOIP_FAILURES + 1),
        12: ["http-403"] * MAX_CONSECUTIVE_CLEARANCE_REFRESHES
        + ["unrouted-websocket-101"],
        13: ["warm-session"] * 2
        + ["clearance-failed"] * (MAX_CONSECUTIVE_CLEARANCE_REFRESHES - 1),
        15: ["clearance-failed"]
        * (MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 1),
        16: ["http-403"] * (MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 1),
    }

    def _row(number, classes):
        lease = make_lease(number)
        attempts = [lease, *exhausted_epochs[number]]
        cells = {}
        for attempt, diagnostic in zip(attempts, classes):
            slot = (
                "initial"
                if attempt is lease
                else f"re_solve_{attempt.attempt_number - 1}"
            )
            cells[slot] = _failure_matrix_cell(
                "failed", diagnostic, attempt.attempt_id
            )
        return _failure_matrix_row(lease, **cells)

    assert wave.failure_matrix == [
        _failure_matrix_row(
            five,
            initial=_failure_matrix_cell("failed", "other", five.attempt_id),
        ),
        *(_row(number, exhausted_classes[number]) for number in exhausted_numbers),
        _failure_matrix_row(fourteen),
    ]

    def _exhausted_transitions(index, number):
        attempts = [make_lease(number), *exhausted_epochs[number]]
        if number == 9:
            # A dead exit draws on its own streak, so the published refresh
            # counter never moves for this target.  It is exhausted all the
            # same, by MAX_CONSECUTIVE_GEOIP_FAILURES dead exits in a row.
            failures = [
                _failure_matrix_streak(
                    "session_failure", lease, (0, index), (0, index)
                )
                for lease in attempts
            ]
            exhausted_from = 0
        else:
            failures = [
                _failure_matrix_streak(
                    "session_failure",
                    lease,
                    (count, index),
                    (count + 1, index),
                )
                for count, lease in enumerate(attempts)
            ]
            exhausted_from = MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 1
        return [
            *failures,
            _failure_matrix_streak(
                "target_exhausted",
                attempts[-1],
                (exhausted_from, index),
                (0, index + 1),
            ),
        ]

    assert wave.streak_transitions == [
        transition
        for index, number in enumerate(exhausted_numbers)
        for transition in _exhausted_transitions(index, number)
    ]
    document = wave.as_dict()
    assert json.loads(json.dumps(document)) == document


def test_failure_matrix_records_success_after_re_solve_and_streak_reset(
    tmp_path,
):
    """A target that recovers on its first re-solve shows both cells and the
    streak reset, so a mixed wave is readable as what actually happened."""

    raw = _raw_store(tmp_path)
    control = BudgetAwareFakeControl(raw)
    control.run.update(
        request_limit=400,
        byte_limit=100 * 1024 * 1024,
    )
    run_id = str(uuid.UUID(int=1))

    def make_lease(epoch=1):
        return TargetLease(
            attempt_id=str(uuid.UUID(int=7300 + epoch)),
            run_id=run_id,
            target_id="fbref:competition:9",
            logical_refresh_id=str(uuid.UUID(int=8300)),
            canonical_url="https://fbref.com/en/comps/9/history/x-Seasons",
            page_kind="competition",
            source_ids={"competition_id": "9"},
            claim_token=str(uuid.UUID(int=9300 + epoch)),
            lease_epoch=epoch,
            attempt_number=epoch,
            leased_by="worker-1",
            lease_expires_at=NOW + timedelta(minutes=10),
        )

    first, retry = make_lease(1), make_lease(2)
    claims = iter(([first], [retry]))
    control.claim_targets = lambda *args, **kwargs: next(claims)
    actions = iter(
        [
            {
                "error_class": "http_status",
                "http_status": 403,
                "wire_bytes": 200,
                "target_requests": 1,
                "http_status_history": (403,),
                "latency_ms": 100,
            },
            None,
        ]
    )

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=lambda *_args: _FailureMatrixScriptedFetcher(
            control.events, actions
        ),
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    result = pipeline.fetch_wave(
        run_id,
        worker_id="worker-1",
        page_kinds=["competition"],
        settings=PipelineSettings(
            run_type="current",
            request_limit=400,
            byte_limit=100 * 1024 * 1024,
            shard_size=1,
            request_reservation_bytes=4 * 1024 * 1024,
            domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
        ),
    )

    assert result.fetched == 1
    assert result.failures == []
    assert result.failure_matrix == [
        _failure_matrix_row(
            first,
            initial=_failure_matrix_cell(
                "failed", "http-403", first.attempt_id
            ),
            re_solve_1=_failure_matrix_cell("success", None, retry.attempt_id),
        )
    ]
    assert result.streak_transitions == [
        _failure_matrix_streak("session_failure", first, (0, 0), (1, 0)),
        _failure_matrix_streak("success", retry, (1, 0), (0, 0)),
    ]
    document = result.as_dict()
    assert json.loads(json.dumps(document)) == document


_GEOIP_TRANSPORT_FAILURE = {
    "error_class": "clearance_failed",
    "diagnostic_class": "geo-ip-transport",
}
_REJECTED_CLEARANCE = {
    "error_class": "http_status",
    "http_status": 403,
    "wire_bytes": 200,
    "target_requests": 1,
    "http_status_history": (403,),
    "latency_ms": 100,
}
_CLEARANCE_FAILED = {"error_class": "clearance_failed"}
# The page was judged and the source failed on it: the target's own verdict.
_TARGET_LOCAL_FAILURE = {
    "error_class": "http_status",
    "http_status": 500,
    "wire_bytes": 200,
    "target_requests": 1,
    "http_status_history": (500,),
    "latency_ms": 100,
}


def _geoip_lease(run_id, number, epoch=1, *, page_kind="competition"):
    """A lease whose ``epoch`` numbers its attempts across re-solves."""

    if page_kind == "season":
        canonical_url = (
            "https://fbref.com/en/comps/9/2025-2026/"
            "2025-2026-Premier-League-Stats"
        )
        source_ids = {"competition_id": "9", "season_id": "2025-2026"}
    else:
        canonical_url = f"https://fbref.com/en/comps/{number}/history/x-Seasons"
        source_ids = {"competition_id": str(number)}
    return TargetLease(
        attempt_id=str(uuid.UUID(int=750_000 + number * 100 + epoch)),
        run_id=run_id,
        target_id=f"fbref:{page_kind}:{number}",
        logical_refresh_id=str(uuid.UUID(int=850_000 + number)),
        canonical_url=canonical_url,
        page_kind=page_kind,
        source_ids=source_ids,
        claim_token=str(uuid.UUID(int=950_000 + number * 100 + epoch)),
        lease_epoch=epoch,
        attempt_number=epoch,
        leased_by="worker-1",
        lease_expires_at=NOW + timedelta(minutes=10),
    )


class _StreakSnapshotFetcher(_FailureMatrixScriptedFetcher):
    """The scripted fetcher, recording the session streaks before each page."""

    def __init__(self, events, actions, live_session, snapshots):
        super().__init__(events, actions)
        self._live_session = live_session
        self._snapshots = snapshots

    def fetch(self, url, **kwargs):
        self._snapshots.append((
            self._live_session.consecutive_clearance_refreshes,
            self._live_session.consecutive_geoip_failures,
            self._live_session.total_geoip_failures,
        ))
        return super().fetch(url, **kwargs)


def _geoip_wave(
    tmp_path,
    *,
    run_id,
    claims,
    actions,
    page_kinds,
    shard_size,
    request_limit=1600,
    byte_limit=400 * 1024 * 1024,
):
    """Script one wave and expose the streaks its decisions were made on.

    ``snapshots`` holds ``(refreshes, dead exits in a row, dead exits this
    run)`` as the live session stood before each page attempt, so a test reads
    the counters directly instead of inferring them from the outcome.
    """

    raw = _raw_store(tmp_path)
    control = BudgetAwareFakeControl(raw)
    control.run.update(request_limit=request_limit, byte_limit=byte_limit)
    live_session = _LiveFetchSession()
    claims = iter(claims)
    control.claim_targets = lambda *args, **kwargs: next(claims)
    snapshots = []

    def factory(*_args):
        return _StreakSnapshotFetcher(
            control.events, actions, live_session, snapshots
        )

    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        fetcher_factory=factory,
        sleep=lambda _: None,
        clock=lambda: NOW,
    )

    def run():
        return pipeline.fetch_wave(
            run_id,
            worker_id="worker-1",
            page_kinds=page_kinds,
            settings=PipelineSettings(
                run_type="current",
                request_limit=request_limit,
                byte_limit=byte_limit,
                shard_size=shard_size,
                request_reservation_bytes=4 * 1024 * 1024,
                domain_interval_seconds=DEFAULT_DOMAIN_INTERVAL_SECONDS,
            ),
            _live_session=live_session,
        )

    return SimpleNamespace(
        control=control,
        live_session=live_session,
        snapshots=snapshots,
        run=run,
        claims=claims,
    )


def test_geoip_transport_blips_leave_the_clearance_refreshes_intact(tmp_path):
    """A dead exit is not a clearance the source rejected.

    Four geo-ip-transport failures in a row used to spend four of the target's
    re-solves, so the very next 403 deferred it.  Now they draw on their own
    streak: the target keeps all MAX_CONSECUTIVE_CLEARANCE_REFRESHES of its
    own, survives four dead exits *and* four rejections and comes back on its
    ninth attempt.  That is four attempts more than the failure matrix has
    slots for; the overflow is dropped, never an IndexError.
    """

    run_id = str(uuid.UUID(int=1))
    dead_exits = MAX_CONSECUTIVE_GEOIP_FAILURES
    refreshes = MAX_CONSECUTIVE_CLEARANCE_REFRESHES
    attempts = [_geoip_lease(run_id, 9, epoch) for epoch in range(1, 10)]
    wave = _geoip_wave(
        tmp_path,
        run_id=run_id,
        claims=[[lease] for lease in attempts],
        actions=iter(
            [_GEOIP_TRANSPORT_FAILURE] * dead_exits
            + [_REJECTED_CLEARANCE] * refreshes
            + [None]
        ),
        page_kinds=["competition"],
        shard_size=1,
        request_limit=400,
        byte_limit=100 * 1024 * 1024,
    )

    result = wave.run()

    assert result.fetched == 1
    assert result.failures == []
    assert result.deferred_session_failures == 0
    assert result.requeued_dead_clearance == dead_exits + refreshes
    # Every failure kept the target in this run; none handed it back.
    assert [
        kwargs["session_retry"] for _, kwargs in wave.control.failed
    ] == [True] * (dead_exits + refreshes)
    assert next(wave.claims, None) is None
    # The session as it stood before each of the nine attempts: a dead exit
    # never moves the first column, and a rejection never resets the second.
    assert wave.snapshots == [
        *[(0, count, count) for count in range(dead_exits)],
        *[(count, dead_exits, dead_exits) for count in range(refreshes + 1)],
    ]
    # The matrix has one slot per attempt a single streak could buy; the four
    # attempts after that -- three rejections and the success -- have none.
    assert result.failure_matrix == [
        _failure_matrix_row(
            attempts[0],
            initial=_failure_matrix_cell(
                "failed", "geo-ip-transport", attempts[0].attempt_id
            ),
            re_solve_1=_failure_matrix_cell(
                "failed", "geo-ip-transport", attempts[1].attempt_id
            ),
            re_solve_2=_failure_matrix_cell(
                "failed", "geo-ip-transport", attempts[2].attempt_id
            ),
            re_solve_3=_failure_matrix_cell(
                "failed", "geo-ip-transport", attempts[3].attempt_id
            ),
            re_solve_4=_failure_matrix_cell(
                "failed", "http-403", attempts[4].attempt_id
            ),
        )
    ]
    assert result.streak_transitions == [
        # Recorded, but moving neither published counter.
        *(
            _failure_matrix_streak("session_failure", lease, (0, 0), (0, 0))
            for lease in attempts[:dead_exits]
        ),
        *(
            _failure_matrix_streak(
                "session_failure", lease, (count, 0), (count + 1, 0)
            )
            for count, lease in enumerate(attempts[dead_exits:-1])
        ),
        _failure_matrix_streak("success", attempts[-1], (refreshes, 0), (0, 0)),
    ]
    # A productive page clears both streaks; the run-wide count only grows.
    assert wave.live_session.consecutive_clearance_refreshes == 0
    assert wave.live_session.consecutive_geoip_failures == 0
    assert wave.live_session.total_geoip_failures == dead_exits


@pytest.mark.parametrize(
    ("failure", "diagnostic_class", "stays_in_run"),
    [
        (_GEOIP_TRANSPORT_FAILURE, "geo-ip-transport", True),
        # Without the dead-exit signature the same verdict is about the
        # clearance itself, and a current-enrichment page is still deferred at
        # once.
        ({"error_class": "clearance_failed"}, "clearance-failed", False),
    ],
)
def test_one_geoip_transport_failure_does_not_exhaust_a_current_enrichment_page(
    tmp_path, failure, diagnostic_class, stays_in_run
):
    """One dead exit must not cost a current-enrichment page its run.

    ``season`` pages are not retried on a rejected clearance: the first
    session failure defers them, because a source that refuses a fresh
    clearance will refuse the next one too.  A dead exit says nothing of the
    kind -- no browser ever started -- so it gets the re-solve any other page
    gets.
    """

    run_id = str(uuid.UUID(int=1))
    first, retry = (
        _geoip_lease(run_id, 9, epoch, page_kind="season") for epoch in (1, 2)
    )
    wave = _geoip_wave(
        tmp_path,
        run_id=run_id,
        claims=[[first], [retry]],
        actions=iter([failure, None]),
        page_kinds=["season"],
        shard_size=1,
        request_limit=400,
        byte_limit=100 * 1024 * 1024,
    )

    result = wave.run()

    [(lease, kwargs)] = wave.control.failed
    assert lease is first
    # ``session_retry`` keeps the target in this run; its absence means it was
    # handed back to the queue.
    assert kwargs.get("session_retry", False) is stays_in_run
    assert result.fetched == int(stays_in_run)
    assert result.deferred_session_failures == int(not stays_in_run)
    assert result.failure_matrix == [
        _failure_matrix_row(
            first,
            initial=_failure_matrix_cell(
                "failed", diagnostic_class, first.attempt_id
            ),
            **(
                {"re_solve_1": _failure_matrix_cell(
                    "success", None, retry.attempt_id
                )}
                if stays_in_run
                else {}
            ),
        )
    ]


@pytest.mark.parametrize(
    "dead_exits",
    [MAX_CONSECUTIVE_GEOIP_FAILURES, MAX_CONSECUTIVE_GEOIP_FAILURES + 1],
)
def test_consecutive_geoip_transport_failures_exhaust_a_target_at_their_limit(
    tmp_path, dead_exits
):
    """Dead exits draw on their own streak, bounded exactly like the refreshes.

    MAX_CONSECUTIVE_GEOIP_FAILURES in a row still leaves the target in this
    run; one more returns it to the queue.  The limit is the refresh streak's
    own on purpose, so a dead pool costs a target the same number of paid
    sessions a rejecting source does.
    """

    run_id = str(uuid.UUID(int=1))
    attempts = [
        _geoip_lease(run_id, 9, epoch)
        for epoch in range(1, dead_exits + 2)
    ]
    wave = _geoip_wave(
        tmp_path,
        run_id=run_id,
        claims=[[lease] for lease in attempts],
        actions=iter([_GEOIP_TRANSPORT_FAILURE] * dead_exits + [None]),
        page_kinds=["competition"],
        shard_size=1,
        request_limit=400,
        byte_limit=100 * 1024 * 1024,
    )

    result = wave.run()

    exhausted = dead_exits > MAX_CONSECUTIVE_GEOIP_FAILURES
    assert result.fetched == int(not exhausted)
    assert result.deferred_session_failures == int(exhausted)
    assert result.requeued_dead_clearance == dead_exits
    # Re-solves up to the limit keep the target in this run; the dead exit
    # past it hands the target back instead of buying another session.
    assert [
        kwargs.get("session_retry", False) for _, kwargs in wave.control.failed
    ] == [True] * (dead_exits - int(exhausted)) + [False] * int(exhausted)
    if exhausted:
        assert wave.control.failed[-1][1]["requeue"] is True
        assert (
            wave.control.failed[-1][1]["retry_delay_seconds"]
            == CLEARANCE_EXHAUSTED_RETRY_DELAY_SECONDS
        )


@pytest.mark.parametrize(
    ("dead_exits_per_rejection", "expected"),
    [
        pytest.param(
            1,
            # A dead exit, a rejection, a dead exit, ...: the count climbs
            # straight through the rejections and ends the target on the
            # ninth attempt.
            [
                (attempt // 2, (attempt + 1) // 2, (attempt + 1) // 2)
                for attempt in range(2 * MAX_CONSECUTIVE_GEOIP_FAILURES + 1)
            ],
            id="alternating",
        ),
        pytest.param(
            MAX_CONSECUTIVE_GEOIP_FAILURES,
            # A burst of dead exits, then a rejection: every rejection used to
            # hand back the whole burst.
            [
                (0, count, count)
                for count in range(MAX_CONSECUTIVE_GEOIP_FAILURES + 1)
            ]
            + [(1, MAX_CONSECUTIVE_GEOIP_FAILURES, MAX_CONSECUTIVE_GEOIP_FAILURES)],
            id="dead-exits-then-rejection",
        ),
    ],
)
def test_rejections_do_not_hand_a_target_its_geoip_budget_back(
    tmp_path, dead_exits_per_rejection, expected
):
    """A rejected clearance does not reset the target's dead-exit count.

    The two failures draw on separate budgets and clear neither, so a target
    mixing them ends on whichever limit it reaches first: five dead exits and
    at most four rejections, nine attempts in all.  Clearing the dead-exit
    count on every rejection used to let one target buy
    (MAX_CONSECUTIVE_GEOIP_FAILURES + 1) x (MAX_CONSECUTIVE_CLEARANCE_REFRESHES
    + 1) sessions -- 25 when four dead exits precede each rejection.
    """

    run_id = str(uuid.UUID(int=1))
    bound = MAX_CONSECUTIVE_GEOIP_FAILURES + MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 1
    # Enough rejections to exhaust the target through the refresh limit, which
    # is what the reset used to require: the wave, not the script, has to be
    # what stops the target.
    actions = (
        [_GEOIP_TRANSPORT_FAILURE] * dead_exits_per_rejection
        + [_CLEARANCE_FAILED]
    ) * (MAX_CONSECUTIVE_CLEARANCE_REFRESHES + 1)
    attempts = [
        _geoip_lease(run_id, 9, epoch) for epoch in range(1, len(actions) + 1)
    ]
    wave = _geoip_wave(
        tmp_path,
        run_id=run_id,
        claims=[[lease] for lease in attempts],
        actions=iter(actions),
        page_kinds=["competition"],
        shard_size=1,
        request_limit=400,
        byte_limit=100 * 1024 * 1024,
    )

    result = wave.run()

    # (refreshes, dead exits of this target, dead exits this run) before each
    # attempt: every rejection is still under its own limit, so it is the
    # fifth dead exit that ends the target.
    assert len(wave.snapshots) <= bound
    assert wave.snapshots == expected
    assert next(wave.claims, None) is not None
    assert result.fetched == 0
    assert result.requeued_dead_clearance == len(expected)
    assert result.deferred_session_failures == 1
    assert [
        kwargs.get("session_retry", False) for _, kwargs in wave.control.failed
    ] == [True] * (len(expected) - 1) + [False]
    assert wave.control.failed[-1][1]["requeue"] is True


def test_target_local_failure_starts_the_next_target_with_a_fresh_geoip_budget(
    tmp_path,
):
    """The dead-exit count is its target's own, not a verdict on the pool.

    Four dead exits and then an HTTP 500 finish the first target on its own
    page.  The second starts from zero and gets all
    MAX_CONSECUTIVE_GEOIP_FAILURES + 1 of its attempts instead of being handed
    back on its first dead exit; only the run-wide count keeps the first
    target's.
    """

    run_id = str(uuid.UUID(int=1))
    dead_exits = MAX_CONSECUTIVE_GEOIP_FAILURES
    # Five attempts each: four dead exits, then the verdict that ends the
    # target.
    first = [_geoip_lease(run_id, 9, epoch) for epoch in range(1, dead_exits + 2)]
    second = [
        _geoip_lease(run_id, 12, epoch) for epoch in range(1, dead_exits + 2)
    ]
    wave = _geoip_wave(
        tmp_path,
        run_id=run_id,
        claims=[
            # The wave owns every target up front; only re-solves are claimed
            # one at a time, between the attempts of the target they belong to.
            [first[0], second[0]],
            *([lease] for lease in first[1:]),
            *([lease] for lease in second[1:]),
        ],
        actions=iter(
            [_GEOIP_TRANSPORT_FAILURE] * dead_exits
            + [_TARGET_LOCAL_FAILURE]
            + [_GEOIP_TRANSPORT_FAILURE] * (dead_exits + 1)
        ),
        page_kinds=["competition"],
        shard_size=2,
    )

    result = wave.run()

    # (refreshes, dead exits of this target, dead exits this run) before each
    # attempt: the HTTP 500 starts the second target from zero, and the
    # run-wide count is the only one that keeps the first target's dead exits.
    assert wave.snapshots == [
        *[(0, count, count) for count in range(dead_exits)],
        (0, dead_exits, dead_exits),
        *[(0, count, dead_exits + count) for count in range(dead_exits + 1)],
    ]
    assert result.fetched == 0
    assert result.failures == []
    assert result.deferred_target_failures == ["fbref:competition:9:http_status"]
    assert result.deferred_session_failures == 1
    assert result.requeued_dead_clearance == 2 * dead_exits + 1
    # The HTTP 500 is the first target's own verdict: it hands the target back
    # without a re-solve, exactly as the second target's last dead exit does.
    assert [
        kwargs.get("session_retry", False) for _, kwargs in wave.control.failed
    ] == [True] * dead_exits + [False] + [True] * dead_exits + [False]


def test_run_wide_geoip_transport_failures_exhaust_every_later_target(tmp_path):
    """The dead-exit streak is bounded per run as well as per target.

    A pool whose exits are mostly dead can keep every target under its own
    streak indefinitely: four dead exits, one lucky page, four more.  Once the
    run has seen MAX_GEOIP_FAILURES_PER_RUN of them the next one defers its
    target at once, whatever that target's own streak looks like, and the wave
    ends through the ordinary MAX_CLEARANCE_EXHAUSTED_TARGETS streak.
    """

    run_id = str(uuid.UUID(int=1))
    per_target = MAX_CONSECUTIVE_GEOIP_FAILURES
    lucky, remainder = divmod(MAX_GEOIP_FAILURES_PER_RUN, per_target)
    # Targets that stay under their own streak and still come back, absorbing
    # exactly the run-wide allowance between them.
    blips = [per_target] * lucky + ([remainder] if remainder else [])
    lucky_claims = [
        [
            _geoip_lease(run_id, 10 + index, epoch)
            for epoch in range(1, count + 2)
        ]
        for index, count in enumerate(blips)
    ]
    unlucky_claims = [
        [_geoip_lease(run_id, 50 + index)]
        for index in range(MAX_CLEARANCE_EXHAUSTED_TARGETS)
    ]
    actions = iter(
        [
            action
            for count in blips
            for action in [_GEOIP_TRANSPORT_FAILURE] * count + [None]
        ]
        + [_GEOIP_TRANSPORT_FAILURE] * MAX_CLEARANCE_EXHAUSTED_TARGETS
    )
    wave = _geoip_wave(
        tmp_path,
        run_id=run_id,
        claims=[
            # The wave owns every target up front; only re-solves are claimed
            # one at a time, between the attempts of the target they belong to.
            [claim[0] for claim in lucky_claims + unlucky_claims],
            *([lease] for claim in lucky_claims for lease in claim[1:]),
        ],
        actions=actions,
        page_kinds=["competition"],
        shard_size=len(blips) + MAX_CLEARANCE_EXHAUSTED_TARGETS,
    )

    with pytest.raises(
        FetchWaveError, match="clearance_session_refreshes_exhausted="
    ) as excinfo:
        wave.run()

    result = excinfo.value.result
    assert result.fetched == len(blips)
    assert result.deferred_session_failures == MAX_CLEARANCE_EXHAUSTED_TARGETS
    assert (
        result.requeued_dead_clearance
        == MAX_GEOIP_FAILURES_PER_RUN + MAX_CLEARANCE_EXHAUSTED_TARGETS
    )
    # (refreshes, dead exits in a row, dead exits this run) before each
    # attempt.  A lucky target's fetched page clears its dead-exit streak; an
    # unlucky one starts from a streak the previous target's exhaustion had
    # just cleared, and is deferred on that single dead exit anyway.  No page
    # in the wave ever spent a clearance refresh.
    expected = []
    seen = 0
    for count in blips:
        expected += [(0, streak, seen + streak) for streak in range(count + 1)]
        seen += count
    assert seen == MAX_GEOIP_FAILURES_PER_RUN
    expected += [
        (0, 0, seen + index)
        for index in range(MAX_CLEARANCE_EXHAUSTED_TARGETS)
    ]
    assert wave.snapshots == expected
    assert [
        transition["after"]["clearance_exhausted_targets"]
        for transition in result.streak_transitions
        if transition["event"] == "target_exhausted"
    ] == list(range(1, MAX_CLEARANCE_EXHAUSTED_TARGETS + 1))
    document = result.as_dict()
    assert json.loads(json.dumps(document)) == document


def test_run_live_waves_red_wave_publishes_partial_result_once(tmp_path):
    """A red batch publishes the progress it already has, exactly once, and
    still raises the wave's own error (#2247)."""

    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    documents = []

    def on_batch(document):
        documents.append(document)
        if len(documents) == 2:
            raise RuntimeError("progress sink unavailable")

    parse_calls = []

    def fake_parse(*_args, **_kwargs):
        parse_calls.append(True)
        return WaveResult()

    pipeline.parse_wave = fake_parse

    first_row = {
        "target_id": "fbref:competition:9",
        "logical_refresh_id": str(uuid.UUID(int=8009)),
        "initial": _failure_matrix_cell(
            "success", None, str(uuid.UUID(int=7091))
        ),
        "re_solve_1": _failure_matrix_cell("not_attempted"),
        "re_solve_2": _failure_matrix_cell("not_attempted"),
    }
    partial_row = {
        "target_id": "fbref:competition:5",
        "logical_refresh_id": str(uuid.UUID(int=8005)),
        "initial": _failure_matrix_cell(
            "failed", "http-403", str(uuid.UUID(int=7051))
        ),
        "re_solve_1": _failure_matrix_cell("not_attempted"),
        "re_solve_2": _failure_matrix_cell("not_attempted"),
    }
    partial_transition = _failure_matrix_streak(
        "session_failure",
        SimpleNamespace(
            target_id="fbref:competition:5",
            logical_refresh_id=str(uuid.UUID(int=8005)),
            attempt_id=str(uuid.UUID(int=7051)),
        ),
        (0, 0),
        (1, 0),
    )
    partial = WaveResult(
        cohort_size=1,
        claimed=1,
        fetched=0,
        failures=["fbref:competition:5:http_status"],
        failure_matrix=[partial_row],
        streak_transitions=[partial_transition],
    )
    failure = FetchWaveError("red wave: 5:http_status", result=partial)
    fetch_calls = []

    def fake_fetch(*_args, **_kwargs):
        fetch_calls.append(True)
        if len(fetch_calls) == 1:
            return WaveResult(
                cohort_size=2,
                claimed=2,
                fetched=2,
                failure_matrix=[first_row],
            )
        raise failure

    pipeline.fetch_wave = fake_fetch

    with pytest.raises(FetchWaveError, match="red wave") as excinfo:
        pipeline.run_live_waves(
            str(uuid.uuid4()),
            worker_id="current-live",
            page_kinds=["match"],
            settings=_settings(),
            max_batches=2,
            on_batch=on_batch,
        )

    assert excinfo.value is failure
    assert excinfo.value.result is partial
    assert len(fetch_calls) == 2
    assert len(parse_calls) == 1
    assert [document["batches"] for document in documents] == [1, 2]
    assert documents[1]["fetch"]["fetched"] == 2
    assert documents[1]["fetch"]["claimed"] == 3
    assert documents[1]["fetch"]["failures"] == [
        "fbref:competition:5:http_status"
    ]
    assert documents[1]["fetch"]["failure_matrix"] == [
        first_row,
        partial_row,
    ]
    assert documents[1]["fetch"]["streak_transitions"] == [partial_transition]


def test_seed_drops_squad_transitive_unscoped_links_without_provenance_broadcast(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    provenance_lookups = []

    def fail_on_lookup(**kwargs):
        provenance_lookups.append(kwargs)
        return [{"carried_competition_id": "25", "carried_season_id": "2026"}]

    control.list_frontier_provenance = fail_on_lookup
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    squad_parent_target = page_target_from_link(
        DiscoveredPageLink(
            page_kind="squad",
            canonical_url="https://fbref.com/en/squads/12345678/2026/Alpha-Stats",
            source_ids={"squad_id": "12345678"},
        )
    )
    _, squad_parent = _commit_for_parse(raw, squad_parent_target, "<html></html>")
    links = [
        DiscoveredPageLink(
            page_kind="squad",
            canonical_url="https://fbref.com/en/squads/99999999/2014/Old-Team-Stats",
            source_ids={"squad_id": "99999999"},
        ),
        DiscoveredPageLink(
            page_kind="match",
            canonical_url="https://fbref.com/en/matches/abcdef12/Some-Match",
            source_ids={"match_id": "abcdef12"},
        ),
        DiscoveredPageLink(
            page_kind="season",
            canonical_url="https://fbref.com/en/comps/9/2025-2026/2025-2026-Premier-League-Stats",
            source_ids={"competition_id": "9", "season_id": "2025-2026"},
        ),
    ]

    seeded, skipped = pipeline._seed_links(
        links, historical=True, parent_record=squad_parent, reconcile_after=False
    )

    assert provenance_lookups == []
    assert seeded == 1
    assert skipped == 0
    assert list(control.frontier) == ["fbref:season:9:2025-2026"]


def test_run_live_waves_decoupled_burst_early_discovery_and_deadline_flush(
    tmp_path,
):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())
    events = []
    fetch_results = iter(
        (
            WaveResult(claimed=25, fetched=25),
            WaveResult(claimed=25, fetched=25),
            WaveResult(claimed=25, fetched=25),
            WaveResult(claimed=25, fetched=25),
            # 5th batch claims fewer than shard_size -> immediate discovery flush
            WaveResult(claimed=4, fetched=4),
            WaveResult(claimed=0, fetched=0),
        )
    )

    def fetch_wave(*_args, **_kwargs):
        res = next(fetch_results)
        events.append(("fetch", res.fetched))
        return res

    def parse_wave(*_args, **kwargs):
        events.append(
            (
                "parse",
                kwargs.get("_batch_limit"),
                kwargs.get("_group_pages"),
                kwargs.get("_sample_timing"),
            )
        )
        if kwargs.get("_batch_limit") == 100:
            return WaveResult(cohort_size=100, parsed=100)
        if events[-2] == ("fetch", 4):
            return WaveResult(cohort_size=4, parsed=4)
        return WaveResult(cohort_size=0, parsed=0)

    pipeline.fetch_wave = fetch_wave
    pipeline.parse_wave = parse_wave
    settings = replace(_settings("backfill"), shard_size=25)

    result = pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="history-live",
        page_kinds=["squad"],
        settings=settings,
        max_batches=10,
        parse_every_n_batches=4,
        parse_group_pages=100,
    )

    assert result.batches == 6
    assert result.frontier_closed is True
    assert result.fetch.fetched == 104
    assert result.parse.parsed == 104
    assert events == [
        ("fetch", 25),
        ("fetch", 25),
        ("fetch", 25),
        ("fetch", 25),
        ("parse", 100, 100, False),
        ("fetch", 4),
        ("parse", 25, 100, False),
        ("fetch", 0),
        ("parse", 25, 100, False),
    ]

    # Deadline stop while unparsed raw is buffered still flushes parse before exiting.
    ticks = iter((0.0, 10.0, 99.0))
    clock_pipeline = FBrefPipeline(
        FakeControl(raw), raw, generic_writer=FakeWriter(), monotonic=lambda: next(ticks)
    )
    deadline_events = []
    clock_pipeline.fetch_wave = lambda *_a, **_k: (
        deadline_events.append("fetch") or WaveResult(claimed=25, fetched=25)
    )
    clock_pipeline.parse_wave = lambda *_a, **kw: (
        deadline_events.append(("parse", kw.get("_batch_limit")))
        or WaveResult(cohort_size=25, parsed=25)
    )
    clock_result = clock_pipeline.run_live_waves(
        str(uuid.uuid4()),
        worker_id="history-live",
        page_kinds=["squad"],
        settings=settings,
        max_batches=8,
        deadline_monotonic=98.0,
        parse_every_n_batches=4,
        parse_group_pages=100,
    )
    assert clock_result.deadline_reached is True
    assert clock_result.fetch.fetched == 50
    assert clock_result.parse.parsed == 25
    assert deadline_events == ["fetch", "fetch", ("parse", 50)]


def test_generic_batch_batches_multiple_squads_and_falls_back_on_error(tmp_path):
    fixture = (
        Path(__file__).resolve().parents[2]
        / "fixtures/fbref/squads/atlas-2009-2010-7a795569.html.gz"
    )
    html = gzip.decompress(fixture.read_bytes()).decode("utf-8")

    class BatchSquadTypedWriter(FakeTypedWriter):
        def __init__(self):
            super().__init__()
            self.squad_batches = []
            self.squad_batch_error = None

        def persist_squad_rosters(self, items):
            materialized = tuple(items)
            self.squad_batches.append(len(materialized))
            if self.squad_batch_error is not None:
                raise self.squad_batch_error
            return [
                self.persist_table_snapshot(
                    item.result,
                    source_target_id=item.source_target_id,
                    season_id=item.season_id,
                    context=item.context,
                    run_id=item.run_id,
                )
                for item in materialized
            ]

    def _run_two_squads(*, batch_error=None):
        raw = _raw_store(tmp_path / ("err" if batch_error else "ok"))
        control = FakeControl(raw)
        targets = [
            PageTarget(
                source="fbref",
                target_id=f"fbref:squad:7c76bc53:squad-{idx}",
                canonical_url=f"https://fbref.com/en/squads/7c76bc53/2009-2010/c31/Atlas-Stats-Liga-MX-{idx}",
                page_kind="squad",
                source_ids={"squad_id": "7c76bc53"},
            )
            for idx in (1, 2)
        ]
        control.fetches = []
        for idx, target in enumerate(targets):
            refresh, record = _commit_for_parse(raw, target, html)
            control.frontier[target.target_id] = {
                "target_id": target.target_id,
                "state": "fetched",
                "refresh_policy": "historical_once",
                "last_content_hash": record.content_hash,
                "last_logical_refresh_id": refresh,
            }
            control.fetches.append({
                "run_id": str(uuid.UUID(int=10 + idx)),
                "source_run_type": "backfill",
                "target_id": target.target_id,
                "page_kind": "squad",
                "logical_refresh_id": refresh,
                "content_hash": record.content_hash,
            })
        typed_writer = BatchSquadTypedWriter()
        typed_writer.squad_batch_error = batch_error
        pipeline = FBrefPipeline(
            control,
            raw,
            generic_writer=FakeWriter(),
            typed_adapter=FakeTypedAdapter(typed_writer),
        )
        pipeline.batch_persist_enabled = True
        pipeline._process_prepared_observations = (
            lambda items, process_batch, **_kwargs: process_batch(items)
        )
        result = pipeline.recover_unprocessed_wave(
            str(uuid.uuid4()), page_kinds=["squad"], settings=_settings("backfill"),
        )
        return result, typed_writer, control

    ok_result, ok_writer, ok_control = _run_two_squads()
    assert ok_result.parsed == 2
    assert ok_result.typed_promoted == 2
    assert ok_result.failures == []
    assert ok_writer.squad_batches == [2]
    assert len(ok_writer.calls) == 2

    fb_result, fb_writer, _fb_control = _run_two_squads(batch_error=RuntimeError("boom"))
    assert fb_result.parsed == 2
    assert fb_result.typed_promoted == 2
    assert fb_result.failures == []
    assert fb_writer.squad_batches == [2]
    assert len(fb_writer.calls) == 2


def test_recover_unprocessed_wave_threads_include_version_lag(tmp_path):
    raw = _raw_store(tmp_path)
    control = FakeControl(raw)
    captured = []

    def _capture_unprocessed(**kwargs):
        captured.append(kwargs)
        return []

    control.list_unprocessed_fetches = _capture_unprocessed
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()), page_kinds=["match"], settings=_settings(),
    )
    pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["match"],
        settings=_settings(),
        include_version_lag=False,
    )

    assert "include_version_lag" not in captured[0]
    assert captured[1]["include_version_lag"] is False


def test_wave2_seed_links_narrows_reconcile_for_non_index_and_keeps_full_for_index(tmp_path):
    raw = _raw_store(tmp_path)
    control = _TargetedReconcileControl(raw)
    control.registry["9"] = {
        "competition_id": "9",
        "canonical_url": "https://fbref.com/en/comps/9/history/x",
        "name": "Premier League",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    pipeline = FBrefPipeline(control, raw, generic_writer=FakeWriter())

    comp_index = _seed_parent(tmp_path)[2]
    comp_index = replace(comp_index, page_kind="competition_index", target_id="fbref:competition_index:all")
    schedule_parent = replace(
        comp_index,
        page_kind="schedule",
        target_id="fbref:schedule:9:2026-2027",
        source_ids={"competition_id": "9", "season_id": "2026-2027"},
    )
    match_link = DiscoveredPageLink(
        page_kind="match",
        canonical_url="https://fbref.com/en/matches/12345678/Test",
        source_ids={"competition_id": "9", "season_id": "2026-2027", "match_id": "12345678"},
    )

    pipeline._seed_links([match_link], historical=False, parent_record=schedule_parent)
    assert control.scope_reconciles[-1] == ["fbref:match:12345678"]

    pipeline._seed_links([match_link], historical=False, parent_record=comp_index)
    assert control.scope_reconciles[-1] is None


def test_wave2_record_manifests_uses_batch_unless_single_method_overridden(tmp_path):
    from scrapers.fbref.pipeline import _record_manifests_batch_or_loop

    class BatchControl:
        def __init__(self):
            self.batches = []
            self.singles = []

        def record_dataset_manifest_batch(self, entries):
            self.batches.append(list(entries))

        def record_dataset_manifest(self, **kwargs):
            self.singles.append(kwargs)

    entries = [{"target_id": "t1", "dataset": "d1"}]
    c1 = BatchControl()
    _record_manifests_batch_or_loop(c1, entries)
    assert c1.batches == [entries]
    assert c1.singles == []

    c2 = BatchControl()
    c2.record_dataset_manifest = lambda **kwargs: c2.singles.append(kwargs)
    _record_manifests_batch_or_loop(c2, entries)
    assert c2.batches == []
    assert c2.singles == entries


def test_source_partition_cohort_releases_batch_guard_before_cross_target_discovery(
    tmp_path,
):
    """Wave 1 self-deadlock regression: stateful discovery must not run under guard_latest_contents."""
    schedule_url = "https://fbref.com/en/comps/12/2026-2027/schedule/2026-2027-La-Liga-Scores-and-Fixtures"
    shooting_url = "https://fbref.com/en/comps/12/2026-2027/shooting/2026-2027-La-Liga-Stats"
    schedule_target_id = "fbref:schedule:12:2026-2027"
    shooting_target_id = "fbref:season_stats:12:2026-2027:shooting"

    schedule_html = f"""
    <html>
      <head><link rel="canonical" href="{schedule_url}" /></head>
      <body>
        <div id="content">
        <div id="meta"><h1>2026-2027 La Liga Scores &amp; Fixtures</h1></div>
        <a href="/en/comps/12/2026-2027/shooting/2026-2027-La-Liga-Stats">Shooting</a>
        <table id="sched_2026-2027_12_1">
          <thead><tr>
            <th data-stat="gameweek">Wk</th>
            <th data-stat="date">Date</th>
            <th data-stat="home_team">Home</th>
            <th data-stat="score">Score</th>
            <th data-stat="away_team">Away</th>
            <th data-stat="match_report">Match Report</th>
          </tr></thead>
          <tbody><tr>
            <td data-stat="gameweek">1</td>
            <td data-stat="date"><a href="/en/matches/2026-08-15">2026-08-15</a></td>
            <td data-stat="home_team"><a href="/en/squads/206d90db/Barcelona-Stats">Barcelona</a></td>
            <td data-stat="score"><a href="/en/matches/1234abcd/Barcelona-Real-Madrid">2–1</a></td>
            <td data-stat="away_team"><a href="/en/squads/53a2f082/Real-Madrid-Stats">Real Madrid</a></td>
            <td data-stat="match_report"><a href="/en/matches/1234abcd/Barcelona-Real-Madrid">Match Report</a></td>
          </tr></tbody>
        </table>
        </div>
      </body>
    </html>
    """
    shooting_html = f"""
    <html>
      <head><link rel="canonical" href="{shooting_url}" /></head>
      <body>
        <div id="meta"><h1>2026-2027 La Liga Shooting Stats</h1></div>
        <table id="stats_squads_shooting_for">
          <thead><tr>
            <th data-stat="team">Squad</th>
            <th data-stat="players_used"># Pl</th>
            <th data-stat="goals">Gls</th>
            <th data-stat="shots">Sh</th>
          </tr></thead>
          <tbody><tr>
            <th data-stat="team"><a href="/en/squads/206d90db/Barcelona-Stats">Barcelona</a></th>
            <td data-stat="players_used">20</td>
            <td data-stat="goals">12</td>
            <td data-stat="shots">60</td>
          </tr></tbody>
        </table>
      </body>
    </html>
    """

    class DeadlockCheckingControl(FakeControl):
        def __init__(self, raw_store):
            super().__init__(raw_store)
            self.active_guarded_targets = set()
            self.discovery_batches = []

        @contextmanager
        def guard_latest_content(self, target_id, content_hash, logical_refresh_id):
            self.active_guarded_targets.add(str(target_id))
            try:
                with super().guard_latest_content(
                    target_id, content_hash, logical_refresh_id
                ) as verdict:
                    yield verdict
            finally:
                self.active_guarded_targets.discard(str(target_id))

        def _assert_not_self_deadlocked(self, target_ids):
            overlap = self.active_guarded_targets.intersection(
                str(tid) for tid in target_ids
            )
            if overlap:
                raise AssertionError(
                    f"self-deadlock on guarded sibling target(s): {sorted(overlap)}"
                )

        def upsert_frontier_target(self, target):
            self._assert_not_self_deadlocked([target.target_id])
            return super().upsert_frontier_target(target)

        def upsert_frontier_discovery_batch(self, *, targets, provenance):
            self._assert_not_self_deadlocked([target.target_id for target in targets])
            self.discovery_batches.append([target.target_id for target in targets])
            return super().upsert_frontier_discovery_batch(
                targets=targets, provenance=provenance
            )

    class BatchSourcePartitionTypedWriter(FakeTypedWriter):
        def __init__(self, control):
            super().__init__()
            self.control = control
            self.source_partition_batches = []

        def persist_source_partition_batch(self, items):
            materialized = tuple(items)
            self.source_partition_batches.append(len(materialized))
            assert self.control.active_guarded_targets == {
                schedule_target_id,
                shooting_target_id,
            }
            return [
                {item.table: 1}
                for item in materialized
            ]

    raw = _raw_store(tmp_path)
    control = DeadlockCheckingControl(raw)
    control.registry["12"] = {
        "competition_id": "12",
        "canonical_url": "https://fbref.com/en/comps/12/history/La-Liga-Seasons",
        "name": "La Liga",
        "gender": "male",
        "classification": "league:club",
        "metadata": {},
    }
    targets = [
        (
            PageTarget(
                source="fbref",
                target_id=schedule_target_id,
                canonical_url=schedule_url,
                page_kind="schedule",
                source_ids={"competition_id": "12", "season_id": "2026-2027"},
            ),
            schedule_html,
        ),
        (
            PageTarget(
                source="fbref",
                target_id=shooting_target_id,
                canonical_url=shooting_url,
                page_kind="season_stats",
                source_ids={
                    "competition_id": "12",
                    "season_id": "2026-2027",
                    "stat_route": "shooting",
                },
            ),
            shooting_html,
        ),
    ]
    control.fetches = []
    for idx, (target, html) in enumerate(targets):
        refresh, record = _commit_for_parse(raw, target, html)
        control.frontier[target.target_id] = {
            "target_id": target.target_id,
            "state": "fetched",
            "refresh_policy": "six_hourly" if target.page_kind == "schedule" else "weekly",
            "last_content_hash": record.content_hash,
            "last_logical_refresh_id": refresh,
        }
        control.fetches.append(
            {
                "run_id": str(uuid.UUID(int=20 + idx)),
                "source_run_type": "current",
                "target_id": target.target_id,
                "page_kind": target.page_kind,
                "logical_refresh_id": refresh,
                "content_hash": record.content_hash,
            }
        )

    typed_writer = BatchSourcePartitionTypedWriter(control)
    pipeline = FBrefPipeline(
        control,
        raw,
        generic_writer=FakeWriter(),
        typed_adapter=FakeTypedAdapter(typed_writer),
    )
    pipeline.batch_persist_enabled = True
    pipeline._process_prepared_observations = (
        lambda items, process_batch, **_kwargs: process_batch(items)
    )

    result = pipeline.recover_unprocessed_wave(
        str(uuid.uuid4()),
        page_kinds=["schedule", "season_stats"],
        settings=_settings("current"),
    )

    assert result.failures == []
    assert result.parsed == 2
    assert result.typed_promoted == 2
    assert typed_writer.source_partition_batches == [3]
    assert control.active_guarded_targets == set()
    assert any(shooting_target_id in batch for batch in control.discovery_batches)
